# dev-iceberg

A research project that answers one question: **can a Flink + Iceberg lakehouse
replace ClickHouse as the store behind user/installation/event analytics, and
still serve interactive targeting queries?**

The workload is real. `hesabimstb` is an actual tenant snapshot (~77M users,
~100M+ installations, a 2h15m CDC capture and event stream), and everything in
this repo either *replays* that data into Iceberg or *reads it back fast enough
to be useful*.

The repo has two halves:

| Half | Folder | Question it answers |
|---|---|---|
| **Ingestion PoC** | `poc/` | Can Flink keep three Iceberg tables current from a Mongo CDC stream, and can an engine query them live? |
| **Serving / compaction** | `compactor/`, `compactor_rust/`, `compactorV2/` | Iceberg merge-on-read gets slow under continuous upserts. What compaction + serving design makes targeting queries fast again? |

The simulation data lives in `mongo-dump/` and `mongo-dump-rehearsal/`. To have them in the project folder download and extract the big tarzipped file here : [Google Drive](https://drive.google.com/file/d/1gdlEPreFCeFqAdwO-f3gTEmRhiZYk9iw)

```mermaid
flowchart LR
  subgraph data["mongo-dump/"]
    B["user.bson.gz<br/>installation.bson.gz"]
    S["mongo-stream.jsonl<br/>user_events.json"]
  end
  B -->|"one-off bootstrap"| ICE
  S --> P["producers<br/>(paced replay)"] --> ST["./staging/*.json"] --> F["Flink<br/>(3 SQL jobs)"] --> ICE
  ICE["Iceberg tables<br/>users / installations / events"] <--> POL["Polaris<br/>REST catalog"]
  ICE --- S3["MinIO (S3)"]
  ICE --> D["DuckDB console"]
  S3 --> C["compactor<br/>(local parquet + DuckDB)"] --> Q["HTTP/NDJSON<br/>+ Arrow Flight"]
```

---

## 0. Simulation data: `mongo-dump/` and `mongo-dump-rehearsal/`

Both are gitignored (see `.gitignore`); a packed copy is `dumps.tar.gz`.

`mongo-dump/hesabimstb/` (~14 GB) is the full fixture:

| File | Size | Role |
|---|---|---|
| `user.bson.gz` | 3.7 G | Mongo snapshot of users, cold-start (bootstrap) input |
| `installation.bson.gz` | 8.9 G | Mongo snapshot of installations, bootstrap input |
| `mongo-stream.jsonl` | 539 M | CDC change stream: `capturedAt`, `resumeToken`, `op` (insert/update), `coll` (user/installation), `changes.updatedFields`, `fullDocument`. 907,089 events over 2026-07-21T07:47:09Z → 10:02:44Z (~2h15m): 740,213 updates / 157,894 inserts, 568,875 user / 329,232 installation |
| `user_events.json` | 791 M | Append-only analytics events (`appkey`, `ecode`, `userid`, `iid`, `platform`, `ts`, plus generic `ea..ez` slots). No bootstrap step: the whole file *is* the streamed window |
| `*.metadata.json.gz`, `prelude.json.gz` | tiny | mongodump metadata |

`mongo-dump-rehearsal/hesabimstb/` (~730 MB) is a generated ~5% copy for fast
iteration, produced by `docker compose run --rm make-rehearsal-dataset`
(`java-tools/.../MakeRehearsalDataset.java`). The two BSON snapshots are sampled
by row count; the two replay files are truncated to the first N% of the capture
*time window*, because a line-count sample would not make a paced replay finish
any sooner. The original dump is never touched.

---

## 1. `poc/` — Flink CDC → Iceberg → Polaris → DuckDB

Stands up the whole pipeline in Docker: MinIO (S3), Postgres, Apache Polaris
(Iceberg REST catalog), a single-node Flink cluster, two replay producers, and a
DuckDB console. There is deliberately **no Kafka**: the producers write paced,
batched NDJSON files into `./staging/`, and Flink's `filesystem` connector in
streaming/monitor mode picks new files up. The PoC replays a static capture, so a
broker in the middle added a subsystem without adding fidelity (production does
use Kafka).

Three Iceberg tables in one namespace (`hesabimstb`):

- `users` — upsert, `PRIMARY KEY (user_id, slot_bucket)`, `PARTITIONED BY (slot_bucket)` where `slot_bucket = slot % N`, `N = ceil(user_count / 15M)` (77M → 6). Modulo, not a range, because `slot` is sparse (1,038 … 633M) and skewed ~27x; modulo distributes evenly with no per-tenant measurement. Changing `N` requires a full re-bootstrap and `run.py` refuses to start if it drifts from the recorded table property.
- `installations` — upsert, `PARTITIONED BY (plt)` (platform).
- `events` — append-only, `PARTITIONED BY (day(ts), ecode)`, 30-day rolling TTL.

### Quick start

```bash
cd poc
cp .env.example .env
python3 scripts/run.py            # add --build the first time or after editing any Dockerfile/script
```

Requirements: Docker + Compose v2, Python 3.9+ on the host (stdlib only), ~20 GB
free disk, 16 GB+ RAM, `duckdb >= 1.5.5` if you query locally (1.5.0–1.5.1
segfault inside the `iceberg` extension on partitioned upsert tables). No local
Java/Maven; `java-tools/` builds inside Docker.

```bash
python3 scripts/run.py --speed 5 --checkpoint-interval 15s --skip-bootstrap
python3 scripts/run.py --compaction dirtiest
python3 scripts/run.py --build --then-compact-when-idle   # blocks for the replay, then compacts an idle table
python3 scripts/run.py --stop      # savepoint the 3 jobs, stop producers
python3 scripts/run.py --resume    # pick up exactly where --stop left off
```

### How `scripts/run.py` works (the core script, ~1600 lines)

It runs on the **host** and drives `docker compose` itself. One pass, in order:

1. **Validate flags.** `--speed` clamped to 0.1–5.0; `--checkpoint-interval` to 5s–10m (an agreed tenant-QoS bound); mutually exclusive mode combinations rejected with an explanation rather than a stack trace. `--with-compaction` is resolved to its modern spelling `--compaction java`.
2. **`--stop` / `--compact-when-idle` short-circuit** — both operate on an already-running stack and return before anything is created.
3. **Infra up**: `minio`, `mc`, `postgres`, then `wait_for_tcp(5432)`; `run_polaris_bootstrap()` seeds Polaris's relational-JDBC metastore; `polaris` up, `wait_for_tcp(8181)`.
4. **`--build`** (optional): rebuilds every service with a `build:` key up front, because `docker compose up/run` silently reuse a stale image after you edit a Dockerfile, `scripts/*.py`, or `requirements.txt`.
5. **Flink up**: jobmanager + taskmanager, `wait_for_tcp(8081)`.
6. **`ensure_polaris_catalog(env)`** — Polaris needs the catalog *entity* created through its Management API before any engine can reference `warehouse=poc_catalog`: fetch a bearer token from `/api/catalog/v1/oauth/tokens`, then `POST /api/management/v1/catalogs`. `ensure_metrics_grant(env)` follows.
7. **`render_ingest_sql(...)`** — templates `flink-sql/04,05,06` into `flink-sql-rendered/`, substituting the checkpoint interval, the `slot_bucket` partition count, resume savepoint paths, and (for `--compaction flink`) the maintenance SQL and `INSERT` `OPTIONS` hints. Prepends `01_create_catalog.sql` because each `sql-client.sh -f` invocation is a fresh session that would otherwise fail `USE CATALOG`.
8. **`register_catalog_and_tables(env)`** then **`verify_tables_exist`** / **`verify_users_partitioned`** — the latter is the most valuable guard in the script. `CREATE TABLE IF NOT EXISTS` is a no-op against an existing table, so a stale unpartitioned `users` would let bootstrap quarantine all ~76M rows ("Cannot set unknown field named: slot_bucket") into an in-memory list and OOM. It fails loudly instead, and also refuses to run if `USERS_SLOT_PARTITION_COUNT` no longer matches the `netmera.users.slot-partition-count` table property (mismatch would silently duplicate rows).
9. **`run_bootstrap()`** — `BootstrapIceberg.java` streams the two `*.bson.gz` snapshots straight into Iceberg (no running Mongo, no PyIceberg). Skipped by `--skip-bootstrap`/`--resume`.
10. **`clear_staging()`** if `--force-clear-staging`.
11. **`start_producers(speed, ...)`** — `cdc_file_producer.py` and `events_file_producer.py` as detached compose runs. They pace by real `capturedAt`/`ts` deltas divided by `SPEED`, batch through `file_staging.py`, and on SIGTERM flush and persist their exact byte offset so `RESUME=1` seeks instead of restarting from byte 0.
12. **`submit_ingestion_jobs()`** — one `sql-client.sh -f` for the rendered 04/05/06: users upsert, installations upsert, events append.
13. **`start_compaction(mode)`** if the mode uses daemons.
14. **`print_summary()`** — Flink UI :8081, MinIO :9001, Polaris :8181, three ready-to-paste ways to query (`run_duckdb.sh`, in-container `query_console.py`, or a local DuckDB `ATTACH` block), plus the teardown caveat below. Then it exits; the stack keeps running.

`--then-compact-when-idle` is the only invocation that blocks: it prints the
summary first, then `wait_for_replay_drain()` polls until both producers exit,
waits `--drain-settle-seconds` (default 2x the checkpoint interval, so a
checkpoint in flight can commit), stops the three jobs *with savepoints*, and
starts the compaction daemons against a genuinely idle table. Idleness matters
for measurement: with a concurrent writer, a real OCC conflict is
indistinguishable from a validation bug.

> **`docker compose down -v` is not a clean slate.** It drops the named volumes
> (`minio-data`, `postgres-data`, `flink-state`) but `./staging` is a host bind
> mount, so every batch file any previous run wrote survives, and Flink (which
> reads whole directories) replays the accumulated backlog. `--skip-*-producer`
> stops files being *written*, never Flink *reading* them. For `events`, which
> has no upsert key, that is a correctness bug, not just waste. Fix by hand:
> `rm -rf staging/cdc/user/* staging/cdc/installation/* staging/events/* staging/.offsets/*`.

### Compaction modes in the PoC

| `--compaction` | What runs | Notes |
|---|---|---|
| `flink` (default) | Iceberg 1.11 maintenance framework inside the ingestion job's own post-commit topology | No Spark, no extra runtime. Only compacts *while ingestion commits* — an idle table gets nothing. Two silent-failure traps `run.py` handles: `table.exec.iceberg.use-v2-sink` defaults to false (legacy sink has no post-commit topology), and planner knobs cannot be delivered by session `SET`, so they go as `INSERT` `OPTIONS` hints. Daemons run sweep-only, because Flink has no `remove-dangling-deletes` |
| `java` | Standalone `CompactTable` daemons on plain `iceberg-core` | Works on an idle table. Sub-grouping, byte-based bin-packing, a "leave alone" size band, scoped commits, dangling-delete sweep. Picks partitions by worst **file count** |
| `dirtiest` | Same daemons, different *scheduling* | Ranks by **delete pressure** (delete rows ÷ data rows) at two levels — partitions, then files within the chosen partition — rewrites the best-yielding one, re-ranks. Matters because 40 clean files are fragmented but cheap, while 3 files carrying 500k equality deletes are what actually makes queries slow. Dirtiness can exceed 100%: an equality delete is a *key*, so a key updated ten times contributes ten delete rows while suppressing one data row |
| `none` | Nothing | Small files and delete files accumulate |

Machine-parseable log lines are a stable interface (values never contain spaces):
`docker compose logs compact-users | grep compact-metrics` gives
`event=subgroup|pass|sweep` records with `files_in/out`, `deletes_retired`,
`rows_per_sec`, `conflicted`, `time_boxed`.

### Other things under `poc/`

- `flink-sql/` — `01_create_catalog` (Polaris as a Flink catalog), `02_create_tables` (the DDL, with the partitioning reasoning inline), `03_create_file_sources` (streaming filesystem sources; a Kafka variant is kept alongside), `04/05/06` ingest templates. `flink-sql-rendered/` holds the generated output plus `probe/` scripts used to test int vs bigint keys and v2 vs v3 deletion vectors.
- `java-tools/` — `BootstrapIceberg` (cold start from BSON), `BsonUtil` (streams `*.bson.gz` with no Mongo), `ApplyRetention` (30-day events TTL: delete + `expireSnapshots`, metadata-only because the cutoff falls on a partition boundary), `CompactTable` (the daemon), `EnsureEventsTable`, `MakeRehearsalDataset`, `IcebergCatalogFactory`. Iceberg pinned one minor behind the Flink image on purpose.
- `scripts/query_console.py` — DuckDB REPL or one-shot (`--sql "..." --time`) over the Polaris catalog; `run_duckdb.sh` wraps the `ATTACH` incantation for local or in-container use.
- `scripts/bench_compaction.py` — samples query latency and table shape on two **independent** clocks (coupling them once turned a "15 second" sample into 9m24s), appending `queries.csv` and `partitions.csv` flushed per row so an interrupted run is still usable.
- `scripts/bench_duckdb_replica.py` — tests the premise the compactor is built on: keep DuckDB as a *local replica* instead of a merge-on-read reader. Measured on `installations`, MoR cost 77.7s filtered and 486.2s for `count(*)`, with 3.2x the surviving rows costing 6.3x the time, so delete application scales worse than linearly. No compaction strategy removes that cost; it only stops it growing.
- `scripts/plot_bench.py` — turns those CSVs into a single self-contained `report.html` (stdlib + Chart.js from a CDN, no pandas/matplotlib, so the report actually opens on someone else's machine).
- `scripts/bench_all_strategies.sh`, `dirtiness.sql` (per-partition dirtiness as an operator view), `probe_bucket_partition.sh`, `probe_deletion_vectors.sh`.
- `docker compose run --rm retention` applies the events TTL on demand.

---

## 2. The compactors

**Why they exist.** These Iceberg tables are written by continuous CDC upserts,
which in Iceberg v2 means **merge-on-read**: an update writes a new data file plus
an *equality-delete* file keyed on the primary key, and every reader must
anti-join surviving rows against every delete file with a higher sequence number.
Left alone, a table under load accumulates thousands of small data files and
delete files, and query latency drifts from tens of milliseconds into minutes.
Regular compaction is not an optimization here, it is the thing that keeps the
table queryable.

Each compactor is therefore **both** a compaction daemon and a query server: it
syncs Iceberg data/delete files out of S3 to local disk, reorganizes them into a
versioned base+delta layout with deletes already applied, and serves SQL over the
result via DuckDB.

### Core concepts

- **SYNC** — read the table's current snapshot through the Polaris REST catalog, resolve its manifest list, and download any data/delete file not already local (via DuckDB's `httpfs`), into `incoming/` and `incoming_deletes/`.
- **MINOR compaction** (minutes) — fold `incoming/*` into the partition's `delta.parquet` and merge new delete files, producing a fresh minor version `vXXXXXmYYY`. Cheap, keeps data fresh.
- **MAJOR compaction** (hourly, or when delta exceeds a row/ratio threshold) — merge `base.parquet` + `delta.parquet` into a new `base.parquet` under a new major version `vXXXXXM`, reset the delta, archive the old version. Expensive, restores single-large-file read performance.
- **Versioned directories + `current` symlink** — every version is written to its own directory and published by atomically replacing the `current` symlink, so readers never see a half-written state and rollback is a symlink swap. `cleanup_old_majors()` prunes.
- **Cold start** — what happens when a fresh process (or an ephemeral pod) has no warm state: load state, create tables, SYNC, load base parquet, apply a MINOR, build indexes. This is the latency that decides whether a query server can be scaled to zero. V4 pays it up front (load into DuckDB tables); V3.2 pays almost none (just register views) and pays per query instead.
- **Freshness levels** — `low` = base only (fastest, no delete application), `normal` = base + delta, `high` = base + delta + not-yet-merged `incoming/*`. Implemented either as separate views (V3.1), by rewriting the SQL at query time (V3.2), or as a base view UNIONed with incoming (V3.3).
- **Running modes** — **views over parquet** (`CREATE VIEW ... read_parquet([...], hive_partitioning=true)`, lazy, light memory), **DuckDB tables** (data loaded into DuckDB's own storage, indexed and deduplicated, faster but needs 8-10 GB and spills when it doesn't get it), or **querying S3 directly** (`source: "iceberg"` rewrites table names to `iceberg_scan('s3://...')`, i.e. pure merge-on-read with no local copy — the baseline the whole project is trying to beat).
- **NDJSON vs Arrow Flight** — two transports for the same result set. NDJSON over HTTP streams one JSON object per row in batches (`ndjson_batch_size`), human-readable and curl-friendly; Arrow Flight (gRPC, ticket = raw SQL) streams Arrow record batches with no per-row JSON encoding, which is much cheaper on wide results. HTTP also serves Arrow IPC when you send `Accept: application/vnd.apache.arrow.stream`.
- **Streaming responses and streamability** — results are streamed from a DuckDB cursor so time-to-first-byte is decoupled from total time. But `ORDER BY`, aggregation, `DISTINCT`, `OFFSET` and window functions force the engine to materialize the whole result before the first row exists. `POST /query/analyze` runs `EXPLAIN` and reports those as warnings (`OrderByRequiresMaterialization`, …), cached to `explain_cache.json` so the analysis survives restarts.

### `compactor/` — the C++ original (~8.5k lines)

Build and run:

```bash
brew install cmake curl nlohmann-json     # or the apt equivalents
mkdir -p build && cd build && cmake .. && make -j
./iceberg_compactor --app-key hesabimstb --config ../config.json --version 4
```

`config.json` holds the Iceberg/Polaris URI, namespace, tables, MinIO
credentials, compaction intervals, `memory_limit`, and the two ports
(`http_port: 8888`, `flight_port: 8815`). `main.cpp` wires it up: load config →
`LocalStorage` → `QueryEngine` (DuckDB + S3 config + EXPLAIN cache) →
`IcebergClient` → the selected compactor → Flight server on a detached thread →
HTTP `ApiServer` (blocking). `--skip-sync` starts the servers with no Iceberg
sync, for testing.

Versions, in the order they were written:

| Version | Approach |
|---|---|
| `compaction.cpp` (V1) | Vestigial first pass: a poll loop that syncs and rewrites in place. Superseded |
| `compaction_v2.cpp` | Per-partition `base.parquet` + `delta.parquet` + a materialized `.query.parquet` (`base + delta - deletes`) that queries read as a single file. Documented in `COMPACTION_SPEC.md`. Not compiled into the binary |
| `compactor_v3.cpp` (V3.1/3.2/3.3) | Versioned `vXXXXXM`/`vXXXXXmYYY` directories, `current` symlink, SYNC/MINOR/MAJOR/RECON phases, and the three freshness strategies. **V3.2** (query-time SQL rewriting, no static views) is the one that won |
| `compactor_v4.cpp` | DuckDB *tables* as the query surface, parquet only as a durability checkpoint. MINOR = incremental `INSERT OR REPLACE` / `DELETE`; MAJOR = export each partition back to a new `base.parquet`. Indexed on the join keys. The default |

`ARCHITECTURE_REVIEW.md` is a candid self-review of this codebase (three
coexisting versions, a `Logger` defined three times, a whole utility layer
copy-pasted between `compactor_base` and `compactor_v3`, dead `bloom_filter.hpp`,
a RECON phase that was a TODO stub, SQL built by string concatenation, and no
tests). It is the reason `compactor_rust` exists.

**V3.2 vs V4, measured on hesabimstb** (from `compactorV2/SPEC.md`):

| Approach | Memory limit | First query | Warm query | Memory used |
|---|---|---|---|---|
| V4 tables | 20 GB | 2500 ms | 2500 ms | 8.5 GB |
| V4 tables | 12 GB | 4700 ms | 4700 ms | spilling |
| V3.2 views | 20 GB | 4480 ms | 3863 ms | ~5 GB |
| V3.2 views | 12 GB | 4100 ms | 3800 ms | ~5 GB |

V4 is 35-50% faster *when it gets the memory*; below that it spills and loses to
V3.2. V3.2 is the cheaper, more predictable tier.

### `compactor/repl.py` — interactive client

```bash
python3 repl.py            # HTTP + NDJSON (default)
python3 repl.py --flight   # Arrow Flight
```

A `prompt_toolkit` REPL against a running compactor, and the main hands-on tool
for exercising it. What it does beyond sending SQL:

- **Both transports behind one interface.** `FlightQuery` and `HTTPQuery` expose the same `start()`, `get_page(offset, n)`, `get_buffer_size()`, `is_done()`, `ttfb`, so switching transport changes nothing else.
- **Genuinely streaming paging.** The query runs on a background thread filling a buffer while you read it. The first 10 rows print as soon as they arrive; `n` pages forward, and if you outrun the stream it waits for more rather than declaring the end. `is_done()` distinguishes "no more rows" from "not yet".
- **TTFB is reported separately from total time**, which is the number that matters for a streaming API and the one an aggregate benchmark hides.
- **One long-lived connection per process.** Previously every query opened a fresh Flight client or unpooled `requests.post`, leaking a socket per query over a long session; now there is exactly one client and one session, released by `cleanup()` on every exit path including Ctrl-D.
- **Persistent, filtered history** (`~/.compactor_repl_history`, trimmed to 1000 entries, paging commands excluded), Alt+Enter for multi-line, Ctrl+R search.
- `EXPLAIN`/`PRAGMA`/`DESCRIBE`/`SHOW` are auto-detected and printed wide/raw instead of being squeezed into the table formatter.

### `compactor/benchmark.py` — benchmark + correctness monitor

```bash
python3 benchmark.py --queries benchmark_queries.yaml --interval 10 \
                     --data-path ./data/hesabimstb
```

A polling loop that, per iteration, runs every `active` query from
`benchmark_queries.yaml` (`simple_select`, `join_basic`, `aggregation`,
`full_join_count`, …) **over both transports** and prints
`total_ms / ttfb_ms / rows` for each. It does three jobs at once:

1. **A/B transport comparison** — NDJSON (`POST /query`, streamed with `iter_lines`, `_meta`/`_error` control lines filtered out) versus Flight (`do_get` with the SQL as the ticket, timing the first Arrow batch as TTFB). Rolling avg/p50/min/max, kept in a `deque(maxlen=1000)` because an unbounded list was itself part of an observed memory growth.
2. **Cross-transport correctness** — a row-count mismatch between NDJSON and Flight for the same SQL is flagged loudly, and `dump_result: true` on a query writes both result sets to `<title>_{ndjson,flight}_<stamp>.result` (the checked-in `full_join_count_*` files are exactly these) for `compare_ndjson.sh` to diff. This is how a real divergence was caught.
3. **`DeleteFileMonitor`** — rescans the local data directory each iteration, classifies every delete parquet as *positional* (schema has `file_path` + `pos`) or *equality* (anything else) by reading its footer, and diffs against the previous scan. Falling equality rows with rising positional rows is reported as `[CONVERSION]`, and fewer positional files at equal-or-fewer rows as `[MERGE]` — i.e. it observes compaction happening from the outside, independently of the compactor's own logs.

`--source local|iceberg` on the HTTP path is what lets you benchmark the local
compacted copy against raw merge-on-read against S3.

`test_compactor_v4.py` is a pytest suite for V4: cold-start loading, MINOR
`INSERT OR REPLACE`, MINOR deletes, MAJOR export, concurrent-query correctness,
join performance.

### `compactor_rust/` — the rewrite (~3.7k lines)

A Rust port keeping **only V3.2 and V4**, the two that earned it. V2, V3.1/V3.3,
the bloom filter, the RECON stub, and the rest of the dead code are gone, and the
version-directory / Iceberg-sync / download logic that C++ duplicated per
strategy lives once in `src/partition.rs`.

```bash
cargo build --release
cargo run --release -- --config ../compactor/config.json --strategy v4 --app-key hesabimstb
# --strategy v3.2 | v4   (default v4)
```

Same wire protocol as the C++ version, so `repl.py` and `benchmark.py` work
against it unchanged: HTTP on `:8888` (`POST /query` returning NDJSON or Arrow
IPC by `Accept`, `GET /health`, `GET /cache/stats`, `POST /query/analyze`) and
Arrow Flight on `:8815`. Point `--app-key` at the C++ version's `data/` directory
to reuse the existing local parquet instead of re-downloading from S3.

| File | Purpose |
|---|---|
| `main.rs` | CLI, wiring, HTTP + Flight startup |
| `config.rs` | the same `config.json` format |
| `partition.rs` | shared version-directory management, Iceberg manifest sync, download |
| `compactor_v3_2.rs` | query-time rewrite over versioned parquet, with the delete anti-join baked into the rewritten SQL |
| `compactor_v4.rs` | DuckDB tables as the query surface |
| `query_engine.rs` | DuckDB wrapper, EXPLAIN-based streamability analysis + persistent cache |
| `iceberg_client.rs` | Iceberg REST client (OAuth, load, commit) |
| `api_server.rs` / `flight_server.rs` | axum / tonic servers |
| `util.rs` | logging, byte formatting, version naming |

Fidelity notes worth knowing: the curl `download_s3_file` in C++ was dead code
(both strategies download through DuckDB's `httpfs`), and the DuckDB connection is
now behind a real `Mutex` rather than a `shared_mutex` that was declared and never
used to guard anything.

### `compactorV2/` — splitting the two responsibilities

Implemented: two binaries (`compactor`, `queryserver`) in one Rust crate, built
from `SPEC.md`. See `compactorV2/README.md` for the full manual. The observation
is that a compactor is doing two unrelated jobs, and they want opposite
deployments:

- **Compactor** — one global, always-on service for *all* tenants. Syncs from Iceberg, downloads parquet, maintains `base`/`delta` under `/data/{client}/...`, runs MAJOR and MINOR on a per-client QoS schedule, keeps `.compactor_state.json` and `.qos_config.json`. Admin API: `POST /sync/{client}`, `POST /compact/{client}`, `GET /status/{client}`, `GET /clients`, `PUT /qos/{client}`. Tenants are discovered from the filesystem, so adding one needs no restart; a semaphore plus (priority, staleness) ordering keeps 100s of them fair on one box.
- **Query Server** — **per-client**, in four run modes: (1) one-shot local views (no Polaris, no S3, 20GB, memory profiled), (2) always-up local views, (3) always-up DuckDB tables, (4) one-shot straight through MinIO as the uncompacted merge-on-read baseline. Modes 2/3 serve NDJSON, Arrow IPC and Arrow Flight (gRPC, as SPEC §2 requires), reload on demand, and scale to zero on an idle timeout. The unmodified `compactor/repl.py --flight` and `compactor/benchmark.py` work against it.

The two communicate only through the filesystem, so the query server keeps
working if the compactor is down. Freshness (`low`/`normal`/`high`) and a
**performance tier** are QoS knobs, the tier being exactly the V4-vs-V3.2 trade
above: Premium = tables at 20GB for 2-3s queries, Standard = views at 12GB for
4-5s, Economy = views at 4GB for 8-10s.

**Memory tracing** is the feature the multi-tenant cost model needs: every query
records a peak from two independent sources (process RSS sampled every 10ms, and
DuckDB's own `duckdb_memory()` sampled through a second connection handle so the
reading happens *during* the query rather than after its buffers are freed). One
`[query-metrics]` line per query, plus response headers and a concurrency
estimate, answers "how many tenants fit on this box".

That estimate is itself validated rather than assumed: running N query servers
for N tenants and firing the same heavy query at all of them simultaneously,
measured aggregate memory came to 0.98x the predicted `N x single-server spike`
at 8M rows per tenant (0.87x at 8 tenants, 0.23x at small scale). The ratio is
never above 1.0, so sizing a box on the estimate never over-subscribes it.

The service also **cannot mutate the shared Iceberg table**: the monolith's
commit path is not ported, so no method exists, and a test fails the build if one
reappears. Confirmed against the live stack, whose snapshots and MinIO objects
were byte-for-byte unchanged after every run in this session.

Verified against the real tenant: all four modes return the catalog's own row
counts exactly (76,203,621 users and 76,959,430 installations), and the targeting
join across both is 3.4x faster on the compacted local copy than straight through
MinIO (3005ms vs 10106ms) for a byte-identical answer.

Implementing it surfaced seven real bugs. Three were concurrency races found by
`tests/concurrent_safety.py`, which drives ~65,000x the shipped compaction
cadence against a stream of live queries: a partial glob silently dropped a
quarter of the table (150,000 rows where 200,000 was correct, no error raised),
the `current` symlink swap was not atomic (`remove_file` + `symlink` leaves a
window where it does not exist, so a glob matched fewer partitions), and
superseded versions were deleted while readers were still inside them (120
failures in 794 queries). All three are now fixed and the test passes 5/5 runs
with 3,016 queries and zero wrong counts.

The other four are also fixed and regression-tested. Three are inherited from the
monolith's logic: merge-on-read reconstruction double-counted
updated rows and permanently deleted any key that was deleted then re-inserted;
`MAJOR` silently dropped every base row because a relative symlink was computed
against a non-canonicalized path (macOS `/tmp` → `/private/tmp`), leaving a link
that resolved to nothing and was therefore invisible to `read_parquet`; and
`hive_partitioning=true` on a single-partition path aborts DuckDB 1.5.5 with an
assertion failure in its stats merge. The fourth was only reachable with a live
catalog: `ATTACH` without `DEFAULT_REGION` attaches successfully and then fails
every query, because this Polaris does not vend storage credentials, which made
the S3 mode entirely unusable. Details in `compactorV2/README.md`.

Phased in the spec: split the monolith → multi-tenant QoS → scale-to-zero query
servers (Knative/KEDA) → query-pattern profiling, predictive pre-warming, tiered
storage. Phases 1-3 are implemented; phase 4 is recorded in the QoS file
(`peak_hours`, `common_filters`) but not acted on. Open questions are listed
honestly at the end of the spec: where compactor state lives, authentication,
SLA monitoring, behavior when the compactor is down, and the cost model.

---

## Reading order

1. This file.
2. `poc/README.md` — the full operational manual for the ingestion stack.
3. `poc/scripts/run.py` docstrings and `poc/flink-sql/02_create_tables.sql` — the partitioning and checkpointing reasoning.
4. `compactor/COMPACTION_SPEC.md` → `compactor/ARCHITECTURE_REVIEW.md` → `compactorV2/SPEC.md` — how the serving design arrived where it did.
5. `compactor_rust/README.md` — the cleanest monolith implementation.
6. `compactorV2/README.md` — the split: two services, four query-server modes, memory tracing.
