# compactorV2

Implementation of [`SPEC.md`](SPEC.md): the monolithic compactor split into two
programs with separate responsibilities and separate lifecycles.

| Binary | Role | Lifetime |
|---|---|---|
| `compactor` | Sync from Iceberg + organize/compact parquet, **all tenants** | always on, one per deployment |
| `queryserver` | Serve SQL over what the compactor produced, **one tenant** | four modes, from one-shot to always-on |

Neither `compactor/` (C++) nor `compactor_rust/` is touched or replaced. The
version-directory layout is the same `vNNNNNM` / `current`-symlink scheme the
V3.2 lineage uses, so the trees are structurally interchangeable (this is by
construction, from the shared `partition.rs`; serving a
`compactor_rust`-produced tree has not been run as an experiment).

```mermaid
flowchart LR
  ICE["Iceberg / Polaris<br/>+ MinIO"] -->|SYNC| C["compactor<br/>(all tenants)"]
  C -->|"MINOR / MAJOR"| FS["/data/&lt;client&gt;/…<br/>base + delta + deletes<br/>current → vNNNNNM"]
  FS --> Q1["queryserver<br/>mode 1: one-shot views"]
  FS --> Q2["queryserver<br/>mode 2: always-up views"]
  FS --> Q3["queryserver<br/>mode 3: always-up tables"]
  ICE --> Q4["queryserver<br/>mode 4: one-shot S3"]
  C -. "admin API :8890" .- OPS([operator])
  Q2 -. "POST /reload" .- C
```

The two processes share **no** runtime channel. Their only contract is the
directory layout, defined once in `src/core/layout.rs` and linked by both. A
query server keeps serving when the compactor is down (just on staler data),
which is the property SPEC §3 asks for and the reason the query server never
reads the compactor's state file.

## Build and run

```bash
cd compactorV2
cargo build --release

# compaction service: all tenants under <data_root>, admin API on :8890
./target/release/compactor --config ../compactor/config.json --data-root ./data

# one deterministic pass over every tenant, then exit (for cron, or to set up
# a reproducible state before a benchmark)
./target/release/compactor --config ../compactor/config.json --once
./target/release/compactor --config ../compactor/config.json --once --no-sync   # local only
```

`../compactor/config.json` works unchanged: every field this crate adds
(`data_root`, `server.admin_port`, `compaction.tenant_concurrency`,
`compaction.registry_rescan_secs`) has a default.

## The four query-server modes

```bash
Q=./target/release/queryserver
CFG=../compactor/config.json

# 1. one-shot local views: no Polaris, no S3, 20GB, memory profiled
$Q --config $CFG --client hesabimstb --mode oneshot-local-views \
   --sql "select count(*) from users"

# 2. always-up local views: fast start, lazy parquet reads
$Q --config $CFG --client hesabimstb --mode local-views --port 8888

# 3. always-up local tables: slow start, fastest queries, needs the RAM
$Q --config $CFG --client hesabimstb --mode local-tables --memory-limit 20GB

# 4. one-shot through MinIO: raw Iceberg merge-on-read, the baseline
$Q --config $CFG --client hesabimstb --mode oneshot-s3 \
   --sql "select count(*) from users"
```

Modes accept short aliases and numbers: `1`/`oneshot-views`, `2`/`views`,
`3`/`tables`, `4`/`s3`.

| | 1. one-shot views | 2. local views | 3. local tables | 4. one-shot S3 |
|---|---|---|---|---|
| Query surface | views over local parquet | views over local parquet | DuckDB tables in RAM | Iceberg via MinIO |
| Lifetime | one query, then exit | until idle/shutdown | until idle/shutdown | one query, then exit |
| Polaris at query time | never | never | never | every query |
| Default memory | **20GB** | tenant tier | tenant tier | tenant tier |
| `httpfs`/`iceberg` ext. | not loaded | not loaded | not loaded | both loaded |
| Startup cost | ~100ms (glob only) | ~100ms | full table load | catalog attach |
| Serves HTTP/Arrow | no (stdout) | yes | yes | no (stdout) |

**Mode 1 is the one the multi-tenant cost model rests on**, so it is
specialized hardest:

- **It never contacts Polaris**, at startup or per query. A one-shot process that phoned the catalog would put an OAuth handshake in front of a query whose whole budget is a few seconds, and would fail when the catalog is down despite every byte it needs being on local disk.
- **It defaults to a 20GB memory limit regardless of the tenant's tier.** A process that exits after one query shares its budget with nothing, so the tier must not throttle it. The always-up modes do follow the tier, because they hold their footprint for hours next to other tenants' servers.
- **It does not load `httpfs`.** Nothing it reads is remote, and skipping the extension removes an `INSTALL` that can reach the extension repository on a cold cache: a startup network dependency in the mode whose selling point is having none.
- **It uncaps DuckDB's thread count.** The monolith pinned 4, which throttles a one-shot query on a big box for no reason.

Modes 2 and 3 differ only in where the data lives, and neither dominates: per
SPEC §6, tables are 35-50% faster given ~20GB but *slower* than views at 12GB
because they spill. That is why the choice is exposed rather than inferred.

Mode 4 is not a tier, it is the **baseline**: what queries cost with no
compactor at all, paying full merge-on-read. Keeping it in the same binary
behind the same API is what makes "is compaction worth it" answerable with one
query text and two `--mode` values.

## Memory tracing and concurrency estimation

Every query in every mode records a memory profile, from two independent
sources, because neither alone answers the sizing question:

- **Process RSS**, sampled every 10ms on a background thread. This is the number the kernel and the OOM killer act on, so it is what sizes a container. It is also sticky: allocators return pages lazily, so RSS after a big query stays high and *understates* the marginal cost of a second query.
- **DuckDB's own `duckdb_memory()`**, sampled on the same schedule through a *second connection handle*. This is the number `memory_limit` governs. It is read through a separate handle on purpose: the query holds the main connection lock for its whole duration, so reading afterwards would report the idle engine's footprint after buffers were freed and call it the query's peak (measured: 432KB instead of 319MB).

```
$ queryserver --client big --mode oneshot-local-views --no-rows --repeat 3 \
    --sql "select prf_rgn, segment, count(*), count(distinct name) from users group by 1,2 order by 3 desc"

-- run 1/3 (cold): 1000 rows in 405ms (ttfb 402ms)
--   memory: limit=20GB rss_before=54.00 MB rss_peak=297.69 MB spike=243.69 MB retained=244.55 MB duckdb=319.46 MB samples=25
--   note: query is not streamable (OrderByRequiresMaterialization, ...), so the result
--         materializes before the first row - this is normally what a large spike is
-- run 2/3 (warm): 1000 rows in 364ms (ttfb 361ms)
--   memory: limit=20GB rss_before=298.58 MB rss_peak=354.50 MB spike=55.92 MB retained=55.89 MB duckdb=319.30 MB samples=23
-- peak spike across 3 run(s): 243.69 MB
-- resident baseline (excluding the spike): 140.19 MB
-- estimated concurrent queries of this shape within 20GB: 83
--   (multi-tenant: roughly 83 such tenants querying at once, since a tenant
--    normally has at most one query in flight)
```

`--repeat N` reports each run separately, labelled cold/warm. That is the only
honest way to quote a mode's latency, since the first run pays for a cold page
cache and empty DuckDB buffers.

Machine-parseable, one line per query, treated as an interface (values never
contain spaces, so a whitespace split always parses):

```bash
grep query-metrics compactor.log
```

```
[query-metrics] client=big mode=oneshot-local-views status=ok rows=1000 duration_ms=405 \
  prepare_ms=100 memory_limit=20GB rss_before=56623104 rss_peak=312152064 rss_after=... \
  rss_spike=255528960 rss_retained=... duckdb_peak=335020032 samples=25 \
  sample_interval_ms=10 well_sampled=true
```

Two honesty features worth knowing:

- **`well_sampled`** is false when fewer than 3 samples were taken, i.e. the query finished inside one sampling interval. The peak is then a *bound*, not a measurement, and both the CLI and the `X-Memory-Well-Sampled` header say so. Sampling is used rather than an allocator hook because a global allocator wrapper makes every allocation pay for a counter, distorting the latency being measured.
- **A zero spike refuses to produce a concurrency estimate** rather than reporting infinity. A number that would size a cluster wrong is worse than no number.

### Is the concurrency estimate actually right?

The estimate is arithmetic -- `(budget - baseline) / worst_spike` -- derived from
one process running one query. That is exactly the kind of number that is wrong
in practice, so `tests/multitenant_capacity.py` checks it: start N query servers
for N tenants, fire the same heavy query at all of them at once, and compare the
measured aggregate RSS against N x the single-server figure.

| Tenants | Rows each | Single-server spike | Predicted (N x) | **Measured** | Ratio |
|---|---|---|---|---|---|
| 4 | 400 K | 62 MB | 0.241 GB | 0.056 GB | **0.23x** |
| 4 | 8 M | 794 MB | 3.101 GB | 3.032 GB | **0.98x** |
| 8 | 4 M | 551 MB | 4.306 GB | 3.748 GB | **0.87x** |

The ratio is **never above 1.0**, which is the direction that matters: the
estimate is not optimistic, so a box sized on it will not be over-subscribed. At
a workload large enough for memory to dominate (8 M rows/tenant) it is accurate
to **2%**; at small scales it is conservative by ~4x, because a query whose spike
is tens of MB is mostly fixed per-process cost that does not actually stack.

So "4 such tenants fit in 20 GB" is usable as a floor. Two caveats worth stating:
it was validated up to 8 concurrent servers, not 100s, and all tenants ran the
same query shape at the same instant -- the worst case for memory, which is the
right thing to size against but not what a real fleet looks like.

The always-up modes expose the same data per request as headers
(`X-RSS-Spike-Bytes`, `X-RSS-Peak-Bytes`, `X-DuckDB-Bytes`,
`X-Memory-Well-Sampled`), plus a trailing `_stats` NDJSON line, so a benchmark
client can attribute a spike to the query it just sent without correlating
timestamps against a log. `GET /stats` reports the worst spike seen so far and
the resulting concurrency estimate.

## APIs

### compactor (admin, `:8890`)

```
GET  /health
GET  /clients                       all tenants + status
POST /clients/{client}              register (optional QoS body)
GET  /status/{client}
GET  /qos/{client}
PUT  /qos/{client}                  replace a tenant's QoS
POST /sync/{client}[?wait=false]
POST /compact/{client}[?phase=minor][?wait=false]
```

Triggers are **synchronous by default** and return the phase's own report: the
reason to call `POST /compact` by hand is to find out what it did, and a `202`
would force a second call plus a guess about whether those numbers are from
this run.

There is deliberately **no** reload-notify endpoint here. SPEC §3 lists that
signal, but it points compactor → query server, and the compactor has no
business tracking which ephemeral query servers exist. The query server owns
that decision, via its own `/reload` and staleness check.

### queryserver (`:8888`, always-up modes)

```
GET  /health          mode, tables, idle countdown
GET  /stats           memory, concurrency estimate, cache, staleness
POST /query           NDJSON, or Arrow IPC via Accept
POST /query/analyze   EXPLAIN-based streamability
POST /reload          re-register views / reload tables from disk
POST /shutdown        graceful exit, for a draining pod
```

Arrow Flight (gRPC) runs alongside on `server.flight_port` (8815), because
SPEC §2 lists the query server's job as "Listen for queries (HTTP + Flight)".
The ticket is the raw SQL string, matching the monolith's convention, so
`compactor/repl.py --flight` and `compactor/benchmark.py` work unchanged --
verified by running the unmodified `benchmark.py` against this server and
confirming both transports return identical row counts. `--no-flight` disables
it. `DoGet`, `GetFlightInfo` and `GetSchema` are implemented;
`DoPut`/`DoExchange` are deliberately not, since the query server is read-only
and writes go through the compactor.

`GetFlightInfo` is worth a note: it returns the schema via
`FlightInfo::try_with_schema`, not by stuffing a `FlightData` header into the
`schema` field as the C++ monolith and `compactor_rust` both do. That field
wants a bare schema flatbuffer, and the monolith's encoding makes pyarrow raise
`Invalid flatbuffers message` -- which is very likely why `benchmark.py` skips
`GetFlightInfo` and calls `do_get` with the SQL directly. It also probes the
schema with a `LIMIT 0` wrapper instead of running the query and discarding the
rows, so the normal Flight sequence doesn't execute the query twice. Flight shares the surface, the concurrency gate, the idle timer and the
memory accounting with HTTP: a per-protocol gate would let a client double the
intended concurrency by using both ports.

NDJSON is **genuinely streamed**: the query runs on a dedicated thread pushing
64KB chunks through a bounded channel that the response body drains. The bound
is load-bearing. An unbounded channel would let a fast query feeding a slow
client buffer the whole result set, which both defeats streaming and corrupts
the memory measurement (the spike would include the response buffer rather
than the query). Bounded means a slow client applies backpressure to DuckDB,
and a disconnected client aborts the query instead of having it drain into a
dropped buffer.

`--max-concurrent-queries` **rejects** past its limit with `429` rather than
queueing, because an unbounded queue turns a load spike into unbounded latency
*and* unbounded memory. The rejection body says to run more servers instead,
which is the design.

`--idle-timeout-secs N` exits after N seconds with no request: the scale-to-zero
half of SPEC §2's Model A. `0` (default) is Model C, always-on.

## Per-tenant QoS

Lives with the tenant's data at `<data_root>/<client>/.qos_config.json`, so
adding a client is a directory plus a file and needs no restart. JSON rather
than SPEC's YAML because the compactor *writes* this file back; field names and
semantics are unchanged.

```json
{
  "client": "hesabimstb",
  "qos": {
    "freshness": "normal",
    "performance_tier": "premium",
    "priority": "high",
    "minor_compaction_interval": "5m",
    "major_compaction_interval": "1h",
    "max_incoming_files": 100,
    "query_schedule": "burst",
    "peak_hours": [9, 17],
    "common_filters": ["user_id", "plt"]
  }
}
```

- **`freshness`**: `low` = base only, `normal` = base+delta, `high` = base+delta+incoming.
- **`performance_tier`**: `premium` → mode 3 at 20GB, `standard` → mode 2 at 12GB, `economy` → mode 2 at 4GB (SPEC §6's measured table). The query server reads this for its defaults; nothing else branches on it.
- **`priority`**: orders tenants when more want compaction than `tenant_concurrency` allows. Ties break on staleness, so a `high` tenant with nothing to do cannot starve a `low` tenant that has waited an hour.
- **`query_schedule`/`peak_hours`/`common_filters`**: recorded for SPEC §7's pre-warming and pre-sorting. Not acted on yet, and saying so is better than implying otherwise.

A **missing** QoS file yields defaults. A **malformed** one is an error that
refuses to start that tenant, because silently serving a customer at the wrong
tier is worse than not starting. Sync state (`.compactor_state.json`) takes the
opposite policy: a corrupt file degrades to empty, since the only cost is one
redundant manifest walk.

## Measured on the real tenant (76.2M users)

Run against the live PoC stack (Polaris + MinIO from `poc/`, 8.3 GiB of Parquet
in MinIO). Two real tables were synced and served:

| Table | Catalog rows | Files | Partitions | SYNC | MINOR |
|---|---|---|---|---|---|
| `users` | 76,203,621 | 48 | 6 (`slot_bucket`) | 4.89 GB in 82s | 6 bases, ~817 MB each, 12.8s |
| `installations` | 76,959,430 | 75 | 9 (`plt`) | 7.64 GB in 77s | 9 bases, 10.6s |

**Every mode returned exactly the catalog's own row count** for both tables
(76,203,621 and 76,959,430). That agreement is the headline: it is what makes
the latency numbers below comparisons rather than coincidences.

| Query | 1. one-shot views | 2. views | 3. tables | 4. S3 (no compactor) |
|---|---|---|---|---|
| `count(*)` | 22ms (cold) | — | — | 41ms |
| `group by prf_rgn` + `count(distinct user_id)` | **2171ms** cold / 1989ms warm | 2020-3715ms | 3168-3913ms | **6782ms** |
| point lookup by `user_id` | — | 250ms | **2ms** | — |
| filtered `count(*)` (`prf_rgn='TR'`) | — | 89ms | 142ms | — |
| startup | 42-105ms | 50ms | **44s** (6.3s load + indexes) | 168-229ms |
| peak RSS spike (aggregation) | 4.68 GB | 5.02 GB | 2.25 GB (+9.4 GB resident) | 5.34 GB |
| DuckDB peak (aggregation) | 4.68 GB | 5.03 GB | **20.0 GB (at the limit)** | 5.34 GB |
| est. concurrent queries in 20GB | 4 | 4 | — | 3 |

`MAJOR` at real scale, measured by the acceptance run: a real Iceberg data file
(1,033,937 rows, every key already present in base) staged back into `incoming/`,
folded to a delta and merged, rewrote a **12,697,450-row partition in 4.7s
(2.7M rows/sec)** and left the table's total at exactly 76,203,621. The count not
moving is the assertion: a merge that failed to deduplicate would have grown it
by ~1M.

The query the whole architecture exists for -- a targeting join across both real
tables (`installations` ⋈ `users`, filtered to `plt = 2`, `count(distinct iid)`
by region) -- run through the compacted local copy and through raw Iceberg:

| | 1. one-shot local views | 4. S3 (no compactor) |
|---|---|---|
| latency | **3005ms** | **10106ms** (3.4x) |
| peak RSS spike | 5.06 GB | 6.55 GB |
| DuckDB peak | 5.17 GB | 6.42 GB |
| samples | 201 | 772 |
| result | identical (22.0M TR / 91.7k DE / 46.9k SY / 32.8k US) | identical |

Five things worth reading off this, none of which was predictable from the spec:

- **Compaction is worth 3.1-3.4x on real queries** (aggregation 2171ms vs 6782ms; targeting join 3005ms vs 10106ms), which is precisely the comparison mode 4 exists to enable. It also costs 1.5 GB less peak memory, so it buys concurrency as well as latency.
- **A 76M-row `count(distinct)` spikes ~4.7 GB, so only 4 such tenants fit in 20GB.** That is the multi-tenant packing answer, and it is a very different number from the ~5000 concurrent queries a `count(*)` suggests. Sizing a fleet on the cheap query would be off by three orders of magnitude.
- **RSS and DuckDB's own accounting agree to within 0.2%** on the view modes (4.68 GB vs 4.68 GB, 160 samples), which is the cross-check that makes either trustworthy.
- **Mode 3 did not beat mode 2 on aggregations here; it lost.** Its DuckDB peak pinned the 20 GB limit exactly, i.e. it was already spilling, reproducing SPEC §6's "V4 with insufficient memory becomes slower than V3.2" at a *higher* limit than the spec measured. On this hardware, 76M rows in tables plus an aggregation does not fit in 20 GB.
- **Mode 3 wins enormously where its indexes apply: 2ms vs 250ms on a point lookup, 125x.** So the tier choice is genuinely workload-dependent, not a straight ordering, which is the reason the modes are selectable rather than inferred.

Reproducing it:

```bash
cd ../poc && python3 scripts/bring_up_catalog.py     # MinIO + Postgres + Polaris only, no Flink replay
cd ../compactorV2
./target/release/compactor   --config /path/to/config.json --client hesabimstb --once
./target/release/queryserver --config /path/to/config.json --client hesabimstb \
  --mode oneshot-local-views --no-rows --repeat 2 --sql "select count(*) from users"
```

## It cannot touch the shared Iceberg table

compactorV2 reads the catalog and the warehouse; it never writes to either. That
is enforced by construction rather than by care: the monolith's
`commit_rewrite_delete_files` (which POSTed `rewrite-files` to `/commits`) is
**not ported**, so there is no method to call, and `tests/readonly_catalog.rs`
fails the build if a `/commits` reference, a non-OAuth `POST`, a `PUT`/`DELETE`,
or a `COPY ... TO 's3://...'` ever appears in the source. Committing compaction
results back to a live table is the PoC's `CompactTable.java`, which carries the
optimistic-concurrency discipline needed against a running Flink writer.

Verified on the live stack after a full acceptance run plus five
concurrency-safety runs: the tenant's Iceberg tables still had exactly 8
snapshots each, whose newest write predated the session by hours, and the MinIO
bucket held its original 8.3 GiB / 174 objects with nothing newer than 3 hours.

## Concurrent compaction safety

`tests/concurrent_safety.py` answers the question the whole compact-while-serving
design rests on, and which was previously only *asserted in a comment*: can a
query observe an inconsistent file set while MAJOR rewrites underneath it?

It hammers a tenant with fresh one-shot query servers (each re-globs, so each is
a fresh chance to land inside a swap window) while MAJOR rewrites the same
partitions ~16 times per second -- roughly **65,000x** the shipped default
cadence of one MAJOR per hour. Every staged file's keys already exist in base, so
the correct count never changes and any deviation is unambiguous.

It found three real bugs, in decreasing order of nastiness. Latest state:
**5 consecutive runs, 3,016 queries, ZERO wrong counts, 4 transient errors
(0.13%)** across ~4,060 concurrent MAJOR rewrites.

**1. A partial glob silently dropped a quarter of the table.**
`scan_table_structure` included a file class if *any* partition had it, but
`*/current/delta.parquet` expands to only the partitions that have one, and
DuckDB errors only on a **zero**-match glob -- a partial match is a silent
subset. With 3 of 4 partitions holding a delta mid-compaction, a query counted 3
partitions of delta against 4 of base and returned 150,000 where 200,000 was
correct. No error anywhere. This is the worst class of bug the project can have:
a wrong number that looks right. Fixed by requiring a class to be present in
*every* partition before it can be globbed (`incoming/` keeps "any" semantics,
because it is additive per partition and can only under-report freshness, never
lose committed rows).

**2. The `current` symlink swap was not atomic.** `remove_file` then `symlink`
leaves a window where `current` does not exist, so a concurrent glob matched
fewer partitions -- again silently short. Both the C++ monolith and
`compactor_rust` do it this way. Fixed with `rename(2)` over the existing path,
which is atomic on POSIX: a reader sees the old target or the new one, never
absence.

**3. Superseded versions were deleted while readers were still in them.** The
comment claimed the swap made the old version "unreachable by a new query",
which is true and irrelevant: a query that *already* resolved the glob is still
reading those files. Deleting immediately produced 120 failures in 794 queries
(`IO Error: Cannot open file .../base.parquet`). Fixed with a 5-minute reader
grace period before reclamation, sized at ~30x the slowest query measured on the
real tenant (10.1s). Notably this bug produced **zero** wrong counts, which is
the atomic-swap property doing exactly its job: correctness held, liveness did
not.

Two retry layers close the residual scan-then-use gap, which no amount of
pre-checking can eliminate (any check is stale the moment it returns): surface
preparation and query execution each retry up to 3 times over ~150ms, but only
for narrowly-matched missing-file errors under the tenant tree, and only before
any byte has reached the client. A genuinely broken tenant still fails fast with
its real error.

## Four more bugs this implementation found and fixed

These are separate from the three concurrency bugs above. The first three exist
in the monolith's logic and are silent: none produces an error, all three
produce wrong answers or lost data. The fourth was only reachable once a live
Polaris was running.

**1. Merge-on-read reconstruction was wrong twice.** The monolith unioned
`base + delta` and anti-joined the delete keys. That double-counts every
updated row (an upsert writes a new data file without removing the old one, so a
key in both files is one row, not two), and it permanently deletes any key that
was deleted and later re-inserted (an Iceberg equality delete only suppresses
rows in files with a *lower* sequence number; it is not a statement that the key
is gone forever). Both are now handled by deduplicating on the primary key
preferring the newest generation, and gating the delete anti-join on
`__gen = 0`. Verified against independently computed ground truth: 1980/1980/1982
rows for low/normal/high, a re-inserted key surviving, and delta values winning
over base.

**2. `MAJOR` silently dropped every base row.** MINOR symlinks `base.parquet`
forward instead of copying it (that symlink is why MINOR can run every few
minutes on a multi-GB partition). The relative link target was computed with
`canonicalize` applied to only one side, and on macOS `/tmp` is itself a symlink
to `/private/tmp` -- so the two paths shared no common prefix and the result had
the wrong number of `..` hops. The link existed, resolved to nothing, and was
therefore invisible to `read_parquet`, so MAJOR compacted the delta alone and
wrote a "compacted" base containing 51 rows instead of 991. Now both sides are
canonicalized and every created symlink is verified to resolve before the
version is published.

**3. `hive_partitioning=true` on a single-partition path aborts DuckDB 1.5.5.**
Reading `.../slot_bucket=0/current/base.parquet` with hive partitioning on makes
DuckDB inject a `slot_bucket` column derived from the path, duplicating the one
the file already stores; merging the two column statistics fails an assertion
(`numeric_stats.cpp:41`) and kills the process. Not catchable by a compaction
pass, so hive partitioning is now an explicit `HivePartitioning` parameter:
`Derive` for table-wide globs (which need it for pruning), `FilesOnly` for
single-partition reads.

**4. `ATTACH` without `DEFAULT_REGION` makes mode 4 unusable.** Found only once
a live Polaris was available: the `ATTACH` succeeds, then *every query* fails
with "No region was provided via the vended credentials, and no region could be
found via environment variables". This PoC's Polaris does not vend storage
credentials (a documented limitation in the PoC README), so nothing supplies a
region unless it is passed explicitly. The failure is at query time, not attach
time, which is why it survives any amount of testing that stops at "the catalog
connected". Fixed by passing `iceberg.s3_region`; mode 4 then returns the
correct 76,203,621.

The reconstruction SQL is built by **one** function
(`layout::merge_select_sql`) used by both the query server's views/tables and
the compactor's MAJOR. That is not tidiness: if MAJOR merged rows by different
rules than the views read them, a query's answer would change depending on
whether compaction had run, which from the outside is indistinguishable from
data loss. The end-to-end check is that `count(*)` is identical before and
after a MAJOR (verified: 1982 both sides).

## Tests

```bash
cargo test                    # 41 unit tests + 3 read-only guards
cargo clippy --all-targets    # clean, no warnings

# end-to-end against a live catalog: 26 checks, one per requirement
cd ../poc && python3 scripts/bring_up_catalog.py
cd ../compactorV2 && cargo build --release
python3 tests/acceptance.py            # ~12.5 GB download, ~10 min
python3 tests/acceptance.py --table users   # half the download

# the concurrency race, runnable alone while iterating on it
python3 tests/concurrent_safety.py --seconds 60

# does the single-server memory estimate predict N-tenant reality?
python3 tests/multitenant_capacity.py --tenants 4 --rows 8000000
```

`tests/acceptance.py` is the whole-system feedback loop, and it is the artifact
to run before trusting any claim in this README. Ground truth is the Iceberg
catalog's own `total-records`, read from Polaris over REST -- an external
authority neither service can influence, which is what makes agreement
meaningful. Every requirement maps to one `REQ-*` line with a verdict, and a
requirement with no runnable check reports SKIP with the reason rather than
passing quietly. Last run: **28 passed, 0 failed, 2 skipped** (including
`REQ-FLIGHT`, `REQ-COMPAT` for the unmodified Python tooling, and `REQ-SAFE`
which delegates to `concurrent_safety.py`).

It was written after the implementation and immediately found two things
incremental testing had missed -- both bugs in the *checks*, which is its own
lesson: `MAJOR` looked like it never ran (the first `--once` had already
consumed the delta, so the second correctly did nothing), and the QoS
round-trip looked broken (the check searched stderr, while `util::log` writes
to stdout). It also turned two weak assertions into real ones: `REQ-RESUME` now
verifies the persisted state accounts for all 123 files rather than just
observing a zero download, and `REQ-SPLIT` now proves isolation by pointing the
catalog and S3 at a dead port and confirming a local query still answers
correctly.

The interesting ones assert the properties above rather than restating the
code: the two merge-on-read rules, that an absent file class is never globbed
(DuckDB fails the *entire* `read_parquet` call if one pattern in the list
matches nothing, so including `delta.parquet` before the first MINOR would break
every query), that `events` never dedups (identical append-only rows are real
data), that symlinks resolve on the real filesystem (pure path arithmetic cannot
catch bug 2), that a client name cannot escape `data_root`, that mode 1 ignores
the tier when choosing memory, and that the DuckDB probe captures a value that
only exists while the query runs.

## Known gaps

- **`events` is untested with real data.** The live catalog's `events` table has no snapshots (the CDC replay was never run here), so the append-only path -- the one where a primary-key dedup would be actively wrong -- is covered only by unit tests and synthetic fixtures, not by 76M real rows like `users`.
- **The capacity estimate is validated to 8 concurrent servers, not 100s.** The ratio held at 0.87-0.98x there (see above), and its error direction is safe, but SPEC §1's "100s of clients" is extrapolation from 8.
- **No delete files were exercised at real scale.** The catalog's current snapshot reports `total-delete-files: 0`, because the Flink CDC replay that generates equality deletes was not run. The delete-application and generation-gating logic is verified against synthetic fixtures with ground truth, not against real merge-on-read pressure -- which is the workload compaction exists for.
- **`MAJOR` does not commit back to Iceberg.** It reorganizes local parquet only. The monolith's RECON phase was an unimplemented stub and was not carried forward; committing compaction results back to the catalog is the PoC's `CompactTable.java`, not this.
- **`peak_hours`/`query_schedule`/`common_filters` are recorded, not acted on** (SPEC §7 pre-warming, pre-sorting, tiered storage).
- **Primary keys are hardcoded per table name** (`users`→`user_id`, `installations`→`iid`, `events`→none), as in the monolith. They cannot come from Iceberg here, because the local parquet copies carry no such metadata and the local one-shot modes are forbidden from calling Polaris. A per-tenant override belongs in the QoS file once a second tenant shape appears.
- **No authentication on either API**, and SPEC §9's open questions (state store, auth, SLA monitoring, cost model) are unanswered.
