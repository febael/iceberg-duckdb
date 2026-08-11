# PoC: Flink + Iceberg (Polaris catalog) + DuckDB — single tenant

Validates the design in `../ARCHITECTURE.md` against the real `hesabimstb`
tenant data already sitting in `../mongo-dump/`. See that doc for the "why";
this is the "how to run it."

## What this stands up

```
 mongo-stream     ┌────────────────┐   paced,     ┌──────────────────────┐
 .jsonl   ───────►│  cdc-producer  │   batched    │   ./staging/          │
                  │  (replay@Nx)   ├─────────────►│   cdc/user/           │
                  └────────────────┘   JSON files │   cdc/installation/   │
 user_events.json ┌────────────────┐              │   events/             │
 ────────────────►│ events-producer│─────────────►│                       │
                  │  (replay@Nx)   │              └──────────┬────────────┘
                  └────────────────┘                         │ filesystem
                                                              │ source, streaming
 user/installation                                  ┌────────▼────────┐
 .bson.gz  ──────────────────────────────────────►  │  Flink cluster  │
 (one-off bootstrap, pyiceberg)                     │  (SQL client)   │
 [events has no bootstrap -- the whole              └────────┬────────┘
  dataset is the streamed window itself]                     │ upsert (users/installations)
                                                               │ append (events)
                                                      ┌────────▼────────┐        ┌────────┐
                                                      │  Apache Polaris │◄──────►│ MinIO  │
                                                      │  (REST catalog) │        │  (S3)  │
                                                      └────────┬────────┘        └────────┘
                                                               │
                                                      ┌────────▼────────┐
                                                      │  DuckDB console │  ← arbitrary SQL,
                                                      │ (Iceberg ext.)  │    run anytime during
                                                      └─────────────────┘    the 2h15m replay
```

There's no message broker in this pipeline. The producers write paced,
batched, newline-delimited JSON files into a shared `./staging/` directory;
Flink's `filesystem` table connector, in streaming/monitor mode, picks up
new files as they land. This PoC replays a static capture rather than a
live CDC source, so a broker in the middle wasn't adding fidelity to
anything actually under test — see `ARCHITECTURE.md` §2 for the full
reasoning and the trade-off against production (which does use Kafka).

Three Iceberg tables, one tenant: `users` and `installations` are upsert
tables seeded from the real Mongo snapshot then kept current by the CDC
replay; `events` is append-only and partitioned by `(day, ecode)` (see
`flink-sql/02_create_tables.sql` for the full reasoning) with no separate
bootstrap step, since `user_events.json` already *is* the entire window
being simulated.

## Prerequisites

- Docker + Docker Compose v2
- Python 3.9+ on the host to run `scripts/run.py` (stdlib only, no pip
  install needed for the orchestrator itself)
- ~20 GB free disk (the source BSON dumps are ~14 GB; Iceberg/Parquet copies
  add more) and enough RAM to be comfortable running Flink + Polaris + MinIO
  locally (16 GB+ recommended)
- No local Java/Maven needed -- `bootstrap`/`retention` build inside Docker
  (`java-tools/Dockerfile` is a multi-stage Maven build)

## Layout

```
poc/
├── docker-compose.yml
├── .env.example              ← copy to .env and adjust if needed
├── staging/                  ← shared producer→Flink handoff directory (runtime only)
├── flink/
│   └── Dockerfile             ← Flink + Iceberg + S3 connector jars
├── flink-sql/
│   ├── 01_create_catalog.sql  ← registers Polaris as a Flink catalog
│   ├── 02_create_tables.sql   ← Iceberg table DDL (users, installations, events)
│   ├── 03_create_file_sources.sql ← filesystem source tables (streaming mode)
│   ├── 04_cdc_ingest_users.sql
│   ├── 05_cdc_ingest_installations.sql
│   └── 06_ingest_events.sql
├── java-tools/                ← bootstrap + retention, see ARCHITECTURE.md §3 for why Java, not PyIceberg
│   ├── pom.xml                 ← iceberg-core, pinned one minor version behind flink/Dockerfile on purpose (see pom.xml)
│   ├── Dockerfile              ← multi-stage: Maven build -> JRE runtime
│   └── src/main/java/com/netmera/iceberg/
│       ├── IcebergCatalogFactory.java  ← shared Polaris REST catalog connection
│       ├── BsonUtil.java               ← streams *.bson.gz without a running Mongo
│       ├── BootstrapIceberg.java       ← one-off cold-start load (users/installations)
│       └── ApplyRetention.java         ← 30-day events TTL: delete + expireSnapshots
└── scripts/
    ├── requirements.txt         ← just duckdb now (bootstrap/retention moved to java-tools/)
    ├── run.py                   ← single entry point, see "Quick start" below
    ├── file_staging.py          ← shared batched-write helper used by both producers
    ├── cdc_file_producer.py     ← replays mongo-stream.jsonl into ./staging/cdc/*
    ├── events_file_producer.py  ← replays user_events.json into ./staging/events/
    └── query_console.py         ← interactive/one-shot DuckDB query runner
```

## Quick start (single script)

```bash
cd poc
cp .env.example .env

python3 scripts/run.py
```

This brings up the whole stack, registers the catalog/tables, cold-fills
Users and Installations from the real Mongo snapshot, starts the CDC +
events replay, submits the three Flink ingestion jobs, and drops you
straight into the DuckDB console — the "live system" is then queryable
directly:

```
duckdb> select count(*) from users;
duckdb> select * from installations where plt = 2 limit 10;
duckdb> select ecode, count(*) from events group by 1 order by 2 desc limit 10;
-- three-way targeting-style query: installations on platform 2 whose user
-- fired a specific event, joined back to user region. i.plt is kept in the
-- SELECT (redundant, always =2 here) to avoid a known duckdb-iceberg crash
-- on upsert tables -- see "Known limitations" below.
duckdb> select u.prf_rgn, i.plt, count(distinct i.iid)
        from installations i
        join events e on e.iid = i.iid
        join users u on u.user_id = i.user_id
        where i.plt = 2 and e.ecode = 'n:oa'
        group by 1, 2 order by 3 desc;
duckdb> .quit
```

Leaving the console (`.quit` / Ctrl-D) does not stop the stack — Flink and
the replay keep running. Reconnect any time with
`docker compose run --rm duckdb-console`, and tear everything down with
`docker compose down -v`.

> **`docker compose down -v` does NOT give you a clean slate.** It removes the
> named volumes (`minio-data`, `postgres-data`, `flink-state`), but `./staging`
> is a **host bind mount**, not a volume, so every CDC/event batch file any
> previous run ever produced survives it. Flink's file sources read a whole
> directory (`file:///staging/cdc/user` etc., see
> `flink-sql/03_create_file_sources.sql`), so the next run replays that entire
> accumulated backlog — several sessions' worth — regardless of `--speed`, and
> **regardless of `--skip-cdc-producer`/`--skip-events-producer`**, which only
> stop new files being *written*, never stop Flink *reading* what's already
> there. Symptoms: far more Iceberg snapshots and equality-delete files than
> the replay window should produce, and duplicated `events` rows (unlike
> users/installations, `events` has no upsert key, so a duplicate replay is a
> real correctness problem, not just waste).
>
> `--force-clear-staging` deliberately does not help if you also passed a
> `--skip-*-producer` flag: it only clears directories for producers that are
> about to run, on the reasoning that a skipped producer's files are the ones
> you want Flink to keep reading. For a genuinely clean slate, wipe it by hand:
>
> ```bash
> docker compose down -v
> rm -rf staging/cdc/user/* staging/cdc/installation/* \
>        staging/events/* staging/.offsets/*
> ```

**Flags** (see `python3 scripts/run.py --help`):

| Flag | Range | Default | Effect |
|---|---|---|---|
| `--speed` | 0.1 – 5.0 | 1.0 | Replay speed multiplier, applied to both the CDC and events streams |
| `--checkpoint-interval` | 5s – 10m (tenant QoS bound) | `60s` | Flink checkpoint interval for all three ingestion jobs |
| `--skip-bootstrap` | flag | off | Skip the cold-start load (use on reruns against an already-seeded stack) |
| `--skip-cdc-producer` / `--skip-events-producer` | flag | off | Don't (re)start that replay producer. **Stops new batch files being written; does NOT stop Flink reading the ones already in `./staging`** — see the warning above. A run with both skips can still ingest a full multi-session backlog |
| `--force-clear-staging` | flag | off | Delete existing `./staging` files for the producers about to run. The only thing in this script that clears staging — `docker compose down -v` does not, because it's a bind mount. Clears nothing for a producer you also skipped, by design |
| `--no-console` | flag | off | Set up and start streaming, then exit instead of opening the query console |
| `--build` | flag | off | Rebuild every image (Flink + the `scripts` image used by bootstrap/retention/producers/duckdb-console) before starting -- use after editing any Dockerfile, `scripts/*.py`, or `requirements.txt`; `docker compose up`/`run` alone reuse an already-built image and silently ignore such changes otherwise |
| `--compaction` | `flink` \| `java` \| `none` | `flink` | Which compaction implementation to use — see the section below |
| `--with-compaction` | flag | off | **Deprecated** alias for `--compaction java` |
| `--compact-when-idle` | mode | off | Operate on an already-running stack (like `--stop`): wait for both replay producers to exit, stop the 3 ingestion jobs with savepoints, then start the compaction daemons. Does not cold-start anything |
| `--then-compact-when-idle` | flag | off | Do a normal run first, then do the same thing once the replay drains. The one-command version of `--build` followed by `--compact-when-idle`. Note this is the only invocation that blocks (for the length of the replay) |
| `--drain-settle-seconds` | seconds | 2× `--checkpoint-interval` | How long to wait after the producers exit before declaring the table idle, so Flink can commit the tail of the replay |
| `--drain-timeout-minutes` | minutes | 240 | Give up waiting for the replay to finish after this long. A full-fixture replay at `--speed 1` is ~2h15m; lower it for `--speed 5` or the rehearsal dataset |

```bash
# faster replay, tighter checkpoint interval, no cold-fill (already seeded)
python3 scripts/run.py --speed 5 --checkpoint-interval 15s --skip-bootstrap
```

#### Choosing a compaction implementation

Two independent implementations, selected with `--compaction`.

**`flink` (default)** — Iceberg 1.11's maintenance framework, running inside the
ingestion job's own post-commit topology. No Spark, no extra runtime; `run.py`
injects the required SQL into the rendered ingest templates. Alongside it, the
`compact-*` daemons run in **sweep-only** mode, because Flink's maintenance
framework has no equivalent of Spark's `remove-dangling-deletes` — it applies
deletes when rewriting data, but never unlinks the delete files that thereby
become dangling. The sweep is metadata-only and needs neither Spark nor Flink.

> **`flink` only compacts while ingestion is committing.** The trigger fires on
> new commits (or a 10-minute interval) from the running job. On an idle table
> with no CDC flowing, there is no job and therefore no compaction. Use
> `--compaction java` for an already-loaded, idle table.

Two details worth knowing, both silent-failure modes that cost real debugging:

- `table.exec.iceberg.use-v2-sink` defaults to **false**, and with the default
  Flink SQL builds the legacy sink, which has no post-commit topology — so
  compaction never happens and nothing says so. `run.py` sets it. (Iceberg's own
  docs spell this key `table.exec.iceberg.use.v2.sink` with dots; that's a typo
  and is itself a no-op.)
- The planner knobs (`target-file-size-bytes`, `delete-file-threshold`,
  `min-input-files`) **cannot** be delivered by a session `SET` —
  `RewriteDataFilesConfig.properties()` reads the table's write options and never
  the session config, so a `SET` is accepted and forwarded nowhere. `run.py`
  sends them as an `OPTIONS` hint on the `INSERT` instead. Flink validates none
  of these keys, so a typo is indistinguishable from success.

**`java`** — the standalone `CompactTable` daemons doing the full rewrite
themselves, on plain `iceberg-core`, with no Flink involvement. Works on an idle
table. This is the implementation with sub-grouping, byte-based bin-packing, the
leave-alone size band, scoped commits and the dangling-delete sweep. Picks
partitions by worst file count (`COMPACTION_STRATEGY=threshold`).

**`dirtiest`** — the same daemons and the same executor, but a different
*scheduling* policy: rank partitions by **delete pressure** (delete rows ÷ data
rows), rewrite the highest-ranked partition that yields work, then re-rank from
scratch. The distinction matters because file count and delete pressure are
different problems — a partition with 40 clean well-sized files is fragmented
but cheap to read, while one with 3 files carrying 500k equality-delete rows is
what actually makes queries slow, and file-count ordering services the wrong one
first.

Ranking happens at **two** levels, which is what makes it work on an
unpartitioned table:

1. **Partitions** by aggregate delete pressure — with ties broken by current-day-last
   then worst-file-count, so it degrades to `threshold`'s ordering when delete
   pressure can't distinguish anything (e.g. append-only `events`).
2. **Files within the chosen partition**, before bin-packing — so the first
   sub-group committed is the one that removes the most delete pressure, and a
   time-boxed or interrupted pass has done the most valuable work rather than an
   arbitrary slice.

File-level ranking is the important half for `users`: it's a single partition
group, so partition ranking there ranks a list of one, but there are ~29 files
to order. It also discriminates in the right direction for free — an equality
delete applies only to data files with a *lower* sequence number, so the oldest
files carry the most accumulated delete pressure and sort first.

The pass rewrites the highest-ranked partition that actually yields work, then
re-ranks from scratch. It deliberately does **not** stop after the top-ranked
partition regardless of outcome: on an append-only table a partition carrying an
unexpected delete file ranks first every pass and is exactly the one the loop
refuses to touch, so that reading would commit nothing, produce no snapshot,
never trigger another pass, and idle forever.

The dirtiness ratio can exceed 100%, and that isn't a bug: an equality delete
row is a *key*, not a row reference, so a key updated ten times contributes ten
delete rows while suppressing one data row. It's used only to sort, never as a
threshold.

**`none`** — neither.

```bash
python3 scripts/run.py --compaction flink      # default
python3 scripts/run.py --compaction java
python3 scripts/run.py --compaction dirtiest
python3 scripts/run.py --compaction none
```

#### Reading the logs

Every mode that runs the daemons emits a machine-parseable line per unit of work
alongside the prose, with a fixed prefix and `key=value` pairs:

```bash
docker compose logs compact-users | grep compact-metrics
```

```
[compact-metrics] event=subgroup table=users partition=<unpartitioned> subgroup=1/6 \
  files_in=3 files_out=1 deletes_retired=0 deletes_retained=2 bytes_in=566231040 \
  bytes_out=536870912 rows=15000000 duration_ms=98000 rows_per_sec=153061
[compact-metrics] event=pass table=users strategy=dirtiest candidates=1 partitions_total=1 \
  committed=6 conflicted=0 failed=0 time_boxed=false rows=77336390 duration_ms=520000 \
  rows_per_sec=148723
[compact-metrics] event=sweep table=users delete_files_live=13 delete_files_swept=8 \
  delete_rows_swept=402118 delete_files_still_referenced=5
```

Values never contain spaces, so a naive whitespace split is always correct. These
keys are treated as an interface — the prose log lines change freely, these don't.

For the Flink route the rewrite metrics come from Flink's own UI/metrics rather
than these lines; only `event=sweep` is emitted by the sweep daemons.

`scripts/dirtiness.sql` gives the same per-partition dirtiness view through
DuckDB, as an operator diagnostic (the `dirtiest` mode computes its own ranking
from the Iceberg API and does not run it).

#### Measuring compaction throughput

`CompactTable` logs rows/sec per sub-group and per pass, plus a conflict
count. Both are only interpretable with no concurrent writer — and the
conflict count is the signal that its `validateFromSnapshot`/
`dataSequenceNumber` commit scoping is correct, so it needs to be read against
an idle table. Otherwise a real concurrency conflict is indistinguishable from
a deterministic validation bug, which is exactly how the original
`ValidationException` got misdiagnosed as a race (see `CompactTable.java`'s
"Commit-conflict risk" doc).

```bash
# one command: cold start, wait for the replay to drain, stop ingestion
# with savepoints, then start compaction against an idle table
python3 scripts/run.py --build --then-compact-when-idle

# or, against a stack that's already up and replaying (second terminal)
python3 scripts/run.py --compact-when-idle

docker compose logs compact-users | grep 'rows/sec'      # throughput
docker compose logs compact-users | grep -c conflicted   # expect 0

python3 scripts/run.py --resume    # put ingestion back when done measuring
```

Non-destructive: ingestion is stopped *with* savepoints, so `--resume` picks it
back up rather than costing you a re-bootstrap. Use `--with-compaction`
instead when you want the opposite experiment — compaction running under live
writes, to see the realistic conflict rate.

`query_console.py` (used by the `duckdb-console` service) also accepts
`--sql "..."` for one-shot, timed queries — useful for logging latency
samples during a replay run:

```bash
docker compose run --rm duckdb-console \
  python query_console.py --sql "select count(*) from users where prf_rgn = 'TR'" --time
```

### Fast rehearsal / dry-run dataset

The full mongodump fixture takes ~45 minutes for a complete bootstrap +
replay + ingest cycle -- too slow for iterating on something like an
ingestion-config bug where every attempt needs a fresh end-to-end run. For
that, generate a small (~5%-size) rehearsal copy once:

```bash
docker compose run --rm make-rehearsal-dataset          # REHEARSAL_FRACTION=0.05 by default
REHEARSAL_FRACTION=0.02 docker compose run --rm make-rehearsal-dataset   # or pick your own size
```

This writes `user.bson.gz`/`installation.bson.gz`/`mongo-stream.jsonl`/
`user_events.json` into `../mongo-dump-rehearsal/<tenant>/`, sampled two
different ways depending on what each file actually is -- see
`java-tools/.../MakeRehearsalDataset.java`'s class doc for exactly why (the
short version: the two BSON snapshots are sampled by row count, but the two
time-series replay files are truncated to the first N% of the real capture
*time window*, since a plain line-count sample wouldn't actually make the
paced replay itself run any faster). Never touches the original
`../mongo-dump`.

To use it for a run, point these three at the rehearsal directory instead
(e.g. via `.env`, or inline on the command):

```bash
MONGO_DUMP_DIR=/data/mongo-dump-rehearsal/hesabimstb \
MONGO_STREAM_PATH=/data/mongo-dump-rehearsal/hesabimstb/mongo-stream.jsonl \
EVENTS_STREAM_PATH=/data/mongo-dump-rehearsal/hesabimstb/user_events.json \
python3 scripts/run.py --speed 5
```

### What run.py does not do yet

Only a single, static `--checkpoint-interval` is supported. The longer-term
idea — checkpoints firing dynamically somewhere between a min and max bound
depending on accumulated volume, with the bounds themselves set per tenant
QoS — is not implemented here; see the note at the end of this project's
architecture discussion for why that needs its own design before it's
automated.

### Manual step-by-step (what run.py automates)

Useful for debugging a single stage in isolation:

```bash
cd poc
cp .env.example .env

docker compose up -d minio mc polaris

# rebuild anything whose Dockerfile/context changed since it was last built --
# `docker compose up`/`run` alone reuse an already-built image otherwise:
# Flink, the java-tools image (bootstrap, retention), and the scripts image
# (producers, duckdb-console)
docker compose build flink-jobmanager flink-taskmanager bootstrap cdc-producer events-producer retention duckdb-console

docker compose up -d flink-jobmanager flink-taskmanager

# One-time per fresh stack: Polaris needs its catalog *entity* created via
# the Management API before any engine can reference warehouse=poc_catalog
# (run.py does this automatically -- see ensure_polaris_catalog in scripts/run.py).
# By hand: fetch a bearer token from /api/catalog/v1/oauth/tokens, then
# POST {"catalog": {"name": "poc_catalog", "type": "INTERNAL", ...}} to
# /api/management/v1/catalogs -- see ARCHITECTURE.md §3.

docker compose exec flink-jobmanager \
  ./bin/sql-client.sh -f /opt/flink-sql/01_create_catalog.sql \
                       -f /opt/flink-sql/02_create_tables.sql \
                       -f /opt/flink-sql/03_create_file_sources.sql

docker compose run --rm bootstrap

docker compose run -d --rm -e SPEED=1 cdc-producer
docker compose run -d --rm -e SPEED=1 events-producer

# run.py renders __CHECKPOINT_INTERVAL__ in 04/05/06 into flink-sql-rendered/
# before this step -- doing it by hand means editing those three files directly
docker compose exec flink-jobmanager \
  ./bin/sql-client.sh -f /opt/flink-sql/04_cdc_ingest_users.sql \
                       -f /opt/flink-sql/05_cdc_ingest_installations.sql \
                       -f /opt/flink-sql/06_ingest_events.sql

docker compose run --rm duckdb-console
```

### Events retention (30-day rolling TTL)

`events` is meant to keep a rolling 30-day window — run once a day in
production, on demand here:

```bash
docker compose run --rm retention
```

This deletes anything with `ts` older than `RETENTION_DAYS` (default 30,
see `.env`) and then expires snapshots older than
`SNAPSHOT_EXPIRE_AFTER_HOURS` so the dropped day's Parquet files actually get
reclaimed, not just unlinked from the current snapshot. Because the cutoff
lands on a day boundary and `events` is partitioned by `(day, ecode)`, the
delete itself is metadata-only — see `ARCHITECTURE.md` §2b. This PoC's
replay window is only 2h15m, so there's nothing 30 days old to actually
delete on a first run — this is here to validate the *mechanism*, not to be
exercised meaningfully within a single demo run.

## What to look for

- **Freshness lag**: compare `max(udt)` in Iceberg against the latest
  `capturedAt` the producer has emitted — this is your effective end-to-end
  latency from Mongo change to queryable Iceberg row.
- **Query latency under write pressure**: run the same query repeatedly
  through the 2h15m replay window (`--speed 5` compresses it to ~27 minutes)
  and watch whether latency drifts as file/snapshot count grows — this is
  the signal for whether compaction cadence needs tightening.
- **Correctness**: row counts and spot-checked documents should match the
  source Mongo dump at any point (`bootstrap` output is logged with counts;
  compare against the running Iceberg table).

## Known limitations of this scaffold

- Single-node Flink/Polaris — this validates query behavior and
  correctness, not production HA or realistic multi-tenant catalog load
  (see "table-per-tenant at 100s of tenants" discussion in `ARCHITECTURE.md`
  §2, which this single-tenant PoC doesn't exercise).
- No message broker in the ingestion path — a deliberate PoC simplification
  (`ARCHITECTURE.md` §2), not what production will look like. Production CDC
  will route through Kafka; results here about commit cadence under backlog
  should be read as "what Flink/Iceberg does," not "what the full production
  pipeline does end to end."
- Polaris persists its catalog/table registrations to Postgres
  (`POLARIS_PERSISTENCE_TYPE=relational-jdbc`, see the `postgres`/
  `polaris-bootstrap` services in `docker-compose.yml` and `ARCHITECTURE.md`
  §3) — restarting the `polaris` container, or even a full `docker compose
  down` (without `-v`), no longer discards its record of tables the way the
  PoC's original in-memory persistence did. Only `docker compose down -v`
  resets it now, by removing the `postgres-data` volume along with
  `minio-data`/`flink-state`. `run.py --stop`/`--resume` (pausing and
  resuming Flink ingestion + producers without a full re-bootstrap) relies
  on this.
- No storage-credential vending: Polaris only authenticates the catalog API
  in this setup, so every S3-touching container carries static
  `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` (the MinIO root credentials)
  rather than getting scoped, per-table credentials from Polaris — fine for
  a single-tenant PoC, not the isolation model production would want across
  tenants.
- `events` is physically partitioned by `(day(ts), ecode)` (see
  `ARCHITECTURE.md` §2a for why this beats stats-only pruning given the
  confirmed query pattern). This scaffold does not yet run a scheduled
  compaction sweep, so low-traffic ecode partitions will accumulate small
  files the longer a replay runs — fine for a 2h15m PoC run, but the
  compaction job in `ARCHITECTURE.md` §8 is required before this goes
  beyond a single demo run.
- **Requires `duckdb >= 1.5.5`.** duckdb 1.5.0 through at least 1.5.1
  crashed the process (`SIGSEGV` or `SIGBUS`, ~90% of runs) reading
  `installations` -- confirmed via lldb to be inside the `iceberg`
  extension's `manifest_file::GetBounds`, and reproduced identically on two
  different builds (duckdb 1.5.0 in `duckdb-console`'s container, 1.5.1
  local macOS arm64), both on the stable `core` extension channel (ruled out
  as a nightly/stable version mismatch). `users` -- same Iceberg upsert
  config (`write.upsert.enabled=true`, format-version 2, see
  `02_create_tables.sql`) but *unpartitioned*, unlike `installations`
  (`PARTITIONED BY (plt)`) -- read reliably at full scale (76M+ rows)
  throughout, which is what pointed at the partitioned-manifest-bounds code
  path specifically. **Confirmed fixed on duckdb 1.5.5** (10/10 clean runs,
  both `SET threads=1` and default threading; default threading also runs at
  normal speed, ~5-6s for the test query, vs. much slower single-threaded).
  Not yet bisected to the exact point release between 1.5.1 and 1.5.5 that
  fixed it. If you're on an older pinned `duckdb`, upgrade before assuming
  this PoC is broken. `events` is unaffected (no upsert, no partitioning by
  the affected dimension). An earlier, disproven theory pinned this to
  [duckdb/duckdb-iceberg#940](https://github.com/duckdb/duckdb-iceberg/issues/940)
  and a projection-based query workaround -- that workaround never actually
  helped; the real fix is the version upgrade above, not a query change.
