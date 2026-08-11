# ClickHouse → Lakehouse Migration: Architecture

Status: **Final — v1**
Scope: single isolated tenant (`hesabimstb`), Users / Installations / Events
Owner: Ferit Elhuseyni
Date: 2026-07-26

This document defines the target architecture behind the `files/dev-iceberg`
PoC. It follows the same decision-log convention as
`files/docs/bounded-context-decisions.md`: state the decision and the
reasoning behind it.

---

## 1. Why we're moving off ClickHouse

### 1.1 What ClickHouse actually does today

ClickHouse's role is broader than "event store." At least ten distinct use
cases run on it today:

| # | Use case | Where | Load profile |
|---|---|---|---|
| 1 | Raw SDK/REST/silent/deferred-deeplink event ingestion | `clickhouse-event`, `clickhouse-sink` | Highest sustained **write** volume — one dynamic-schema `MergeTree` table per app, always-on Kafka consumers |
| 2 | Crash logs | `InternalSinkCrashChDaoImpl` (`crashlog2`) | Moderate, steady |
| 3 | Message send / interaction logs | `InternalSinkMsgSendChDaoImpl`, `...MsgInteraction...` | Steady, 48-week TTL |
| 4 | **User/Installation indexing** (Mongo → CH batch ETL) | `ClickHouseIndexingJob`, `ReplacingMergeTree` | Biggest **batch/incident** load — see 1.2 |
| 5 | Segment/tag membership snapshotting | `ClickHouseSegmentConsumer`, `ClickHouseTagConsumer` | Bursty, full-table rewrites per segment |
| 6 | Rollup materialized views (Event Insight) | `RollupDdl`, `AggregatingMergeTree` chained off event tables | Continuous **write amplification** + dashboard read accelerator |
| 7 | Ad-hoc/reporting queries (funnel, attribution, audience insight) | `core-sm/clickhouse/dao/*` | Read load, cache-sensitive |
| 8 | Recommendation engine reads | `recomm-model/*` | Read load |
| 9 | BI/product/SDK telemetry tables | `database-migration/clickhouse/02,05,06-*.sql` | Negligible |
| 10 | Dashboard aggregate reads | `dashboard-analytic/*` | Read load |

Events are the largest steady-state write volume, but the two use cases most
responsible for operational incidents are #4 (user/installation reindexing)
and #6 (rollup write amplification) — not raw event ingestion itself.

### 1.2 Incident timeline

- 2018: ClickHouse introduced, replacing Druid.
- 2019-03: first indexer timeout fixes, weeks after the user indexer shipped.
- 2024-10-12: `TOO_MANY_PARTS` insert failures forced SDK event retention
  down to 7 days.
- 2026-02: a Mongo-side sort regression plus undersized batches projected
  30+ hours per large app, months fleet-wide, to fully reindex
  users/installations.
- 2026 (Jun–Jul): commit volume touching "clickhouse" jumped from single
  digits/month to 90+ in July alone, driven by new analytics features
  (custom Event Insight, funnels, real-time segment rollups) met by a wave
  of defensive fixes (OOM guards, `MEMORY_LIMIT_EXCEEDED` spill-to-disk,
  overload throttles, result caching).

Growth in analytics feature surface is outpacing the operational headroom of
a single shared ClickHouse cluster, and the two most load-bearing pieces
(reindexing, rollups) are also the ones most coupled to ClickHouse-specific
mechanics (`MergeTree` merges, partition/part limits).

---

## 2. Target architecture: Flink + Iceberg, tenant-isolated

### Decision: one Flink pipeline (Dynamic Iceberg Sink), three Iceberg tables per tenant (Events, Users, Installations)

**Flink for ingestion.** Kafka is already central to this org's architecture.
Flink's checkpoint-based exactly-once commit into Iceberg replaces the ad hoc
retry/backoff logic currently hand-rolled in `BaseClickHouseEventConsumer`.
Ingestion uses the **Dynamic Iceberg Sink** (production-ready since Iceberg
1.10.0) rather than one job per tenant — it routes records to per-tenant
tables based on a field in the record (appKey), auto-creates tables for new
tenants, and adapts to schema evolution without a job restart, avoiding the
operational cost of running hundreds of static Flink jobs.

**Users/Installations are upsert tables, not append-only.** They are
mutable profiles. Iceberg v2 format-version tables with
`write.upsert.enabled` and equality deletes on a primary key give the same
semantics `ClickHouseIndexingJob`'s full+delta sync fakes via
`ReplacingMergeTree` — continuously, from the CDC stream, with no periodic
"rebuild the whole partition" step.

**Table-per-tenant.** Iceberg commits are optimistic-concurrency CAS
operations on a table's metadata pointer, sustainable at roughly 1–2
commits/sec per table before retries pile up. A single shared multi-tenant
table would hit that ceiling immediately under concurrent tenant writers;
splitting by tenant removes the contention entirely, since each table has
effectively one writer. Targeting queries are scoped to one tenant's tables
and do a direct `GetTable` lookup by identifier — O(1) regardless of total
table count, as long as the catalog does direct lookups (§3), since this PoC
does not run cross-tenant queries. What does scale with table count is
per-table small-file compaction and snapshot-expiry maintenance; at 100s of
tenants this must be automated (a scheduled sweep, not manual runs) — the
same operational category as today's per-appKey ClickHouse tables, relocated
rather than eliminated.

**Compaction targets:** checkpoint every 1–5 min, target 128–256 MB files
per commit, run compaction every 30–60 min to consolidate down to the target
size. Skipping this reproduces ClickHouse's "too many parts" problem in
Parquet form.

**PoC ingestion transport: `filesystem` source, not Kafka.** This PoC
replays a static, captured dataset rather than connecting to a live CDC
source — there is no message broker doing real work in that path, only a
pass-through for paced bytes. Ingestion instead uses Flink's built-in
`filesystem` table connector in streaming/monitor mode: the replay
producers write paced, batched, newline-delimited JSON files into a shared
directory, and Flink watches it for new files exactly as it would watch a
topic. This is a PoC-specific simplification, not the target production
design — production CDC will route through Kafka, consistent with this
org's existing architecture — but for validating Flink/Iceberg/DuckDB
mechanics specifically, a broker in the middle was adding a real subsystem
(and a real failure surface — a connector-jar version mismatch cost real
build time) without adding fidelity to anything this PoC is measuring.
Results on commit cadence and checkpoint behavior transfer to production;
results implying anything about Kafka consumer-lag-driven signals do not,
since there is no consumer lag here to measure — noted as a gap for the
dynamic-checkpointing design once that work starts.

### 2a. Events partitioning: `(day(ts), ecode)`

**Decision:** `events` is physically partitioned on both `day(ts)` and
`ecode` — true Iceberg hidden partitioning (no materialized `evt_day`
column), a plain identity partition on `ecode`.

**How it's actually created (revised):** the original plan was a Flink DDL
computed column (`evt_day AS days(ts)`) inside `PARTITIONED BY`. That fails:
Flink SQL has no `days()` function and, per Iceberg's own docs, "Flink
doesn't support partitioning by a function on columns" at all — there's no
DDL syntax for hidden partition transforms in Flink, and no computed-column
support for Iceberg tables either. `users`/`installations` never hit this
(no partitioning / plain identity partition on a real column), so `events`
is the only table Flink can't create. It's created instead via
`java-tools`' `EnsureEventsTable`, straight through Iceberg's core Java API
(`PartitionSpec.builderFor(schema).day("ts", "evt_day").identity("ecode")`),
run once as the `ensure-events-table` one-off service before Flink's
ingestion job starts. Flink's `INSERT INTO events` (06_ingest_events.sql)
then works against it normally — writing into a table doesn't require the
same engine to have created it.

**Why both dimensions:** the real query workload almost always filters on a
single `ecode` plus a time range — the dominant, near-universal query shape,
not just "a common predicate." That justifies exact partition pruning over
approximate stats-based pruning. `ecode` cardinality is low (~20 values), so
this is a cheap identity partition: every engine (Flink, DuckDB, Trino,
StarRocks) recognizes a filter on the raw `ecode` column as prunable
automatically, with no query rewriting required. ~20 ecodes × 365 days ≈
7,300 partitions/year for one tenant's table — well within what Iceberg's
manifest-list-based pruning handles cheaply. This is a different, much
cheaper axis than the "1000s of tables across tenants" commit-contention
concern in §2: that's about catalog commit contention *across tables*; this
is partition count *within one table*, which manifest-list pruning is built
to handle well (unlike Hive-style partition-per-directory listing).

**Write-side cost and mitigation:** the real `ecode` distribution is skewed
(from a dominant code carrying the majority of volume down to codes with a
handful of events over a multi-hour window), so a given Flink checkpoint may
touch anywhere from a handful up to all ~20 ecode partitions — more files
per checkpoint than day-only partitioning, but bounded by actual ecode
cardinality, not unbounded. A code with zero events in a given checkpoint
window simply produces no file that checkpoint. The scheduled compaction
pass (§2) must sweep *all* partitions with pending small files, including
low-traffic ecode partitions, not only the busiest ones — a recency-biased
compaction policy would leave the long-tail ecodes uncompacted indefinitely.
Flink's Iceberg sink supports hash distribution by partition columns
natively (`write.distribution-mode=hash`), which is the well-supported path
for writing directly into `(day, ecode)` partitions.

**Evolution path:** if the ecode taxonomy grows from ~20 into the hundreds,
the identity partition on `ecode` can be swapped for `bucket(N, ecode)` via
Iceberg partition evolution — applies to new data only, no rewrite of
existing partitions required. Not needed at current cardinality.

### 2b. Events retention: 30-day rolling TTL

**Decision:** a daily scheduled job — not a Flink job — enforces a 30-day
rolling retention window on `events`, implemented in
`poc/java-tools/.../ApplyRetention.java` (originally a PyIceberg script,
`poc/scripts/apply_retention.py` — see §3 for why that moved to Java; the
old script has since been deleted along with the other superseded PyIceberg/
Kafka scripts, now that this mount allows file removal):

1. `table.newDelete().deleteFromRowFilter(Expressions.lessThan("ts", cutoff))`,
   where `cutoff` is midnight UTC, `RETENTION_DAYS` (30) ago. Because the
   cutoff lands on a day boundary and `events` is partitioned by `(day,
   ecode)`, this predicate matches whole partitions, so Iceberg performs it
   as a **metadata-only delete** — file references are unlinked, not
   rewritten. Retention here is materially cheaper than on ClickHouse today,
   where SDK event retention was cut to 7 days specifically because of
   `TOO_MANY_PARTS` merge pressure (§1.2).
2. `table.expireSnapshots().expireOlderThan(...)`, using
   `SNAPSHOT_EXPIRE_AFTER_HOURS` (default 24h) as a deliberately separate
   knob from `RETENTION_DAYS`. Deleting rows only unlinks them from the
   table's *current* snapshot — the underlying Parquet files stay on disk,
   referenced by older snapshots kept for time-travel/rollback, until those
   snapshots are also expired.

Retention runs as a standalone daily job (the `retention` service in
docker-compose.yml, same Java tool family as the cold-start bootstrap)
rather than through Flink, since Flink's streaming SQL jobs are the right
tool for continuous ingestion, not one-off maintenance DML.

Independently, `write.metadata.delete-after-commit.enabled=true` and
`write.metadata.previous-versions-max=100` bound `metadata.json` growth
driven by Flink's per-checkpoint commits — a separate axis from the 30-day
data retention above.

Orphan file removal (data files written but never referenced by any
snapshot, e.g. from an aborted checkpoint) is a distinct Iceberg maintenance
action, tracked as a follow-up in §8.

---

## 3. Catalog: Apache Polaris

### Decision: Apache Polaris as the Iceberg REST catalog

| Option | Verdict | Reason |
|---|---|---|
| Hive Metastore | Rejected | Single relational-DB backing store, known row-lock contention as concurrent commit volume grows across many tables — exactly our access pattern (100s of tenants, independent commit streams) |
| AWS Glue | Viable if AWS-committed | Managed, scales well, but ties catalog choice to a single cloud vendor; subject to Glue API rate limits under high aggregate commit/lookup volume |
| Project Nessie | Viable alternative | Git-like versioned catalog, stateless, horizontally scalable behind a load balancer |
| **Apache Polaris** | **Chosen** | Stateless REST catalog implementing the Iceberg REST spec directly (no translation layer), scales horizontally behind a load balancer, open-source/self-hostable, with a real production-hardening push in its 1.4 (April 2026) release — storage-scoped credentials, STS session tags, pluggable persistence (Postgres/CockroachDB) |
| S3 Tables (AWS-managed) | Noted, not chosen | Claims ~10x the TPS of Iceberg-on-general-purpose-S3; couples us to a proprietary managed table service |

Polaris is the catalog every engine in the stack talks to identically: Flink
(`catalog-type=rest`), DuckDB (`ATTACH ... (TYPE iceberg, ENDPOINT ...)`),
and PyIceberg (`load_catalog(type="rest", ...)`) all speak the same REST
protocol — one source of truth for table existence and current snapshot,
independent of which engine wrote or reads a table.

**Persistence backend:** Polaris now runs with `POLARIS_PERSISTENCE_TYPE=
relational-jdbc`, backed by a `postgres` service (see docker-compose.yml) --
this replaced the PoC's original default in-memory/local persistence, which
discarded Polaris's record of every namespace/table on any container
restart (even a plain `docker compose stop`/`start`), even though the
underlying Parquet data in MinIO survived untouched. That mismatch --
data present in storage, absent from the catalog -- was the practical cost
of skipping a real persistence backend; it's gone now that the catalog
state itself is durable. Root principal credentials are seeded once via a
separate `polaris-bootstrap` one-off service (the official
`apache/polaris-admin-tool` image, which already bundles the Postgres JDBC
driver -- no custom image build needed), run idempotently by `run.py` before
`polaris` starts, rather than the old `POLARIS_BOOTSTRAP_CREDENTIALS`
self-bootstrap-on-every-startup mechanism that only worked because in-memory
persistence had nothing else to preserve. The one command that still resets
everything, Polaris included, is `docker compose down -v` (it removes the
`postgres-data`/`minio-data`/`flink-state` volumes) -- a plain `down` (or
`stop`/`start`) now preserves the catalog just like it does MinIO's data.

**`down -v` is not a full reset, and this has caused real confusion twice.**
`./staging` is a host bind mount, not a named volume, so it survives `down -v`
entirely. Flink's file sources read whole directories
(`file:///staging/cdc/user`, see flink-sql/03_create_file_sources.sql), which
means the next "fresh" run replays every batch file every previous session ever
wrote. `--skip-cdc-producer`/`--skip-events-producer` do not protect you: they
stop new files being *written*, not Flink *reading* what is already there — so a
bootstrap-only run with both skips still ingested a multi-session CDC backlog
and produced ~470k equality-delete rows with no producer running at all.
`--force-clear-staging` is the only in-script clear, and by design it skips the
directories of producers you also passed a `--skip-*` flag for. Clean slate
means wiping `staging/cdc/*`, `staging/events/*` and `staging/.offsets/*` by
hand. Worth noting the blast radius differs per table: duplicate CDC replay is
merely wasteful for `users`/`installations` (upserts converge on the same row),
but `events` is append-only with no dedup key, so a duplicated replay genuinely
duplicates event rows.

**Two-step bootstrap, both required before any client can use the catalog:**
(1) `polaris-bootstrap` (or, before this change, `POLARIS_BOOTSTRAP_CREDENTIALS`)
gives Polaris a root *principal* to authenticate against; (2) the catalog
*entity* itself (`poc_catalog`) still has to be created via Polaris's
Management API (`POST /api/management/v1/catalogs`) before any engine can
reference it as `warehouse=poc_catalog` — unlike the Iceberg REST spec's
table/namespace operations, "catalog" is a Polaris-specific concept the
generic REST client protocol has no way to create on the fly. `run.py` does
this automatically and idempotently (`ensure_polaris_catalog`) before
registering any tables.

**Storage credentials:** Polaris authenticates the *catalog* API only —
it doesn't vend temporary storage credentials to clients in this setup, so
every S3-touching container (Flink, `bootstrap`, `retention`,
`duckdb-console`) carries its own static `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY`, sourced from the same MinIO root credentials, so
each engine's S3FileIO can sign requests to MinIO directly.

**Bootstrap and retention tooling: Java, not PyIceberg.** The one-time
cold-start loader (`bootstrap`) and the daily events TTL sweep (`retention`)
were originally PyIceberg scripts. PyIceberg repeatedly lagged the Iceberg
spec/REST-catalog surface behind the Java reference implementation during
this PoC's build-out — `namespace_exists()` wasn't added to `RestCatalog`
until pyiceberg 0.9.0, and `table.maintenance.expire_snapshots()` wasn't
added until 0.10.0, both hit as real runtime errors before being diagnosed.
Both tools now live in `poc/java-tools/` (Maven, `org.apache.iceberg:iceberg-core`),
using the Java reference implementation directly rather than a second,
independently-versioned client library. Pinned to `1.10.2` — one minor
version *behind* `flink/Dockerfile`'s `1.11.0`, deliberately: `1.11.0`
shipped a from-scratch "File Format API" that replaces the
`GenericParquetWriter`/`createWriterFunc` write path this code depends on,
and that replacement is brand new (the project's own compatibility test kit
is still in progress as of this writing) with essentially no examples or
documentation yet — not something worth writing against blind. This has no
effect on interoperability: Iceberg's table format, not the client library
version, is the actual compatibility contract, so a `1.10.2` writer and a
`1.11.0` writer/reader work against the same tables without issue. As a
side benefit, talking to `org.apache.iceberg.rest.RESTCatalog` directly (via
`CatalogUtil.buildIcebergCatalog`) rather than through `FlinkCatalogFactory`
sidesteps the Hadoop-classpath gap (§2) entirely for catalog creation — that
workaround is still needed for Flink's own catalog registration, just not
for these two Java tools.

---

## 4. Serving layer: out of scope

Two separate concerns, deliberately not covered by this PoC:

- **Interactive/cross-tenant dashboards** (today's Event Insight, funnels,
  audience insight, DAU/WAU rollups). Candidates are StarRocks (upsert +
  lake-query in one engine, closest capability match to ClickHouse today)
  or Trino (pure federated query, needs a separate hot layer for
  interactive latency). This is a real decision, but a separate one from
  what this PoC validates.
- **Targeting-time, single-tenant filtering** — this PoC's actual subject.
  A targeting query is scoped to one tenant's already-isolated partition, so
  it doesn't need a shared concurrent query cluster. An ephemeral (or
  pooled) **DuckDB** process per targeting request, reading directly off
  Polaris + Iceberg, is the right-sized tool: bounded data, no cross-tenant
  contention, and a 3–5s budget is generous for a single-node scan-and-filter
  over one tenant's partition.

The dashboard-serving decision (StarRocks vs. Trino vs. ClickHouse-on-Iceberg)
is a separate, later workstream that can reuse the same Polaris-managed
tables without re-litigating ingestion.

---

## 5. PoC goals and scope

**Goal:** demonstrate, on one real isolated tenant, that Flink → Iceberg
(via Polaris) → DuckDB gives correct, fast (target: single-digit seconds)
targeting-style query results while a live CDC stream is being replayed
concurrently.

**In scope:**
- Cold-start load of the tenant's existing Users + Installations snapshot
  into Iceberg, from the real Mongo BSON dumps in this folder.
- Streaming replay of the captured CDC and event window (§6) through
  Kafka → Flink → Iceberg: upserts for Users/Installations, append for
  Events, at configurable replay speed.
- All three tables — Users, Installations, Events — backed by real data for
  the same tenant and time window.
- Arbitrary ad hoc DuckDB SQL against the tenant's Iceberg tables during
  replay, including joins across all three tables (e.g. "users in region X
  with an installation that fired event Y").

**Out of scope:**
- Dashboard/rollup serving (§4).
- Cross-tenant queries of any kind.
- Compaction tooling for `events` (§2a) — this PoC measures query latency
  without it; compaction is a follow-up once a baseline exists (§8).

---

## 6. Reference data

Ground truth verified against `mongo-dump/hesabimstb/`:

- `user.bson.gz` (~3.9 GB compressed) / `installation.bson.gz` (~9.5 GB
  compressed) — ~76.2M user / ~77.2M installation rows, matching
  `benchmark/SPEC.md`.
- `mongo-stream.jsonl` (564 MB, 907,089 CDC events) and `user_events.json`
  (396,247 events) both span the same ~2h15m window for the same tenant
  (`2026-07-21T07:47:09Z` → `10:02:45Z`), making three-way joins across
  events, installations, and users meaningful rather than only structurally
  possible. CDC breakdown: 740,213 updates / 157,894 inserts; 568,875 `user`
  / 329,232 `installation`. No deletes observed in this capture window.
- CDC event shape: `capturedAt`, `resumeToken`, `op`, `coll`, `id`,
  `changes.{updatedFields,removedFields}`, `fullDocument`.
- **user** fields: `_id`, `cdt`, `udt`, `slot`, `exid`, `ld`,
  `prf.{rgn,po,pe,...}`, plus sparse `email`, `msisdn`, `wpNumber`.
- **installation** fields: `_id`, `uid`, `udt`, `cdt`, `tkn` (push token),
  `plt` (platform), `isi`/`isr` (install/register flags), `la`, `dm`, `mnf`,
  `op` (carrier name, e.g. "Turk Telekom" — distinct from the CDC envelope's
  own `op` field), `ov`, `av`, `sv`, `psv`, `opts`.
- **events** fields: `appkey`, `ecode`, `userid`, `iid`, `exid`, `did`,
  `sid`, `platform`, `ts`, plus generic `ea`-`ez`/`fc`-`fp` attribute slots —
  the same dynamic per-app event schema the current ClickHouse SDK event
  consumers write. `userid`/`iid` map directly onto `users.user_id` /
  `installations.iid`. No explicit event id — `events` is append-only with
  no natural primary key.
- `platform` cardinality: at least 9 distinct values (1, 2, 5, 6, 7, 10, 12,
  13, 14) across installations and events, with 1 and 2 dominant. The
  `installations.plt` partition does not require a fixed enum, so no schema
  change was needed — capacity planning should assume this cardinality, not
  a smaller one. Full semantic mapping of values beyond 1/2 is tracked in §8.
- `ecode` distribution is heavily skewed (~20 distinct values; one code
  carries the large majority of volume, several codes carry single-digit
  counts over the whole window) — this shaped the partitioning decision in
  §2a.
- Referential integrity: user and installation collections were dumped a
  day apart, so installations may reference not-yet-existing users or vice
  versa. Cleaning rules from `benchmark/SPEC.md` §4.2 are reused as-is in
  `poc/java-tools/.../BootstrapIceberg.java` (drop orphaned installations,
  quarantine type anomalies) — the reverse rule, dropping zero-installation
  users, was never actually implemented in either the original PyIceberg
  script or this Java rewrite; SPEC.md §4.2 only specifies the
  installations-lacking-a-user direction.
- `la` (installation last-active) is observed as an integer in the live
  data; `benchmark/SPEC.md`'s manifest flags it as "string, pending
  confirmation" — tracked in §8.

---

## 7. Relationship to the existing `benchmark/` work

`benchmark/SPEC.md` defines a separate benchmark (B0–B12: MongoDB baseline
vs. local/S3 DuckDB over static parquet splits) plus a `schema_optimizer.py`
design for usage-informed columnar layout. That work is complementary:

- Its schema decisions (promoted `prf.*` keys, platform-partitioned
  installations, catch-all JSON column for long-tail fields) are reused
  directly as the Iceberg table schema here.
- Its §6 change-stream simulation proposes propagating updates via
  incremental rewrites of static Parquet files. This PoC supersedes that
  mechanism: Iceberg's upsert (merge-on-read, equality deletes) plus
  scheduled compaction solves the same small-file/merge-cost problem
  properly. `SPEC.md` §6 should be updated to point here once this PoC's
  numbers are in, rather than implementing `05_simulate.py`'s file-patching
  approach as originally specced.
- B0–B12 remain valid as the "how many parquet files is optimal for a
  static snapshot" question. This PoC answers an additive question: query
  latency when the data is a live, continuously-updated Iceberg table
  rather than a static snapshot.

---

## 8. Open items

- [ ] Confirm `la` field type (int vs. string) with the installation schema
      owner.
- [ ] Confirm the full `platform` value enum with the schema owner.
- [x] Move Polaris to a Postgres-backed persistence store (§3) -- done via
      the `postgres`/`polaris-bootstrap` services in docker-compose.yml.
- [x] Checkpoint-aware, threshold-triggered compaction for all three tables
      -- implemented as `java-tools/.../CompactTable.java`, wired as opt-in
      long-running `compact-users`/`compact-installations`/`compact-events`
      services (`--profile compaction` in docker-compose.yml). Watches each
      table's own snapshot history as a proxy for "a Flink checkpoint just
      landed" (no dependency on Flink's REST API), rewrites the
      most-fragmented partitions first within a time-box computed from
      `CHECKPOINT_INTERVAL_SECONDS`, and defers whatever it can't finish to
      the next triggered pass. `users`/`installations` (merge-on-read) go
      through a delete-reconciling read path; `events` (append-only) reads
      its Parquet files directly -- no deletes to reconcile -- and,
      because a closed (non-current-day) `(day, ecode)` partition can never
      be written to again, is compacted far more eagerly there (any 2+
      files, no `minInputFiles` gate), which is exactly what addresses
      §2a's "recency-biased policy would leave the long-tail ecodes
      uncompacted indefinitely" warning below. See `CompactTable.java`'s
      class doc for the full design, including why it's hand-rolled on
      iceberg-core/-data rather than the Spark/Flink actions framework.

      **A 32-bit partition column makes an upsert table unreadable by DuckDB.**
      This is the sharpest constraint the PoC has surfaced, and it is not
      obvious from any single component's docs. The chain is forced end to end:
      `write.upsert.enabled` means Flink writes equality deletes keyed on the
      primary key; Flink *requires* every partition column to be included in the
      equality fields; so partitioning on a column puts that column into every
      equality-delete file. DuckDB then reconstructs an identity-partition
      column's value as a **64-bit** constant from metadata while reading the
      delete file's copy at the column's **declared** width — and if that width
      is 32-bit they mismatch:

          INTERNAL Error: Expected vector of type INT32, but found vector of
                          type INT64        (in ApplyEqualityDeletes)

      which invalidates the entire DuckDB connection, not just the query.

      Proved rather than inferred, by `scripts/probe_bucket_partition.sh`: two
      otherwise-identical 6-row upsert tables, differing only in whether the
      partition column is declared `INT` or `BIGINT`. INT crashes; BIGINT
      returns `count_star() = 6`. Both carry real equality deletes (9 delete
      files each), so the comparison is like-for-like.

      Consequences, both now fixed: `users.slot_bucket` is `BIGINT`, and
      `installations.plt` was widened from `TINYINT` (Iceberg int32) to
      `BIGINT`. That second one explains a symptom this project lived with for
      its entire life — every DuckDB scan of `installations` failed, including
      the users-join query that was originally blamed on the join. It was never
      the join; it was `plt`.

      Also settled while testing: Flink SQL genuinely **cannot** express
      partition transforms or computed columns. `shard_id AS CAST(buckets(6,
      slot) AS BIGINT)` fails at parse time (`Encountered "buckets"`), so
      hidden `bucket()`/`truncate()` partitioning needs the Iceberg Java API
      (as `EnsureEventsTable` already does) or Spark SQL. The materialised-
      column approach used for `slot_bucket` is the only option within Flink DDL.

      **Corrected diagnosis: the `ValidationException` was not a race.** The
      `ValidationException: Cannot commit, found new delete for replaced data
      file` observed on live runs was originally read as a concurrency
      conflict — a Flink checkpoint landing an equality delete for a data file
      mid-rewrite — and handled as "unlucky, self-heals next pass." That was
      wrong. The actual cause was a missing `validateFromSnapshot(...)` on the
      `RewriteFiles` operation: per Iceberg's own javadoc, without it "all
      ancestor snapshots through the table's initial snapshot are validated,"
      and the starting sequence number falls back to `0`, which disables
      sequence-number filtering entirely. Every equality delete ever written
      for the partition then counts as "new," so the commit failed
      **deterministically** — first attempt, quiet table, no concurrent writer
      needed — for any partition carrying equality deletes. That is every
      merge-on-read partition, always. The fix mirrors Iceberg's own
      `RewriteDataFilesCommitManager`: `validateFromSnapshot(plannedSnapshotId)`
      plus `dataSequenceNumber(plannedSequenceNumber)`, with the scan pinned to
      the same snapshot via `useSnapshot(...)`. The genuine race is still
      possible and is now the only thing that exception means.

      Worth recording *why* this went unnoticed: the story matched the error
      message, so it was never checked against the validation code that emits
      it — and wrapping it in a catch block labelled "self-healing" let a
      permanent failure look like a rare one.

      **Unit of work is a sub-group, not a partition.** The original
      per-partition design also had a scaling gap the live stack reproduced
      against the real ~77M-row `users` table: unpartitioned means one rewrite
      unit covering the whole table, which (a) blew past any
      checkpoint-derived time-box, (b) exposed the entire table to a single
      commit conflict, and (c) was therefore skipped outright by the old
      `COMPACTION_MAX_ROWS_PER_GROUP` cap — meaning the table most in
      need of compaction was the one never compacted. Each partition is now
      sliced into sub-groups of roughly `COMPACTION_SUBGROUP_TARGET_BYTES`
      (default = one target file size) of input, and each sub-group is
      rewritten and committed independently. Nothing is skipped for being
      large; a big partition just takes more sub-groups across more passes.

      **Sizing is by bytes, and files have a leave-alone band.** The first
      version sized sub-groups by *rows*, and that was broken in a way only a
      live run exposed: the 1M-row default sat below the row count of a single
      real input file (~5M rows), so every sub-group held exactly one file,
      every rewrite was 1-in-1-out, and compaction consolidated nothing at all
      while paying full rewrite I/O. Worse, output stayed ~180MB against a
      512MB target and the only "done" test was `>= target`, so no rewritten
      file was ever considered finished and each pass rewrote its own previous
      output forever. Two fixes: pack by bytes (the objective is a well-sized
      output *file*, which only bytes express), and judge files against a band
      — a file with no deletes whose size is within 0.75×–1.8× of target is
      done and is skipped, matching Iceberg's own bin-pack defaults. Having a
      definition of "done" is what gives the daemon a termination condition.
      Note `COMPACTION_SUBGROUP_TARGET_BYTES` is clamped up to 0.75× target if
      set lower, because output born below the band is instantly a candidate
      again — the same non-converging loop by another route.

      Two properties follow, and both matter more than raw speed. Commit
      duration is bounded by a sub-group rather than a partition, so the
      time-box is meaningful even for an unpartitioned table. And a conflict
      now costs one sub-group instead of one partition — sub-groups already
      committed in that pass stay committed, later ones still run, and only
      the conflicting file set waits for a re-plan.

      **Delete files are retired by reference count, not per sub-group.** The
      non-obvious hazard in sub-grouping: an equality delete file applies to
      every data file in its partition with a lower data sequence number, so
      the same delete file appears in several sub-groups. Retiring it when the
      first of those commits removes it while the other sub-groups' data files
      are still live and still need it — which either fails the next commit
      with `Missing required files to delete` or, silently, resurrects the rows
      it was suppressing. The per-partition design was safe here only by
      accident (replacing a whole partition made all its delete files dangling
      by construction). `CompactTable` now counts, per partition, how many data
      files each delete file applies to, and retires it only in a commit that
      rewrites all of them. Broad delete files are simply not retirable early;
      their referent count strictly decreases each pass, so they converge.
      Iceberg's own bin-pack action sidesteps this differently — it passes only
      data files to `rewriteFiles` and cleans dangling deletes in a separate
      `RemoveDanglingDeleteFiles` action.

      **…which is why there is also a post-pass dangling-delete sweep.** The
      reference-counting rule above is correct but, on an unpartitioned table,
      almost never fires: an equality delete at sequence N applies to every data
      file with a lower sequence number (~20 files on `users`), while a
      sub-group holds three or four, so the counts never match. A live run
      confirmed it — every log line read `0 delete file(s) retired, N still
      referenced elsewhere`. And it never became retirable later either: once
      compaction had rewritten all its referents across several sub-groups, the
      delete file applied to nothing, so it stopped appearing in any scan task
      and the reference-counting code could no longer see it. It became
      permanently dangling — listed in metadata, counted by
      `iceberg_metadata()`, applying to nothing. Retirement was structurally
      unreachable for the common case, which is the real reason delete counts
      only ever grew.

      `removeDanglingDeleteFiles()` closes it from the other side: instead of
      "did this commit consume the last referent", it asks "does this delete
      file have any referent at all" — enumerate the snapshot's live delete
      manifests, subtract every delete file still referenced by an unfiltered
      `planFiles()` pinned to that same snapshot, and unlink the remainder in
      one metadata-only `RewriteFiles` commit. Safe against concurrent writers
      because "applies to nothing" is a one-way door: equality deletes apply
      only to strictly lower sequence numbers and every new data file gets a
      higher one, so a dangling delete can never become live again. It unlinks
      only; the bytes are reclaimed by snapshot expiry, since older snapshots
      and tags still reference them.

      **The time-box is now advisory by default** (`COMPACTION_ENFORCE_TIME_BOX=false`),
      which is a reversal of design goal 3 and worth recording as a case of a
      goal resting on a false premise. The deadline existed to stop a pass
      overlapping the next checkpoint, and overlapping mattered because it was
      believed to cause the `ValidationException` conflicts. It didn't — those
      were deterministic and are fixed by scoping the commit. A live run with
      Flink writing throughout recorded **0 conflicts on every pass**, so the
      measured cost of overlapping is zero. Enforcement, meanwhile, had a
      measured cost: with ~5M-row input files at ~33s each against a 55s
      window, exactly 2 sub-groups ran per pass while each checkpoint added ~1
      data file and 2 delete files — compaction lost ground every pass and
      fragmentation grew monotonically. A deadline that guarantees
      non-convergence, to avoid a harm that doesn't occur, isn't a safety
      feature. Overrun is still measured and reported per pass so the trade
      stays visible.

      Measured throughput, replacing the old proxy estimate: **~150k rows/sec**
      on the real read+merge+write path (the spec's guess was 30-50k). A full
      sweep of ~80M-row `users` is ~9 min of rewrite — which also settles the
      original question: 1-minute full-table compaction is not reachable, and
      the ~10-25 min estimate was the right order of magnitude.

      Two smaller consequences of the above. Planning now skips files that are
      already at/above the target size *and* carry no deletes — without a
      notion of "already compacted" the tool never reaches a steady state,
      because a partition stays queued while it holds any delete file and each
      pass would re-read and re-write its own previous output. And a
      `CommitStateUnknownException` is deliberately rethrown *without* deleting
      the new data files: the commit may have succeeded and only its
      confirmation been lost, so deleting them would leave the live snapshot
      pointing at missing files. Leaking a copy is the strictly better failure.

      The reasoning behind the shape is worth keeping: **1-minute full-table
      compaction at 77M rows is not achievable by optimizing the algorithm.**
      A single-commit rewrite of tens of millions of rows is bound by I/O and
      CPU throughput, and Iceberg's own frameworks are faster only because
      they parallelize over disjoint file subsets, not because they do
      anything cleverer per row. So the fix is to shrink per-commit *scope*
      and let compaction be incremental rather than complete. `CompactTable`
      logs measured rows/sec per sub-group and per pass, which is what
      `COMPACTION_SUBGROUP_TARGET_BYTES` should be tuned against. The
      per-sub-group log reports input **and output** bytes; output size is the
      number that says whether sizing is working, and logging only input is why
      the 1-in-1-out bug went unnoticed for a full run.

      Reads now go through a per-file `GenericDeleteFilter` rather than
      `IcebergGenerics.read().where(partitionFilter)`. That removed a real
      constraint, not just a code path: reconstructing a row predicate from a
      partition value requires *inverting* the partition transform, which is
      only possible for identity transforms. `bucket(N, col)` values are
      hashes and cannot be inverted, so the old reader could never have
      compacted a bucket-partitioned table. File-level reading needs no
      inversion, so `users` can adopt `bucket(N, user_id)` with no
      reader-side change.

      Still open, complementary rather than alternative: (1) `bucket(N,
      user_id)` partitioning for `users` — sub-grouping shrinks the commit
      within a partition, bucketing shrinks the partition itself; it's a
      physical layout change needing a re-bootstrap, hence sequenced after
      sub-grouping. Note `slot` was rejected as an identity partition column
      (unique per user — one partition per row); any `users` partitioning has
      to be a hash-bucket transform. (2) Parallel sub-group rewrites — sub-
      groups are disjoint file sets, so they're already the right unit for a
      thread pool; left sequential for now so a failure has one plausible
      cause. (3) Branching (write-audit-publish) as a retry-cost optimization
      — would not eliminate the conflict, only make retrying cheaper, and the
      1.10.2 branch/fast-forward API and its failure mode have **not** been
      verified; it should not be adopted on the assumption that it's cheap.
- [ ] Migrate compaction from the standalone `CompactTable.java` daemons
      above to a dedicated Flink job -- Iceberg ships a purpose-built
      framework for exactly this, `org.apache.iceberg.flink.maintenance.api`
      (confirmed against real 1.11.0 source, not docs), with native
      triggers (`scheduleOnCommitCount`, `scheduleOnDataFileCount`,
      `scheduleOnDataFileSize`, `scheduleOnInterval`) that map closely onto
      what's hand-rolled today. This job's only responsibility should be
      compaction -- not folded into `04`/`05_cdc_ingest_*.sql`/
      `06_ingest_events.sql`'s topology, and not one job compacting all
      three tables either; `users`/`installations`/`events` ingestion are
      already 3 independent Flink jobs (see `TEMPLATE_JOB_KEYS` in
      run.py -- each is its own submission, own `pipeline.name`, own
      savepoint), and a compaction job (or 3 of them, mirroring that
      pattern) submitted the same way preserves that same isolation --
      one job failing or restarting doesn't take another down. (Corrected
      from an earlier, wrong framing in this project's discussion: the
      concern isn't "a Flink job can't be isolated," it's specifically
      "don't weld a maintenance operator onto an *existing* ingestion
      job's DAG" -- which isn't even possible from plain Flink SQL anyway,
      since 04-06 have no DataStream Java program to attach to.) The real
      remaining cost versus today's standalone daemons: pulling in
      `iceberg-flink-runtime` (a materially bigger dependency than
      java-tools' current iceberg-core/-data/-parquet footprint) into a
      new Java DataStream module, packaged and submitted via `flink run`
      rather than `sql-client.sh -f`, plus this being a newer, more
      sparsely-documented part of Iceberg (same profile as the 1.11.0
      File Format API `java-tools/pom.xml` already opted out of, for the
      same reason). Not started.
- [ ] Schedule the `retention` service / `ApplyRetention.java` (§2b) as a
      recurring daily job.
- [ ] Implement orphan file removal for `events` (§2b), alongside snapshot
      expiry, for full storage reclamation over time.
- [ ] Serving-layer decision (StarRocks vs. Trino vs. ClickHouse-on-Iceberg)
      for dashboards — separate workstream.
- [ ] Automated per-table maintenance at 100s-of-tenants scale — the
      compaction above is single-tenant (one watcher process per table,
      `TENANT_APP_KEY`-scoped); a real scheduled sweeper across many
      tenants' tables is a separate scale-up, not implemented here.

---

## Key decisions (summary)

| Decision | Choice |
|---|---|
| Ingestion engine | Flink, Dynamic Iceberg Sink |
| Table granularity | One table per tenant per entity (Events, Users, Installations) |
| Users/Installations write mode | Upsert (Iceberg v2, equality deletes) |
| Events write mode | Append-only |
| Events partitioning | `(day(ts), ecode)` |
| Events retention | 30-day rolling window, daily delete + snapshot expiry |
| Catalog | Apache Polaris (REST) |
| Serving/query engine (this PoC) | DuckDB, per-tenant ad hoc queries |
| Dashboard serving engine | Not decided — separate workstream (§4) |
