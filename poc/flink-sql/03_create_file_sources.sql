-- Raw staged-file source tables. Each row is one CDC envelope or one raw
-- event exactly as produced by scripts/cdc_file_producer.py /
-- events_file_producer.py, which pace-replay the captured files and write
-- batched newline-delimited JSON into /staging/... instead of publishing to
-- Kafka (see ARCHITECTURE.md §2 for why: this PoC replays a static capture,
-- not a live CDC source, so a message broker in the middle wasn't adding
-- fidelity to anything actually under test).
--
-- `source.monitor-interval` is what makes the `filesystem` connector an
-- unbounded, streaming source -- without it, the connector reads whatever
-- files exist at query start and stops (bounded/batch mode). The producers
-- write files via write-to-temp-then-rename, so this connector only ever
-- sees complete files.
--
-- ACTUAL ROOT CAUSE (confirmed via `SHOW CREATE TABLE raw_cdc_user` against
-- the live catalog, not guessed): these three were being created inside
-- `polaris_catalog` -- an Iceberg REST catalog. Iceberg's FlinkCatalog does
-- not just store a plain `filesystem` connector table when you CREATE TABLE
-- a non-Iceberg connector against it; it silently wraps it into a hidden
-- "generic table" -- confirmed by `SHOW CREATE TABLE` printing back
-- `'connector' = 'iceberg'` (not `'filesystem'`!) plus a synthetic
-- `'src-catalog'` property embedding our original definition as a JSON blob,
-- and Iceberg-specific properties we never set (`write.parquet.compression-
-- codec`, `created-at`). `source.monitor-interval` DOES survive textually in
-- that wrapper (visible in SHOW CREATE TABLE), which is what made the two
-- earlier fix attempts (adding the option in the first place, then `SET
-- 'execution.runtime-mode' = 'streaming'` in 04/05/06, then DROP+CREATE to
-- rule out a stale persisted definition) all look plausible and all fail --
-- the property is present, but whatever reconstructs the runtime source from
-- that wrapper at query-planning time doesn't actually honor it, so the job
-- still runs bounded regardless.
--
-- Fix: don't create these in `polaris_catalog` at all. They carry zero
-- Iceberg semantics -- they're a plain view over a local directory -- so
-- they now live in Flink's own built-in `default_catalog`/`default_database`
-- (always present, no CREATE CATALOG needed, and crucially: never routed
-- through any Iceberg catalog implementation, so no generic-table wrapping
-- can happen).
--
-- Tradeoff that comes with that: `default_catalog` is an in-memory
-- GenericInMemoryCatalog, scoped to a single sql-client session/JVM -- unlike
-- `polaris_catalog` (Postgres-backed via Polaris), it does NOT persist across
-- separate `sql-client.sh -f` invocations. That means this file must be
-- re-run in *every* session that queries these tables, not just once at
-- setup -- see poc/scripts/run.py's render_ingest_sql(), which now
-- concatenates this file into ingest_combined.sql immediately before
-- 04/05/06, in the same session as their INSERT INTOs (it's no longer part
-- of catalog_and_tables_combined.sql, since a definition created there would
-- just vanish before the separate ingestion-submission session ever ran).
--
-- fullDocument/raw are kept as raw JSON strings here; field extraction
-- happens in 04/05/06 via JSON_VALUE, so schema drift in the long tail of
-- fields doesn't break ingestion.

USE CATALOG default_catalog;
USE default_database;

CREATE TABLE IF NOT EXISTS raw_cdc_user (
  capturedAt    STRING,
  op            STRING,
  coll          STRING,
  id            STRING,
  fullDocument  STRING   -- raw JSON, parsed downstream with JSON_VALUE
) WITH (
  'connector'   = 'filesystem',
  'path'        = 'file:///staging/cdc/user',
  'format'      = 'json',
  'json.ignore-parse-errors' = 'true',
  'source.monitor-interval'  = '1s'
);

CREATE TABLE IF NOT EXISTS raw_cdc_installation (
  capturedAt    STRING,
  op            STRING,
  coll          STRING,
  id            STRING,
  fullDocument  STRING
) WITH (
  'connector'   = 'filesystem',
  'path'        = 'file:///staging/cdc/installation',
  'format'      = 'json',
  'json.ignore-parse-errors' = 'true',
  'source.monitor-interval'  = '1s'
);

-- Raw SDK events, published by scripts/events_file_producer.py from
-- user_events.json. Kept flat/raw here (as JSON-per-field via the `json`
-- format, not wrapped in a CDC envelope like the two tables above, since
-- this source has no insert/update/delete concept -- every row is a fact).
CREATE TABLE IF NOT EXISTS raw_events (
  appkey        STRING,
  ecode         STRING,
  userid        STRING,
  iid           STRING,
  exid          STRING,
  did           STRING,
  sid           STRING,
  platform      INT,
  appVersion    STRING,
  revenue       DOUBLE,
  ts            STRING,
  -- `raw` must be backtick-quoted: RAW is a reserved word in Flink SQL (it's
  -- a real Flink data type, `RAW('class', 'snapshot')`), so the bare
  -- identifier fails to parse ("Encountered "raw" ... was expecting ...
  -- <IDENTIFIER>"). Same column referenced the same way in 06_ingest_events.sql.
  `raw`         STRING   -- full original JSON line, so unpromoted ea-ez/fc-fp fields aren't lost -- see 06_ingest_events.sql
) WITH (
  'connector'   = 'filesystem',
  'path'        = 'file:///staging/events',
  'format'      = 'json',
  'json.ignore-parse-errors' = 'true',
  'source.monitor-interval'  = '1s'
);

-- Restore context: 04/05/06 (concatenated right after this file in
-- ingest_combined.sql) target `users`/`installations`/`events`, which live in
-- polaris_catalog.hesabimstb, not here.
USE CATALOG polaris_catalog;
USE hesabimstb;
