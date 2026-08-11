-- ==== 01_create_catalog.sql ====
-- Registers Polaris as a Flink catalog speaking the Iceberg REST protocol.
-- Safe to re-run (Flink SQL client just errors "catalog already exists" if so).

CREATE CATALOG polaris_catalog WITH (
  'type'                = 'iceberg',
  'catalog-type'        = 'rest',
  'uri'                 = 'http://polaris:8181/api/catalog',
  'credential'          = 'root:changeme',            -- POLARIS_PRINCIPAL_CLIENT_ID:SECRET, see .env
  -- Both explicit only to silence warnings (Iceberg REST client otherwise
  -- infers/defaults these and warns the auto-behavior will be removed later,
  -- see apache/iceberg#10537 and java-tools/IcebergCatalogFactory.java).
  'rest.auth.type'      = 'oauth2',
  'oauth2-server-uri'   = 'http://polaris:8181/api/catalog/v1/oauth/tokens',
  'warehouse'           = 'poc_catalog',               -- POLARIS_CATALOG_NAME
  'scope'               = 'PRINCIPAL_ROLE:ALL',
  'io-impl'             = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint'         = 'http://minio:9000',
  's3.path-style-access'= 'true',
  'client.region'       = 'us-east-1'
);

USE CATALOG polaris_catalog;
CREATE DATABASE IF NOT EXISTS hesabimstb COMMENT 'tenant: hesabimstb (PoC)';
USE hesabimstb;

-- ==== 03_create_file_sources.sql ====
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

-- ==== 04_cdc_ingest_users.sql ====
-- Continuous streaming upsert: staged CDC files -> Iceberg `users` table.
-- Deletes are a no-op in this PoC (none observed in the captured 2h15m
-- window -- see ARCHITECTURE.md §6); add a `WHEN op = 'delete'` branch with
-- an Iceberg DELETE statement if/when a capture window includes them.

USE CATALOG polaris_catalog;
USE hesabimstb;

-- 60s is substituted by poc/scripts/run.py (e.g. '60s',
-- '30s', '15s') before this file is handed to sql-client. Run only the
-- rendered copy in poc/flink-sql-rendered/ -- this source file is a template,
-- not directly executable.
SET 'execution.checkpointing.interval' = '60s';

-- Belt-and-suspenders: STREAMING is the Table/SQL API's documented default
-- runtime mode, but this job was empirically observed reaching FINISHED
-- within a few seconds of submission (see 03_create_file_sources.sql's
-- comment) -- i.e. treated as bounded regardless of that default and of
-- `source.monitor-interval` being set on the source table. Setting this
-- explicitly removes any ambiguity about which mode this job actually runs
-- under, whatever the root cause of the earlier bounded behavior turns out
-- to be.
SET 'execution.runtime-mode' = 'streaming';

-- Fixed, predictable job name (Flink's SQL-client-derived default name isn't
-- guaranteed across versions) -- run.py's --stop/--resume match on this via
-- the REST API's /jobs/overview `name` field to target this specific job
-- for stop-with-savepoint and savepoint-restore. `SET 'pipeline.name'` before
-- an INSERT is real, supported Flink SQL (FLINK-18545), not a guess.
SET 'pipeline.name' = 'dev-iceberg-users';

INSERT INTO users
SELECT
  id                                                          AS user_id,
  TO_TIMESTAMP(JSON_VALUE(fullDocument, '$.cdt'))              AS cdt,
  TO_TIMESTAMP(JSON_VALUE(fullDocument, '$.udt'))              AS udt,
  CAST(JSON_VALUE(fullDocument, '$.slot') AS BIGINT)           AS slot,
  JSON_VALUE(fullDocument, '$.exid')                           AS exid,
  JSON_VALUE(fullDocument, '$.ld')                             AS ld,
  JSON_VALUE(fullDocument, '$.prf.rgn')                        AS prf_rgn,
  JSON_VALUE(fullDocument, '$.prf.po')                         AS prf_po,
  CAST(JSON_VALUE(fullDocument, '$.prf.pe') AS BIGINT)         AS prf_pe,
  JSON_VALUE(fullDocument, '$.prf')                            AS prf_extra,  -- full prf object; trim to long-tail keys only once the promoted list is finalized
  JSON_VALUE(fullDocument, '$.email')                          AS email,
  JSON_VALUE(fullDocument, '$.msisdn')                         AS msisdn,
  JSON_VALUE(fullDocument, '$.wpNumber')                       AS wp_number,
  TO_TIMESTAMP(REPLACE(capturedAt, 'Z', ''))                   AS source_captured_at,
  -- Partition key: slot % N. 6 is substituted by run.py
  -- from USERS_SLOT_PARTITION_COUNT in .env, which is also what BootstrapIceberg
  -- reads -- ONE source of truth on purpose. If the cold load and this job ever
  -- disagreed on N, the same user would land in two different buckets, the upsert
  -- key (user_id, slot_bucket) would stop matching, and the table would silently
  -- accumulate DUPLICATE rows instead of upserting. See 02_create_tables.sql.
  --
  -- MOD() is exact on integers in both engines and needs no rounding decision,
  -- which is a real advantage over the range version this replaced: there, the
  -- answer depended on whether Flink's `/` yields a decimal and whether CAST to
  -- INT truncates or rounds, either of which could put slot=14,999,999 in the
  -- wrong bucket.
  --
  -- The CASE guards NULL and negatives together. slot_bucket is part of the
  -- primary key, so Flink marks it required in the Iceberg schema and a NULL
  -- would fail the write outright. Negatives share the sentinel because both
  -- engines' MOD keeps the dividend's sign, which would produce a negative
  -- bucket colliding with the -1 sentinel. Slots are strictly incremental and
  -- positive, so this should be unreachable -- it makes the assumption enforced
  -- rather than assumed.
  --
  -- TRY_CAST, not CAST: Flink's non-legacy CAST throws at runtime on a
  -- non-integer string, which would kill the ingestion job on one malformed
  -- document. BsonUtil.asLong() on the bootstrap side returns null for the same
  -- input, so TRY_CAST makes the two agree (null -> bucket -1) instead of one
  -- crashing while the other quietly buckets.
  -- Both branches yield BIGINT, deliberately. slot_bucket is declared BIGINT
  -- because a 32-bit partition column inside the equality-delete key makes the
  -- table unreadable by DuckDB -- see 02_create_tables.sql's note. A bare `-1`
  -- here would be INT and Flink would widen it, but spelling it out keeps the
  -- CASE's two branches obviously the same type.
  CASE
    WHEN TRY_CAST(JSON_VALUE(fullDocument, '$.slot') AS BIGINT) IS NULL
      OR TRY_CAST(JSON_VALUE(fullDocument, '$.slot') AS BIGINT) < 0
    THEN CAST(-1 AS BIGINT)
    ELSE CAST(MOD(TRY_CAST(JSON_VALUE(fullDocument, '$.slot') AS BIGINT),
                  6) AS BIGINT)
  END                                                          AS slot_bucket
-- Fully qualified: raw_cdc_user lives in Flink's built-in default_catalog,
-- not polaris_catalog -- see 03_create_file_sources.sql's class doc for why.
FROM default_catalog.default_database.raw_cdc_user
WHERE coll = 'user' AND fullDocument IS NOT NULL;

-- ==== 05_cdc_ingest_installations.sql ====
-- Continuous streaming upsert: staged CDC files -> Iceberg `installations` table.
-- Note fullDocument.op is the mobile carrier (e.g. "Turk Telekom"), NOT the
-- CDC envelope's `op` (insert/update/delete) -- see ARCHITECTURE.md §6.

USE CATALOG polaris_catalog;
USE hesabimstb;

-- 60s is substituted by poc/scripts/run.py (e.g. '60s',
-- '30s', '15s') before this file is handed to sql-client. Run only the
-- rendered copy in poc/flink-sql-rendered/ -- this source file is a template,
-- not directly executable.
SET 'execution.checkpointing.interval' = '60s';

-- See 04_cdc_ingest_users.sql's comment on this SET -- same reasoning here.
SET 'execution.runtime-mode' = 'streaming';

-- See 04_cdc_ingest_users.sql's comment on this SET -- same reasoning here.
SET 'pipeline.name' = 'dev-iceberg-installations';

INSERT INTO installations
SELECT
  id                                                          AS iid,
  JSON_VALUE(fullDocument, '$.uid')                            AS user_id,
  TO_TIMESTAMP(JSON_VALUE(fullDocument, '$.cdt'))              AS cdt,
  TO_TIMESTAMP(JSON_VALUE(fullDocument, '$.udt'))              AS udt,
  JSON_VALUE(fullDocument, '$.tkn')                            AS tkn,
  -- BIGINT, not TINYINT: see 02_create_tables.sql's note on this column. A
  -- 32-bit partition column inside the equality-delete key makes the table
  -- unreadable by DuckDB.
  CAST(JSON_VALUE(fullDocument, '$.plt') AS BIGINT)            AS plt,
  CAST(JSON_VALUE(fullDocument, '$.isi') AS BOOLEAN)           AS is_installed,
  CAST(JSON_VALUE(fullDocument, '$.isr') AS BOOLEAN)           AS is_registered,
  CAST(JSON_VALUE(fullDocument, '$.la') AS BIGINT)             AS la,
  JSON_VALUE(fullDocument, '$.dm')                             AS dm,
  JSON_VALUE(fullDocument, '$.mnf')                            AS mnf,
  JSON_VALUE(fullDocument, '$.op')                              AS carrier,
  JSON_VALUE(fullDocument, '$.ov')                             AS ov,
  JSON_VALUE(fullDocument, '$.av')                             AS av,
  TO_TIMESTAMP(REPLACE(capturedAt, 'Z', ''))                   AS source_captured_at
-- Fully qualified: raw_cdc_installation lives in Flink's built-in
-- default_catalog, not polaris_catalog -- see 03_create_file_sources.sql.
FROM default_catalog.default_database.raw_cdc_installation
WHERE coll = 'installation' AND fullDocument IS NOT NULL;

-- ==== 06_ingest_events.sql ====
-- Continuous streaming append: staged event files -> Iceberg `events` table.
-- No upsert here (see 02_create_tables.sql) -- every row is a fact, written
-- once. `attrs` stores the full raw JSON line rather than a stripped-down
-- catch-all; for a PoC this trades a little redundant storage for not having
-- to hand-maintain a "promoted vs. long-tail" field list up front, unlike
-- users/installations where that list already existed in benchmark/SPEC.md.

USE CATALOG polaris_catalog;
USE hesabimstb;

-- 60s is substituted by poc/scripts/run.py (e.g. '60s',
-- '30s', '15s') before this file is handed to sql-client. Run only the
-- rendered copy in poc/flink-sql-rendered/ -- this source file is a template,
-- not directly executable.
SET 'execution.checkpointing.interval' = '60s';

-- See 04_cdc_ingest_users.sql's comment on this SET -- same reasoning here.
SET 'execution.runtime-mode' = 'streaming';

-- See 04_cdc_ingest_users.sql's comment on this SET -- same reasoning here.
SET 'pipeline.name' = 'dev-iceberg-events';

INSERT INTO events
SELECT
  appkey,
  ecode,
  userid                                                        AS user_id,
  iid,
  exid,
  did,
  sid,
  CAST(platform AS TINYINT)                                     AS platform,
  appVersion                                                    AS app_version,
  revenue,
  TO_TIMESTAMP(REPLACE(ts, 'Z', ''))                            AS ts,
  `raw`                                                          AS attrs   -- backtick-quoted: RAW is a reserved Flink SQL type keyword, see 03_create_file_sources.sql
-- Fully qualified: raw_events lives in Flink's built-in default_catalog,
-- not polaris_catalog -- see 03_create_file_sources.sql's class doc for why.
FROM default_catalog.default_database.raw_events
WHERE appkey = 'hesabimstb' AND ts IS NOT NULL;

