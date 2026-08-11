-- Continuous streaming upsert: staged CDC files -> Iceberg `users` table.
-- Deletes are a no-op in this PoC (none observed in the captured 2h15m
-- window -- see ARCHITECTURE.md §6); add a `WHEN op = 'delete'` branch with
-- an Iceberg DELETE statement if/when a capture window includes them.

USE CATALOG polaris_catalog;
USE hesabimstb;

-- __CHECKPOINT_INTERVAL__ is substituted by poc/scripts/run.py (e.g. '60s',
-- '30s', '15s') before this file is handed to sql-client. Run only the
-- rendered copy in poc/flink-sql-rendered/ -- this source file is a template,
-- not directly executable.
SET 'execution.checkpointing.interval' = '__CHECKPOINT_INTERVAL__';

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
  -- Partition key: slot % N. __SLOT_PARTITION_COUNT__ is substituted by run.py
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
                  __SLOT_PARTITION_COUNT__) AS BIGINT)
  END                                                          AS slot_bucket
-- Fully qualified: raw_cdc_user lives in Flink's built-in default_catalog,
-- not polaris_catalog -- see 03_create_file_sources.sql's class doc for why.
FROM default_catalog.default_database.raw_cdc_user
WHERE coll = 'user' AND fullDocument IS NOT NULL;
