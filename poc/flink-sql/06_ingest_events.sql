-- Continuous streaming append: staged event files -> Iceberg `events` table.
-- No upsert here (see 02_create_tables.sql) -- every row is a fact, written
-- once. `attrs` stores the full raw JSON line rather than a stripped-down
-- catch-all; for a PoC this trades a little redundant storage for not having
-- to hand-maintain a "promoted vs. long-tail" field list up front, unlike
-- users/installations where that list already existed in benchmark/SPEC.md.

USE CATALOG polaris_catalog;
USE hesabimstb;

-- __CHECKPOINT_INTERVAL__ is substituted by poc/scripts/run.py (e.g. '60s',
-- '30s', '15s') before this file is handed to sql-client. Run only the
-- rendered copy in poc/flink-sql-rendered/ -- this source file is a template,
-- not directly executable.
SET 'execution.checkpointing.interval' = '__CHECKPOINT_INTERVAL__';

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
