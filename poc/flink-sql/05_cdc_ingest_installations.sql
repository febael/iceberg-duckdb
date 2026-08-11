-- Continuous streaming upsert: staged CDC files -> Iceberg `installations` table.
-- Note fullDocument.op is the mobile carrier (e.g. "Turk Telekom"), NOT the
-- CDC envelope's `op` (insert/update/delete) -- see ARCHITECTURE.md §6.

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
