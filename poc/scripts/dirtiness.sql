-- Per-partition "dirtiness" view: how much delete pressure each partition is
-- carrying. Operator diagnostic only -- `--compaction dirtiest` computes the
-- same ranking itself, from the Iceberg API, and does not run this.
--
-- Run with:  ./scripts/run_duckdb.sh --one-shot "$(cat scripts/dirtiness.sql)"
-- or paste into an interactive ./scripts/run_duckdb.sh session.
--
-- ---------------------------------------------------------------------------
-- Why this is shaped the way it is (three traps, all hit in practice)
--
-- 1. DON'T filter on exact content enum values. A natural-looking
--    `WHERE content IN ('DATA', 'POSITION DELETES')` matches NOTHING on this
--    stack: DuckDB's iceberg_metadata() reports data files as 'EXISTING' and
--    delete files as 'POSITION_DELETES'/'EQUALITY_DELETES' -- underscores, and
--    'EXISTING' rather than 'DATA'. Matching on '%DELETE%' instead is robust to
--    all of those spellings and to future changes.
--
-- 2. DON'T assume the partition key's name. `users` is PARTITIONED BY
--    (slot_bucket) where slot_bucket = slot % USERS_SLOT_PARTITION_COUNT, so
--    its path segment is `slot_bucket=3` -- never `slot=`. `installations` is
--    PARTITIONED BY (plt), so its segment is `plt=6`. The regex below extracts
--    whatever `key=value` segment is present and falls back to a single
--    table-wide row, so it stays correct if a table is ever unpartitioned.
--
-- 3. The ratio can exceed 100%, and that is not a bug. An equality delete row
--    is a KEY, not a row reference: a key updated ten times contributes ten
--    delete rows while suppressing one data row. Dangling delete files inflate
--    it further until the sweep unlinks them. Treat it as a priority ranking,
--    never as a threshold.
--
-- 4. DO NOT drop `WHERE status IN ('ADDED','EXISTING')`. iceberg_metadata()
--    returns one row per manifest ENTRY, and a DELETED entry is a file the
--    current snapshot has already superseded -- which is what compaction
--    produces every time it rewrites something. Counting those as live inflates
--    every number here, and inflates them the MORE compaction has done. An
--    earlier revision of this file lost the filter and reported
--    data_rows=88,934,112 for `users` while SELECT count(*) returned
--    76,203,621; the 12.7M gap was superseded files.
-- ---------------------------------------------------------------------------

SELECT
    COALESCE(
        regexp_extract(file_path, '/([^/=]+=[^/]+)/', 1),
        '<unpartitioned>'
    )                                                                AS partition,
    COUNT(*)   FILTER (WHERE content NOT LIKE '%DELETE%')            AS data_files,
    COUNT(*)   FILTER (WHERE content LIKE '%DELETE%')                AS delete_files,
    SUM(record_count) FILTER (WHERE content NOT LIKE '%DELETE%')     AS data_rows,
    SUM(record_count) FILTER (WHERE content LIKE '%DELETE%')         AS delete_rows,
    ROUND(
        TRY_CAST(SUM(record_count) FILTER (WHERE content LIKE '%DELETE%') AS DOUBLE)
        / NULLIF(SUM(record_count) FILTER (WHERE content NOT LIKE '%DELETE%'), 0) * 100
    , 2)                                                             AS dirtiness_pct
FROM iceberg_metadata('tenant.hesabimstb.users')
WHERE status IN ('ADDED', 'EXISTING')   -- live entries only; see note 4 above
GROUP BY partition
ORDER BY dirtiness_pct DESC NULLS LAST;

-- Swap the table name for installations (partitioned by plt, so this one
-- actually yields multiple rows):
--
-- FROM iceberg_metadata('tenant.hesabimstb.installations')
--
-- If the output looks wrong, check what the column actually contains before
-- assuming the query is at fault:
--   SELECT DISTINCT content FROM iceberg_metadata('tenant.hesabimstb.users');
--   SELECT * FROM iceberg_metadata('tenant.hesabimstb.users') LIMIT 5;
