# Compaction Architecture

## Goals
- Fast queries (6-30ms, not 276-461ms)
- Low memory (~200MB, not 5GB)
- Near real-time freshness (5 min)
- Correct delete semantics

## File Layout (per table, per partition)

```
data/{table}/
  {partition_key}={value}/
    base.parquet           # Large merged file (historical data)
    delta.parquet          # Recent changes (rewritten each cycle)
    .query.parquet         # Materialized view (base + delta - deletes)
  deletes/
    {partition_key}={value}/
      merged.parquet       # All delete records for this partition
```

Example for `users` table:
```
data/users/
  slot_bucket=0/
    base.parquet           # ~26M rows, ~800MB
    delta.parquet          # Recent rows since last major compaction
    .query.parquet         # base + delta - deletes (what queries hit)
  slot_bucket=1/
    ...
  deletes/
    slot_bucket=0/
      merged.parquet       # All (user_id, slot_bucket) pairs to delete
```

## Compaction Cycles

### Minor Compaction (every 5 minutes)
1. Download new data files from S3 → append to `delta.parquet`
2. Download new delete files from S3 → merge into `deletes/{partition}/merged.parquet`
3. Re-materialize: `base + delta - deletes` → `.query.parquet`
4. Queries always read from `.query.parquet` (fast, single file)

### Major Compaction (every hour)
1. Merge `base.parquet` + `delta.parquet` → new `base.parquet`
2. Clear `delta.parquet`
3. Commit to Iceberg:
   - Upload merged data file to S3
   - Upload merged delete file to S3
   - POST /commits to update catalog
4. Delete archived local files

## Query Flow

```sql
-- View definition (created on startup)
CREATE VIEW users AS 
  SELECT * FROM read_parquet('data/users/*/.query.parquet', hive_partitioning=true)

-- User query with partition pruning
SELECT * FROM users WHERE slot_bucket = 0 LIMIT 100
-- → Only reads data/users/slot_bucket=0/.query.parquet (fast!)
```

## Memory Model
- DuckDB streams through files, doesn't load into RAM
- Each .query.parquet is ~800MB on disk, but queries only read needed parts
- Total memory: ~200MB for DuckDB engine + query buffers

## Timing Budget
| Operation | Time | Frequency |
|-----------|------|-----------|
| Download new files | ~5s | Every 5 min |
| Materialize per partition | ~4s | Every 5 min |
| Total minor compaction | ~30s | Every 5 min |
| Major compaction + commit | ~60s | Every hour |
| Query (single partition) | ~30ms | On demand |
| Query (full scan) | ~100ms | On demand |
