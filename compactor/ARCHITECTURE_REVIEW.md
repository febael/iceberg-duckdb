# Iceberg Compactor — Architecture & Code Review

Date: 2026-08-10

## Verdict Summary

| Area | Score | Key Issue |
|------|-------|-----------|
| Architecture | 5/10 | Three versions, no clear migration path, duplicated layer |
| Code Quality | 4/10 | SQL injection, silent error swallowing, unused thread safety |
| Design | 5/10 | Ephemeral DuckDB defeats local-storage purpose, fragile state |
| Testing | 0/10 | No test infrastructure whatsoever |

---

## Architecture: 5/10

**What works:**

The SYNC → MINOR → MAJOR lifecycle is conceptually sound. Sync downloads Iceberg
snapshots via DuckDB's S3 integration, Minor applies incremental changes, Major
consolidates into base.parquet with versioned snapshots and atomic symlink
switching. The dual Flight + HTTP serving approach is the right idea.

**Fundamental issues:**

1. **Three versions, zero clarity on which matters.** V2 exists but isn't
   compiled. V3 has ~1300 lines and its own duplicate of every utility
   function. V4 is the "current" but only half-migrated to the shared base.
   You're paying for all three's complexity while getting none of the benefit
   of a clean abstraction.

2. **Duplicate Logger x3.** `compactor_base.hpp` defines `compactor::Logger`,
   `compactor_v3.cpp` defines its own static `log_init/log_msg`, and
   `api_server.cpp` defines a third `Logger` class. All three do the same
   thing: write to stdout + `compactor.log`. This is amateur-hour code
   duplication.

3. **Duplicate utility layer x2.** Every function in `compactor_base`
   (version management, partition init, file sync, downloads) is
   reimplemented identically in `compactor_v3.cpp` (~200 lines of copy-paste).
   V3 never includes `compactor_base.hpp`.

4. **Dead code.** `bloom_filter.hpp` (125 lines, FNV-1a + djb2 hash) is
   unused. `rewrite_query_for_freshness()` in api_server is a no-op for
   "normal" and "high". The RECON phase in V3 is a TODO stub.
   `compaction.cpp`/`compaction.hpp` are vestigial.

---

## Code Quality: 4/10

**The good:** Clean namespace usage, reasonable use of `std::unique_ptr` for
ownership, PIMPL in Flight/Api/Iceberg clients is well done.

**The bad:**

1. **SQL injection via string concatenation everywhere.** Every path and
   table name is spliced directly into SQL strings. A single S3 path with a
   `'` would break the entire pipeline.

2. **Catch-all error suppression.** `catch (...) {}` appears 8 times in V4
   alone. V3 uses similar patterns. These silently swallow failures during
   version cleanup, table drops, row counting. You'll never know when state
   drifts.

3. **Hardcoded schema.** V4's table schemas are baked into the constructor
   with a comment "Will be detected from parquet" that's a lie. `load_from_parquet`
   has hardcoded column lists for delta INSERT. Adding a third table requires
   recompilation.

4. **Shared mutex declared but never locked.** V4 has
   `mutable std::shared_mutex tables_mutex_` that is never used. `run_sync()`
   adds partitions to `tables_` while `run_major()` iterates them without any
   synchronization. This is a latent race condition.

5. **`synced_files` grows unbounded.** Every downloaded file path is stored
   in a `std::set<std::string>` and persisted to JSON. After months of
   operation, this state file will be tens of MB and each `find()` call is
   O(log n) over the entire history.

6. **`export_partition_to_parquet` duplicates symlink logic** already
   implemented by `switch_to_major` in the base. Lines 686-693 in V4 do
   exactly what `switch_to_major` already does.

7. **`format_version` bug:** calls `std::setw(5)` but major version can
   exceed 99999 with no overflow handling.

---

## Design: 5/10

**What's clever:**

- The `current` symlink pattern for atomic version switching is elegant and
  correct.
- Using DuckDB itself as the S3 download mechanism
  (`COPY (SELECT * FROM read_parquet(s3://...)) TO local`) is pragmatic.
- The EXPLAIN cache for streamability analysis avoids re-parsing queries.

**What's flawed:**

1. **In-memory DuckDB.** The database is created with `nullptr` path -
   entirely in-memory. Every restart rebuilds tables from scratch. For a
   system designed to serve queries from local storage, this defeats the
   purpose of having local parquet files as a durable layer. The tables *are*
   the query surface, but they're ephemeral.

2. **No cold-start optimization.** V4's `cold_start()` drops both tables,
   syncs, loads ALL parquet, runs minor, then schedules major — all serially
   before the HTTP server starts. On a real dataset this could take minutes.

3. **The Flight server is started on a detached thread before the HTTP
   server.** If Flight fails, there's no recovery and the program still
   starts. Race: the compactor could still be in `cold_start()` when Flight
   queries arrive against empty tables.

4. **State persistence is fragile.** `load_state()` has a stale-detection
   heuristic that only checks if *any* data exists somewhere. It's easy to
   construct scenarios where state claims synced files that don't exist, but
   the heuristic misses it because another partition has data.

5. **No observability surface.** Stats are atomics on a class with no HTTP
   endpoint to expose them. Counts like `sync_count_`, `minor_count_`, etc.
   are only visible in logs.

6. **Schema evolution not considered.** If the Iceberg table adds a column,
   `CREATE TABLE AS SELECT *` will handle it but `INSERT INTO` from delta
   files won't if columns differ. The delta INSERT has hardcoded column
   lists that will fail.

---

## Summary

The system works as a prototype and proves the concept. As a production
system it has significant gaps: the in-memory DuckDB means cold starts are
expensive and data is lost on crash, the schema is rigid, deduplication
across versions is cosmetic rather than real (V3 never uses the shared
base), and there's no path to testing or validation. The benchmark and REPL
tools are solid, but they test a system with unverified correctness.

## Recommended Next Steps (priority order)

1. Delete V2 and V3, or explicitly freeze them and commit to V4 only.
2. Consolidate the three Logger implementations into one shared instance.
3. Add a mutex around `tables_` access in V4 (sync/minor/major all mutate it).
4. Parameterize SQL values instead of raw string concatenation, at minimum
   escape single quotes in all path/identifier interpolations.
5. Persist DuckDB to disk (or make table load lazy/incremental) so cold
   start doesn't require reloading all parquet into memory every restart.
6. Replace hardcoded table schemas with schema detected from the first
   parquet file, consistently, everywhere (sync, minor, major, delta apply).
7. Add basic tests: unit tests for version parsing/formatting, integration
   test for one full SYNC→MINOR→MAJOR cycle against a fixture dataset.
