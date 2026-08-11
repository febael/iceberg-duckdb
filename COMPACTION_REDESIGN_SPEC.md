# CompactTable redesign — handoff spec

Written 2026-07-28, for continuation in a fresh session. Nothing in this
document has been implemented yet — `CompactTable.java` is unchanged from
its state at the end of the previous session. This is a design handoff, not
a changelog.

## 1. Problem

`CompactTable.java` (`poc/java-tools/.../CompactTable.java`) is a daemon that
watches each Iceberg table's snapshot id and, on every new snapshot (proxy
for "a Flink checkpoint just committed"), rewrites fragmented partitions into
fewer, larger files via `table.newRewrite()`.

Three issues surfaced during real-scale testing (`installations` ~77M rows,
`users` ~3.8M in this PoC / ~77M in prod):

1. **OOM** — an earlier version buffered a whole partition's merged rows into
   a `List<Record>` before writing. Fixed: `RollingFileWriter` now streams
   rows straight into output files, rolling on size. Confirmed fixed on a
   live run ("no more OOM").
2. **`ValidationException: Cannot commit, found new delete for replaced data
   file`** — hit on both `installations` (`plt=6`) and `users`. Root cause:
   Flink's checkpoint commit landed a new equality-delete targeting a data
   file this tool had already planned to rewrite. This is expected Iceberg
   OCC behavior, not a bug — but it does NOT resolve via a simple retry
   against the same file set (the conflicting delete doesn't go away); it
   only resolves when the *next* triggered pass re-plans from scratch. For
   `installations` (partitioned by `plt`), the blast radius is one `plt`
   value. For `users` (unpartitioned), the blast radius is the *entire
   table* — any concurrent write conflicts with any in-progress compaction.
3. **Duration** — a single-commit rewrite of tens of millions of rows takes
   many minutes (estimated 10-25 min at 77M rows, from `BootstrapIceberg`'s
   observed write-only throughput of ~80-100k rows/sec as a proxy). This is
   an I/O+CPU throughput bound, not an algorithmic one — real Iceberg
   compaction frameworks (Spark's `rewrite_data_files`, Flink's
   `RewriteDataFiles`) get speed from parallelism (many workers on disjoint
   file subsets), not a different sequential algorithm. `CompactTable` today
   is entirely single-threaded. **1-minute full-table compaction at real
   scale is not achievable by optimizing the algorithm alone** — the
   deadline/checkpoint-interval tension is real, and the fix is to shrink
   per-commit *scope*, not to make one big commit faster.

The user's own framing, verbatim, is worth preserving: *"slot is unique per
user, incremental id... we have 3.8M users, is this really a big number? We
have 77M in fact in prod. Can't we design a compaction that finishes in 1
minute? Maybe problem is the algorithm used?"* — the answer landed on in this
session is: the algorithm isn't the bottleneck, the *unpartitioned scope* is.
`slot` was ruled out as an identity-partition column (it's unique per user,
not low-cardinality) — any `users` partitioning has to be a hash-bucket
transform (`bucket(N, user_id)` or equivalently `bucket(N, slot)`).

## 2. Verified API (do not re-derive — this took multiple failed fetch
attempts to confirm)

Confirmed against `https://javadoc.io/static/org.apache.iceberg/iceberg-data/1.10.2/...`
— **1.10.2 is this project's exact pinned Iceberg version** (see
`java-tools/pom.xml`'s file-level comment), so this is not an approximation
from a different version.

```java
package org.apache.iceberg.data;

public abstract class DeleteFilter<T> {
    public CloseableIterable<T> filter(CloseableIterable<T> records);
    // requiredSchema() / expectedSchema() also exist (not directly quoted
    // from source, but standard on this class) — requiredSchema() may
    // include extra columns (e.g. row-position) beyond expectedSchema()
    // that the filter needs internally to match deletes; a caller writing
    // filtered rows back out should project down to expectedSchema()
    // before writing, not assume requiredSchema() == expectedSchema().
}

public class GenericDeleteFilter extends DeleteFilter<Record> {
    public GenericDeleteFilter(
        org.apache.iceberg.io.FileIO io,
        org.apache.iceberg.FileScanTask task,
        org.apache.iceberg.Schema tableSchema,
        org.apache.iceberg.Schema requestedSchema);
}
```

This is a **public, concrete, per-file** API: given one `FileScanTask` (which
already carries its own correctly-resolved `task.deletes()` from Iceberg's
own scan planning — see `FileScanTask.deletes()`), it applies exactly the
deletes relevant to that one file. This is the mechanism the current code is
missing: today's merge-on-read path (`IcebergGenerics.read(table).where(filter)`)
only works when the filter can be expressed as a row predicate reconstructed
from the partition value — which is only possible for **identity** partition
transforms (see `partitionFilter()`'s explicit `UnsupportedOperationException`
for non-identity transforms). A `bucket(N, col)` transform's value is a hash,
not invertible into `col = value`, so `IcebergGenerics` cannot be used for a
bucket-partitioned table at all. `GenericDeleteFilter` sidesteps this
entirely by working at the file level, not the row-predicate level — so it
also transparently unlocks compacting a future `bucket(N, user_id)`-
partitioned `users` table with no further reader-side changes needed.

## 3. Proposed redesign (not implemented, not compiled — sketch only)

Core idea: instead of one `RewriteFiles` commit per Iceberg partition group,
split each group into smaller **sub-groups** by row count, and commit each
sub-group independently. This directly addresses all three problems above:

- **Conflict blast radius** shrinks from "whole partition" to "one
  sub-group's file set" — for `users` (today: one group = the whole table),
  this is the only way to get *any* finer granularity without changing the
  physical partition spec.
- **Duration per commit** shrinks proportionally — a sub-group sized to
  finish comfortably inside one checkpoint interval means the deadline
  check becomes meaningful again even for an unpartitioned table.
- **Conflict recovery** becomes per-sub-group: if sub-group 7 of 40 hits a
  `ValidationException`, only that sub-group is skipped (retried on the next
  triggered pass); sub-groups 1-6 and 8-40 still commit successfully in the
  same pass. Today, a conflict anywhere in a partition loses the *entire*
  partition's work for that pass.

### 3a. `PartitionGroup` changes

Currently (`CompactTable.java` line ~792-801) `PartitionGroup` flattens all
files into `Set<DataFile>` + `Set<DeleteFile>`, losing which deletes apply to
which specific file. Needs to additionally retain the original
`List<FileScanTask>` (each task already has the correct per-file
`task.deletes()`):

```java
private static final class PartitionGroup {
    final StructLike partition;
    final Set<DataFile> dataFiles = new HashSet<>();       // kept, for existing filter/sort/logging logic
    final Set<DeleteFile> deleteFiles = new HashSet<>();    // kept, same reason
    final List<FileScanTask> tasks = new ArrayList<>();     // NEW — per-file delete association

    PartitionGroup(StructLike partition) { this.partition = partition; }
}
```

Populate `tasks` alongside the existing `dataFiles`/`deleteFiles` in the
`runCompactionPass()` planning loop (no change to the existing filter/sort
logic, which only needs aggregate counts).

### 3b. Sub-group splitting

```java
private static List<List<FileScanTask>> splitIntoSubGroups(List<FileScanTask> tasks, long targetRowsPerSubGroup) {
    List<List<FileScanTask>> subGroups = new ArrayList<>();
    List<FileScanTask> current = new ArrayList<>();
    long currentRows = 0;
    for (FileScanTask task : tasks) {
        current.add(task);
        currentRows += task.file().recordCount();
        if (currentRows >= targetRowsPerSubGroup) {
            subGroups.add(current);
            current = new ArrayList<>();
            currentRows = 0;
        }
    }
    if (!current.isEmpty()) subGroups.add(current);
    return subGroups;
}
```

Greedy accumulation by original (pre-delete) record count — an
approximation, since actual post-delete row count may be lower, but fine as
a sizing heuristic.

### 3c. Per-sub-group commit, using `GenericDeleteFilter`

Replaces `compactPartition()`. Sketch (untested):

```java
private static void compactSubGroup(Table table, StructLike partition, List<FileScanTask> subGroup,
                                     long targetFileSizeBytes, boolean appendOnly) throws IOException {
    Set<DataFile> oldDataFiles = new HashSet<>();
    Set<DeleteFile> oldDeleteFiles = new HashSet<>();
    for (FileScanTask task : subGroup) {
        oldDataFiles.add(task.file());
        oldDeleteFiles.addAll(task.deletes());
    }

    boolean partitioned = partition.size() > 0;
    RollingFileWriter rollingWriter = new RollingFileWriter(table, partitioned, targetFileSizeBytes);
    FileIO io = table.io();
    for (FileScanTask task : subGroup) {
        if (appendOnly) {
            try (CloseableIterable<Record> reader = readDataFileStreaming(table, task.file())) {
                for (Record r : reader) rollingWriter.write(r);
            }
        } else {
            GenericDeleteFilter deleteFilter = new GenericDeleteFilter(io, task, table.schema(), table.schema());
            InputFile inputFile = io.newInputFile(task.file().path().toString());
            try (CloseableIterable<Record> raw = Parquet.read(inputFile)
                    .project(deleteFilter.requiredSchema())
                    .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(deleteFilter.requiredSchema(), fileSchema))
                    .build();
                 CloseableIterable<Record> filtered = deleteFilter.filter(raw)) {
                for (Record r : filtered) {
                    // requiredSchema() may be wider than table.schema() (e.g. extra
                    // columns DeleteFilter needs for matching) -- always project back
                    // down before writing, don't assume they're the same shape.
                    rollingWriter.write(projectToTableSchema(table, r));
                }
            }
        }
    }
    List<DataFile> newFiles = rollingWriter.close();

    RewriteFiles rewrite = table.newRewrite();
    rewrite.rewriteFiles(oldDataFiles, oldDeleteFiles, new HashSet<>(newFiles), Collections.emptySet());
    rewrite.commit();
}

// Uses the SAME GenericRecord.create(schema).copy(Map<String,Object>) idiom
// already proven working in BootstrapIceberg's cleanUserDoc()/
// cleanInstallationDoc() -- not a new/unverified API.
private static Record projectToTableSchema(Table table, Record wide) {
    Map<String, Object> fields = new HashMap<>();
    for (Types.NestedField col : table.schema().columns()) {
        fields.put(col.name(), wide.getField(col.name()));
    }
    return GenericRecord.create(table.schema()).copy(fields);
}
```

### 3d. `runCompactionPass()` changes

Move the deadline check from per-*partition* to per-*sub-group*, and catch
`ValidationException` (package `org.apache.iceberg.exceptions`) per
sub-group so one conflict doesn't lose the rest of the pass:

```java
outer:
for (PartitionGroup group : candidates) {
    if (appendOnly && !group.deleteFiles.isEmpty()) { log(...); continue; }
    for (List<FileScanTask> subGroup : splitIntoSubGroups(group.tasks, subGroupTargetRows)) {
        if (Instant.now().isAfter(deadline)) { log("time-box reached"); break outer; }
        try {
            compactSubGroup(table, group.partition, subGroup, targetFileSizeBytes, appendOnly);
            done++;
        } catch (ValidationException e) {
            log("sub-group conflict, will retry next pass: " + e);
            conflicted++;
        }
    }
}
```

This also means `COMPACTION_MAX_ROWS_PER_GROUP`'s current role ("skip the
whole group if too large") goes away entirely — sub-grouping handles
arbitrarily large groups incrementally, across as many passes as needed. The
env var should be renamed to reflect its new meaning ("target rows per
independently-committed sub-group", not "max before giving up") — e.g.
`COMPACTION_SUBGROUP_TARGET_ROWS`, with a smaller default than the old
5,000,000 (suggest ~1,000,000, giving headroom under a 60s checkpoint even
at a conservative 30-50k rows/sec: ~20-33s per sub-group). Update
`docker-compose.yml`, `.env`, `.env.example` accordingly if this direction
is taken (all three currently reference the old name — confirmed via grep).

### 3e. Side effect worth noting

Once reading goes through `GenericDeleteFilter` (file-level) instead of
`IcebergGenerics.read().where(partitionFilter)` (row-predicate level),
`partitionFilter()` and its identity-transform-only restriction become dead
code and can be removed — and `users` becomes free to adopt
`bucket(N, user_id)` partitioning with **no further reader-side changes**,
since this approach never needed to invert the transform in the first
place.

## 4. Open questions for the new session (answered inline above, but need
verification/decision)

1. **Soft deletes** — assessed as *not* a lever here. Flink's Iceberg upsert
   connector produces an equality-delete + insert for every row update
   regardless of what that update represents at the business layer (a "soft
   delete" flag flip is still just an update). This doesn't change
   `RewriteFiles`' validation behavior at all. Don't pursue further unless
   new information surfaces.
2. **`bucket(N, user_id)` + branching (WAP pattern), combined** — plausible,
   addresses different halves of the problem:
   - Bucketing shrinks *scope* (same mechanism as `plt` for `installations`
     — smaller per-commit file set → faster rewrite → smaller conflict
     window). This part is understood and doesn't need new verification.
   - Branching's actual benefit, if any, is shrinking *retry cost*: do the
     expensive read+merge+write against an isolated branch, then only need
     a cheap fast-forward against main. **This does NOT eliminate the
     conflict** — the fast-forward still has to validate nothing
     conflicting landed on main since the branch was cut — it only makes
     retrying cheaper (retry the fast-forward, not the whole rewrite).
   - **Not yet verified**: the actual Iceberg Java API for branch creation
     and fast-forward/cherry-pick, and specifically whether its validation
     failure mode is cheap to detect/retry the way assumed above. This is
     the first thing to confirm before committing to branching as part of
     the design — same "verify against real javadoc for 1.10.2, don't
     guess" discipline as section 2 above.
3. **Real throughput measurement** — still not done. Everything about
   sub-group sizing and the "10-25 min at 77M rows" estimate is derived from
   `BootstrapIceberg`'s write-only throughput as a proxy, not a direct timed
   test of `CompactTable`'s actual read+merge+write path. Worth doing before
   finalizing a sub-group target size.
4. **Bucket count for `users`** — not yet decided; depends on (3).

## 5. Recommended order of work for the next session

1. Verify the branch/fast-forward API (section 4.2) if branching is still
   of interest — resolves the one remaining unverified piece.
2. Measure real `CompactTable` throughput with a timed test, to replace the
   proxy estimate and inform sub-group / bucket sizing.
3. Implement the section 3 redesign (`PartitionGroup.tasks`,
   `splitIntoSubGroups`, `compactSubGroup` via `GenericDeleteFilter`,
   per-sub-group deadline+conflict handling in `runCompactionPass`) —
   this alone (without any partitioning change) should already make `users`
   compaction viable at full scale, since sub-grouping doesn't require
   `users` to be repartitioned first.
4. Only after (3) is working: decide whether to also add
   `bucket(N, user_id)` partitioning to `users` (a physical schema change
   requiring re-bootstrap) as a further scope-reduction on top of
   sub-grouping, and whether to add branching as a retry-cost optimization
   on top of that.
5. Update `CompactTable.java`'s class-level Javadoc (`Known scaling limit`,
   `Commit-conflict risk` sections) and `ARCHITECTURE.md` §8 once a final
   direction is implemented — matching this project's established pattern
   of documenting the reasoning, not just the change.

## 6. Files referenced

- `poc/java-tools/src/main/java/com/netmera/iceberg/CompactTable.java` (the
  file to change — read in full before editing, ~800 lines, unchanged as of
  this handoff)
- `poc/java-tools/src/main/java/com/netmera/iceberg/BootstrapIceberg.java`
  (source of the `GenericRecord.create(schema).copy(Map)` idiom reused in
  section 3c, and the chunked-commit pattern this design mirrors)
- `poc/java-tools/pom.xml` (Iceberg version pin: 1.10.2 — matches the
  javadoc.io version used to verify the API in section 2)
- `poc/docker-compose.yml`, `poc/.env`, `poc/.env.example` (all reference
  `COMPACTION_MAX_ROWS_PER_GROUP` — update if renaming per 3d)
- `ARCHITECTURE.md` §8 (existing "Open items" note on this same scaling
  limit, written before this session's redesign)
