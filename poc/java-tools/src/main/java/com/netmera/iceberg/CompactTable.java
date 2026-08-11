package com.netmera.iceberg;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.iceberg.util.StructLikeMap;

/**
 * Checkpoint-aware, threshold-triggered compaction for all three tables --
 * {@code users}/{@code installations} (merge-on-read, equality-delete
 * upserts) and {@code events} (append-only, {@code day(ts)}+{@code
 * identity(ecode)} partitioning) -- see flink-sql/02_create_tables.sql and
 * {@link EnsureEventsTable}. {@code events} is genuinely simpler, per two
 * real properties of an append-only table, both exploited below:
 * <ul>
 *   <li>No equality/positional deletes are ever produced for it (Flink never
 *       sets {@code write.upsert.enabled} on it -- see {@link
 *       EnsureEventsTable}), so there's nothing to reconcile when rewriting;
 *       raw data can be read and rewritten as-is. {@link ApplyRetention}'s
 *       TTL delete is the one exception, but it always lands on a day
 *       boundary, which {@code events}' partitioning matches exactly -- see
 *       that class's comment -- so it's a metadata-only unlink, never a
 *       delete *file*. {@link #runCompactionPass} still defensively checks
 *       for delete files on this path and skips (not silently mishandles)
 *       the rare case where one somehow exists.
 *   <li>Once a calendar day is over, its {@code (day, ecode)} partitions are
 *       <i>closed</i> -- nothing will ever append to them again (barring
 *       wildly late-arriving events, not a real concern here). A closed
 *       partition can't be re-fragmented by a future checkpoint, unlike
 *       {@code users}/{@code installations}' partitions (or {@code events}'
 *       own *current*-day partitions), which keep receiving new small files
 *       indefinitely. See {@link #runCompactionPass}'s threshold logic and
 *       {@link #isCurrentUtcDayPartition} for how this asymmetry is used:
 *       closed partitions are compacted far more eagerly (any 2+ files,
 *       regardless of {@code minInputFiles}), directly addressing
 *       ARCHITECTURE.md §2a's warning that "a recency-biased compaction
 *       policy would leave the long-tail ecodes uncompacted indefinitely" --
 *       a low-traffic ecode's single-day partition might never reach
 *       {@code minInputFiles} files on its own, but once that day has
 *       closed there's no reason to keep waiting.
 * </ul>
 * Because there's no delete-reconciliation needed, {@code events}' data is
 * read directly off its live Parquet files (see {@link
 * #readDataFileStreaming}). {@code users}/{@code installations} go through a
 * per-file {@link org.apache.iceberg.data.GenericDeleteFilter} for the merged
 * (deletes-applied) view -- see {@link #compactSubGroup}'s two branches.
 * Which path a table uses is derived from its own {@code
 * write.upsert.enabled} property, not hardcoded per table name, at the top of
 * {@link #main}.
 *
 * <p>Neither path ever needs to invert a partition transform back into a row
 * predicate. An earlier version did, for the merge-on-read path only
 * ({@code IcebergGenerics.read(table).where(partitionFilter)}), and that was a
 * real constraint rather than an implementation detail: inversion is only
 * possible for <b>identity</b> transforms, so that path could not have
 * compacted {@code events}' {@code day(ts)} partitioning, nor -- more
 * importantly -- a future {@code bucket(N, user_id)} partitioning of {@code
 * users}, whose values are hashes. Reading at the file level removed the
 * restriction rather than working around it; see {@link #compactSubGroup}.
 *
 * <h2>Why this is a daemon, not a one-shot tool like its siblings</h2>
 * {@link BootstrapIceberg}, {@link EnsureEventsTable}, and {@link
 * ApplyRetention} all run once and exit -- that fits a cold load or a
 * once-a-day TTL sweep. This tool's whole design (see the four goals below)
 * is reactive to Flink's own commit cadence, so it has to keep watching
 * indefinitely rather than being invoked on an external cron. Wired as its
 * own long-running compose service under the {@code compaction} profile
 * (see docker-compose.yml), not the ad hoc {@code tools} profile the
 * one-shot jobs use.
 *
 * <h2>The four design goals (from project discussion) and how each maps here</h2>
 * <ol>
 *   <li><b>Start only right after a checkpoint lands.</b> Rather than
 *       polling Flink's JobManager REST API for checkpoint-completed events
 *       (a second system to depend on), this watches the Iceberg table's own
 *       {@code currentSnapshot()} in a tight loop. Every successful Flink
 *       checkpoint that touched this table produces exactly one new
 *       snapshot (Flink's Iceberg sink commits on checkpoint, never more
 *       often) -- so "snapshot id changed" is an exact, engine-agnostic proxy
 *       for "a checkpoint just committed," with no extra moving parts. The
 *       very first snapshot observed on startup counts too, not just
 *       subsequent changes -- this PoC's CDC/events replays are finite (a
 *       fixed ~2h15m window, ARCHITECTURE.md §6b), so once a replay
 *       finishes, no further commits ever land, and waiting only for a
 *       "next" commit that may never come would leave any
 *       already-accumulated fragmentation untouched forever. See {@link
 *       #main}'s startup-pass comment for the full reasoning.
 *   <li><b>Try to finish before the next checkpoint.</b> {@link
 *       #runCompactionPass} computes a wall-clock {@code deadline} of
 *       {@code now + (checkpointIntervalSeconds - safetyMarginSeconds)} once,
 *       at the start of the pass.
 *   <li><b>Don't require finishing all fragmentation cleanup in one run --
 *       stop gracefully if time is short.</b> The unit of work is a
 *       <b>sub-group</b>: a slice of one partition's data files holding
 *       roughly {@code COMPACTION_SUBGROUP_TARGET_BYTES} of input, rewritten and
 *       committed independently of every other slice (see {@link
 *       #splitIntoSubGroups} and {@link #compactSubGroup}). {@link
 *       #runCompactionPass} checks the deadline before starting each
 *       sub-group, so "graceful" means the granularity of interruption is one
 *       sub-group. Whatever's left is simply re-planned on the pass triggered
 *       by the next snapshot.
 *
 *       <p><i>Why the unit is a sub-group and not a whole partition.</i> It
 *       used to be a whole partition, and for the unpartitioned {@code users}
 *       table that made the deadline check almost meaningless: there was
 *       exactly one group covering the entire table, so the only decisions
 *       available were "start the whole table" or "skip the whole table," and
 *       once started, a multi-minute rewrite would routinely run past the next
 *       checkpoint's commit. That is precisely what produced the {@code
 *       ValidationException: Cannot commit, found new delete for replaced data
 *       file} race seen on a live run. Sub-grouping is the fix, and it is a
 *       scope fix rather than a speed one -- see "Why sub-groups, not a faster
 *       algorithm" below.
 *
 *       <p>The deadline still only gates whether a <b>new</b> sub-group gets
 *       <i>started</i>; nothing interrupts one in flight, because a
 *       sub-group's rewrite-and-commit has to stay atomic for correctness.
 *       The difference is that overshoot is now bounded by one sub-group's
 *       duration instead of one whole partition's. {@link #compactSubGroup}
 *       logs measured rows/sec per sub-group, so the target row count can be
 *       tuned against real throughput rather than a guess.
 *
 *       <p><b>The deadline is advisory by default</b> ({@code
 *       COMPACTION_ENFORCE_TIME_BOX=false}), which is a reversal, and the
 *       reason is worth recording because it's a case of a design goal
 *       resting on a false premise. This goal exists to avoid overlapping the
 *       next checkpoint, and the reason overlapping was thought to matter is
 *       that it was believed to cause the {@code ValidationException} commit
 *       conflicts. It didn't -- those were deterministic and are fixed by
 *       scoping the commit (see "Commit-conflict risk"). A live run with Flink
 *       writing throughout recorded 0 conflicts across every pass, so the cost
 *       of overlapping a checkpoint is, as far as this PoC can measure, zero.
 *
 *       <p>Enforcing it, meanwhile, had a measurable cost: with ~5M-row input
 *       files taking ~33s each against a 55s window, exactly 2 sub-groups ran
 *       per pass, while ingestion added roughly one data file and two delete
 *       files per checkpoint. Compaction lost ground every pass and
 *       fragmentation grew monotonically. A deadline that guarantees
 *       non-convergence, in service of avoiding a harm that doesn't occur, is
 *       not a safety feature. The overrun is still measured and reported on
 *       every pass, so the decision stays visible rather than buried.
 *   <li><b>Be smart about which files to compact.</b> No separate
 *       statistics-gathering Flink job is needed for this -- {@link
 *       #runCompactionPass} plans every live file via a single {@code
 *       table.newScan()}, groups by partition, and queues a partition if it's
 *       at or above {@code minInputFiles} (or carries any delete files, which
 *       slow every future merge-on-read scan regardless of data-file count)
 *       -- or, for {@code events}' <i>closed</i> (non-current-day) partitions
 *       specifically, if it simply has 2 or more files (see the class-level
 *       doc's note on why closed partitions get a much lower bar). Queued
 *       partitions are then sorted -- current-day partitions last (they'll
 *       just be re-fragmented by the next checkpoint regardless, so lowest
 *       priority), then by file count descending within that -- our own
 *       hand-rolled equivalent of Iceberg's own {@code
 *       RewriteDataFiles.REWRITE_JOB_ORDER=files-desc} (see project history:
 *       that constant is real and does exactly this, but only inside the
 *       Spark/Flink actions framework this tool intentionally doesn't pull
 *       in -- see the module note below).
 * </ol>
 *
 * <h2>Why hand-rolled RewriteFiles, not org.apache.iceberg.actions.RewriteDataFiles</h2>
 * The real action framework (Spark's {@code SparkActions}, or Flink's {@code
 * org.apache.iceberg.flink.actions.RewriteDataFilesAction} / the newer {@code
 * org.apache.iceberg.flink.maintenance.api.RewriteDataFiles} embedded-operator
 * framework) is the more battle-tested way to do this, but both require
 * pulling in a full Spark or Flink runtime as a compile/runtime dependency
 * of java-tools -- which today depends only on iceberg-core/-data/-parquet
 * (see pom.xml's own comment on why PyIceberg was dropped in favor of the
 * plain Java API: less lag behind the spec, one fewer independently-versioned
 * client). The newer Flink framework in particular is designed to run
 * embedded as an operator inside an already-running streaming job (see its
 * {@code Trigger}/{@code Watermark}-driven {@code append(DataStream)}
 * contract), which would mean restructuring the ingestion job's topology,
 * not adding a standalone tool. Given this PoC's existing pattern of small,
 * dependency-light standalone tools built directly on iceberg-core (see
 * {@link BootstrapIceberg}'s manual {@code DataWriter}/{@code PartitionKey}
 * write path), this tool follows the same approach: {@code
 * GenericDeleteFilter} (also plain {@code iceberg-data}) to get the
 * already-delete-applied row view a file at a time, {@link BootstrapIceberg}'s
 * exact Parquet write idiom to produce new files sized at {@code
 * write.target-file-size-bytes}, and {@code table.newRewrite()} (the same
 * {@code RewriteFiles} core-API transaction the action framework itself is
 * ultimately built on) to commit.
 *
 * <p>The one thing the action frameworks still have that this tool does not is
 * <b>parallelism</b> -- many workers rewriting disjoint file subsets at once.
 * That is deliberate and is the obvious next step if throughput (rather than
 * commit scope) becomes the binding constraint: sub-groups are disjoint file
 * sets by construction, so they are already the right unit to hand to a thread
 * pool. Sequential first, so that a failure has one plausible cause.
 *
 * <h2>Commit-conflict risk -- and a corrected diagnosis</h2>
 * <b>The {@code ValidationException: Cannot commit, found new delete for
 * replaced data file} seen on live runs was misdiagnosed as a concurrency
 * race. It wasn't one.</b> The earlier reading -- a Flink checkpoint landed a
 * new equality-delete file for a data file this tool was mid-rewrite of, so
 * Iceberg correctly refused the commit -- is a real failure mode and is worth
 * knowing about, but it was not what was actually happening, and treating it
 * as "an unlucky race that self-heals on the next pass" hid a defect that
 * would never have healed.
 *
 * <p>The real cause was a missing {@code validateFromSnapshot(...)} on the
 * {@code RewriteFiles} operation. Iceberg's own javadoc for that method: "if
 * this is not called, all ancestor snapshots through the table's initial
 * snapshot are validated." Reading the 1.10.2 source through, a null starting
 * snapshot also makes {@code
 * MergingSnapshotProducer.validateNoNewDeletesForDataFiles} use a starting
 * sequence number of {@code 0}, which disables its sequence-number filtering
 * completely. Every equality delete ever written for the partition therefore
 * counts as a "new" delete, and the check is {@code deleteFiles.length == 0}.
 * So the commit failed <i>deterministically</i> -- first attempt, quiet table,
 * no concurrent writer required -- for any partition carrying equality deletes
 * with overlapping key bounds. Which is to say: for exactly the merge-on-read
 * tables this tool exists to compact, always. The symptom looked like a race
 * because the failure message says "new delete," and because it only ever
 * appeared on the tables that have deletes at all.
 *
 * <p>{@link #compactSubGroup} now scopes both halves properly, mirroring
 * Iceberg's own {@code RewriteDataFilesCommitManager}: {@code
 * validateFromSnapshot(plannedSnapshotId)} narrows validation to snapshots
 * that landed after planning, and {@code
 * dataSequenceNumber(plannedSequenceNumber)} stamps the new data files with
 * the sequence number the rewrite was planned at. See that method's doc for
 * why the pair is sound rather than merely quieter. The scan is pinned to the
 * same snapshot with {@code useSnapshot(...)} so the two can't drift apart.
 *
 * <p>Note what {@code dataSequenceNumber(...)} does to the conflict itself,
 * because it is easy to state this wrongly: setting it makes {@code
 * MergingSnapshotProducer} treat {@code ignoreEqualityDeletes} as true, so a
 * concurrently-landed <b>equality</b> delete no longer fails the commit at all.
 * It doesn't need to -- the new data files carry the planned sequence number,
 * so a later equality delete still applies to them and nothing is lost. Only a
 * concurrent <b>position</b> delete (or DV) against a replaced data file still
 * fails, with {@code Cannot commit, found new position delete for replaced
 * data file}. That failure does not resolve by retrying the same file set (the
 * conflicting delete doesn't go away); it resolves by re-planning, which the
 * next triggered pass does from scratch.
 *
 * <p>A practical consequence: for {@code users}/{@code installations}, whose
 * concurrent writes are Flink equality-delete upserts, the conflict counter in
 * the pass log should now be near zero. If it isn't, something other than the
 * originally-diagnosed race is going on and is worth investigating rather than
 * writing off as expected churn.
 *
 * <p><b>What sub-grouping adds is a smaller blast radius.</b> The conflict is
 * caught per <i>sub-group</i> in {@link #runCompactionPass}, so it costs one
 * sub-group's work rather than one whole partition's. Previously a single
 * unlucky delete landing anywhere in {@code users} discarded a rewrite of the
 * entire table; now the other sub-groups in that pass still commit and only
 * the conflicting file set waits.
 *
 * <p>Under sustained write volume against one partition a livelock is still
 * conceivable (conflict, re-plan, conflict...). Sub-grouping narrows it --
 * each attempt exposes a smaller file set for a shorter window, and partial
 * progress accumulates instead of being discarded -- but that is a narrowing,
 * not a proof. Not observed at this PoC's volume. Only a second concurrent
 * *compactor* on the same table would be a true, unresolvable conflict, and
 * nothing in this stack runs two.
 *
 * <p>Two lessons from this worth keeping, since the same trap is easy to fall
 * back into. First, a plausible story that matches the error message is not a
 * diagnosis; this one survived because it was never checked against the
 * validation code that produced it. Second, catching an exception and calling
 * it self-healing is how a deterministic failure gets to masquerade as a rare
 * one for a long time -- the pass log deliberately reports conflicts as counts
 * now, so "every sub-group conflicted, every pass" cannot look like success.
 *
 * <h2>Why sub-groups, not a faster algorithm</h2>
 * The question that drove this design was whether a 77M-row table could be
 * compacted in about a minute. It can't, and the reason is worth recording
 * because it rules out a whole family of tempting answers: a single-commit
 * rewrite of tens of millions of rows is bound by I/O and CPU throughput, not
 * by algorithmic complexity. Iceberg's own frameworks (Spark's {@code
 * rewrite_data_files}, Flink's {@code RewriteDataFiles}) are not faster
 * because they do something cleverer per row -- they are faster because they
 * run many workers over disjoint file subsets. There is no sequential
 * algorithm that turns ~10-25 minutes of unavoidable read+merge+write into
 * one minute.
 *
 * <p>So the deadline-versus-table-size tension is real, and the resolution is
 * to stop trying to fit the whole table into one commit. Compaction does not
 * have to be complete to be useful -- it has to be <i>incremental</i>, and
 * each increment has to fit in a checkpoint interval. That is what sub-groups
 * provide: bounded commit duration, bounded conflict blast radius, and
 * progress that accumulates across passes. A large partition is no longer
 * skipped for being large (the old {@code COMPACTION_MAX_ROWS_PER_GROUP}
 * behavior, which perversely meant the most fragmented partitions were the
 * ones never compacted); it is simply processed over more passes.
 *
 * <p>Two further scope reductions remain available and are complementary
 * rather than alternative, neither implemented here:
 * <ul>
 *   <li><b>{@code bucket(N, user_id)} partitioning for {@code users}.</b>
 *       Sub-grouping shrinks the commit within a partition; bucketing shrinks
 *       the partition itself, which also shrinks planning and lets different
 *       buckets be worked independently. Note {@code slot} was considered and
 *       rejected as an identity partition column -- it is unique per user, so
 *       identity-partitioning on it would produce one partition per row; any
 *       {@code users} partitioning has to be a hash-bucket transform. This is
 *       a physical layout change requiring a re-bootstrap, which is why it is
 *       sequenced after sub-grouping rather than instead of it. The reader
 *       side is already ready for it: {@link #compactSubGroup} never inverts a
 *       partition transform.
 *
 *       <p><b>One thing that must be fixed before this lands</b>, or it will
 *       resurrect deleted rows: {@link #runCompactionPass} builds its
 *       delete-file reference counts <i>per partition</i>, which is sound only
 *       while every delete file is partition-scoped. Iceberg routes an
 *       equality delete whose own spec is unpartitioned into {@code
 *       DeleteFileIndex}' <i>global</i> deletes, which apply to every
 *       partition. Bucketing {@code users} leaves exactly that behind:
 *       equality deletes written under today's unpartitioned spec become
 *       global, the per-partition count undercounts their true referents, and
 *       one partition's sub-group would retire a delete file that other
 *       partitions still need. Either count global deletes table-wide, or
 *       refuse to retire any delete file whose spec differs from the current
 *       one. (The same single-live-spec assumption is baked into the {@code
 *       StructLikeMap.create(table.spec().partitionType())} grouping.)
 *   <li><b>Branching (write-audit-publish).</b> Would not eliminate the
 *       conflict -- a fast-forward onto main still has to validate that
 *       nothing conflicting landed -- but could make a <i>retry</i> cheaper by
 *       separating the expensive read+merge+write from the cheap publish. The
 *       Iceberg Java API for branch creation and fast-forward, and in
 *       particular whether its failure mode really is cheap to detect and
 *       retry, has not been verified against 1.10.2; it should not be adopted
 *       on the assumption that it is.
 * </ul>
 *
 * <p>Memory, by contrast, is fully solved and no longer a scaling
 * consideration: {@link RollingFileWriter} streams rows straight into output
 * files, so peak memory is one output file's buffer regardless of partition or
 * sub-group size. An earlier version buffered a whole partition's merged rows
 * into a {@code List<Record>} and really did OOM on a live run (2GB heap, well
 * under the row-count cap that was supposed to prevent exactly that -- the
 * per-row cost of a buffered {@code Record} was far higher than the cap
 * assumed).
 */
public final class CompactTable {

    private static final long DEFAULT_TARGET_FILE_SIZE_BYTES = 512L * 1024 * 1024; // 512 MB, matches table DDL
    private static final long POLL_INTERVAL_MS = 2_000;

    /** Lower/upper edge of the "already correctly sized, leave it alone" band,
     * as a multiple of the target file size. Same values as Iceberg's own
     * bin-pack rewrite defaults ({@code min-file-size-bytes} = 0.75x,
     * {@code max-file-size-bytes} = 1.8x). A band is what lets this tool
     * recognise a file as done; without one it has no termination condition. */
    private static final double MIN_FILE_SIZE_RATIO = 0.75;
    private static final double MAX_FILE_SIZE_RATIO = 1.8;

    /** How many rows of the dirtiest-first ranking to print per pass. Capped
     * because {@code events}' candidates are (day x ecode) partitions and the
     * long-tail ecode count (ARCHITECTURE.md §2a) would otherwise put thousands
     * of lines per pass into {@code docker compose logs}. */
    private static final int DIRTINESS_LOG_LIMIT = 10;

    public static void main(String[] args) {
        String appKey = IcebergCatalogFactory.env("TENANT_APP_KEY", "hesabimstb");
        String tableName = IcebergCatalogFactory.env("COMPACT_TABLE_NAME", "installations");
        int checkpointIntervalSeconds = Integer.parseInt(IcebergCatalogFactory.env("CHECKPOINT_INTERVAL_SECONDS", "60"));
        int safetyMarginSeconds = Integer.parseInt(IcebergCatalogFactory.env("COMPACTION_SAFETY_MARGIN_SECONDS", "5"));
        int minInputFiles = Integer.parseInt(IcebergCatalogFactory.env("COMPACTION_MIN_INPUT_FILES", "10"));

        // Defaults to FALSE, i.e. the time-box is advisory and does not stop a
        // pass. This reverses the original default, on evidence rather than
        // taste. The time-box existed to keep a pass from overlapping the next
        // checkpoint, because overlapping was believed to cause the
        // ValidationException commit conflicts. That belief was wrong (see
        // "Commit-conflict risk" -- the conflicts were deterministic and are
        // now fixed by scoping the commit), and a live run with Flink actively
        // writing confirmed it: 0 conflicts across every pass. Meanwhile the
        // time-box was doing real harm -- with ~5M-row input files taking ~33s
        // each and a 55s window, exactly 2 sub-groups ran per pass while
        // ingestion added new files and new delete files faster than that,
        // so fragmentation grew monotonically. Enforcing a deadline whose
        // justification has been disproven, at the cost of never converging,
        // is the wrong trade. Set true to restore the old behavior.
        boolean enforceTimeBox = "true".equalsIgnoreCase(
                IcebergCatalogFactory.env("COMPACTION_ENFORCE_TIME_BOX", "false"));

        // Object-store reads genuinely fail mid-stream: a live run hit
        // "RuntimeIOException: ConnectionClosedException: Premature end of
        // Content-Length delimited message body (expected 149,438,431;
        // received 137,943,508)" reading a ~149MB data file from MinIO. That
        // is transient, not a data problem, but it previously cost the whole
        // pass. Retry is per SUB-GROUP, never per file: a failure mid-file
        // means rows from that file are already in the output, so the only
        // correct recovery is to discard the partial output and redo the whole
        // sub-group (compactSubGroup's abort() path makes that safe).
        int readRetryAttempts = Math.max(1, Integer.parseInt(
                IcebergCatalogFactory.env("COMPACTION_READ_RETRY_ATTEMPTS", "3")));

        // Sweep-only: skip the rewrite pass entirely and run nothing but
        // removeDanglingDeleteFiles(). This exists to COMPLEMENT Flink's
        // built-in maintenance framework rather than compete with it.
        //
        // Iceberg 1.11's Flink maintenance RewriteDataFiles does bin-packing
        // and delete application well, from pure SQL, inside the ingestion job
        // that is already running -- but it has no equivalent of Spark's
        // `remove-dangling-deletes`, confirmed by reading the Flink rewrite
        // path (RewriteDataFiles / DataFileRewritePlanner /
        // DataFileRewriteRunner / DataFileRewriteCommitter) at that tag. So a
        // Flink-compacted table still accumulates delete files that apply to
        // nothing: rewriting the data files retires their effect, but nothing
        // unlinks the now-dangling delete file from the metadata.
        //
        // That is exactly the one thing this tool already does, it is
        // metadata-only, and it needs neither Spark nor Flink. Running it in
        // this mode alongside Flink compaction gives the combination neither
        // framework offers on its own.
        boolean sweepOnly = "true".equalsIgnoreCase(
                IcebergCatalogFactory.env("COMPACTION_SWEEP_ONLY", "false"));

        // threshold (default) = queue every partition over the fragmentation
        //   bar and work through them worst-file-count first.
        // dirtiest = rank partitions by delete pressure and rewrite only the
        //   single worst one per pass, then re-rank. See runCompactionPass.
        String strategy = IcebergCatalogFactory.env("COMPACTION_STRATEGY", "threshold");
        boolean dirtiestFirst = "dirtiest".equalsIgnoreCase(strategy);
        if (!dirtiestFirst && !"threshold".equalsIgnoreCase(strategy)) {
            throw new IllegalArgumentException(
                    "COMPACTION_STRATEGY must be 'threshold' or 'dirtiest', got: " + strategy);
        }
        long targetFileSizeBytes = Long.parseLong(
                IcebergCatalogFactory.env("COMPACTION_TARGET_FILE_SIZE_BYTES", String.valueOf(DEFAULT_TARGET_FILE_SIZE_BYTES)));

        // How much INPUT goes into one independently-committed sub-group,
        // measured in bytes and defaulting to one target file's worth -- so a
        // sub-group's output is about one properly-sized file.
        //
        // This replaces COMPACTION_SUBGROUP_TARGET_ROWS, which was measured in
        // rows and was actively broken. Its 1,000,000-row default sat *below*
        // the size of a single real input file (~5M rows), so every sub-group
        // contained exactly one file, every rewrite was 1-in-1-out, and
        // compaction consolidated nothing at all while paying full rewrite
        // I/O -- confirmed on a live run, where output files stayed ~180MB
        // against a 512MB target and were therefore re-planned and rewritten
        // on every subsequent pass, forever. Rows were the wrong unit: the
        // goal is a well-sized output FILE, and only bytes express that.
        long subGroupTargetBytes = Long.parseLong(IcebergCatalogFactory.env(
                "COMPACTION_SUBGROUP_TARGET_BYTES", String.valueOf(targetFileSizeBytes)));

        // The acceptable-size band. A file is left alone if it has no deletes
        // and its size falls inside it; outside it, the file is either too
        // small (merge it with neighbours) or too big (split it). Ratios match
        // Iceberg's own bin-pack defaults (min-file-size-bytes = 0.75x,
        // max-file-size-bytes = 1.8x of target).
        //
        // Having a band at all is the other half of the fix above. The previous
        // guard was "skip only if at or above target", which no rewritten file
        // ever reached, so nothing was ever considered done and the tool could
        // not reach a steady state.
        long minFileSizeBytes = (long) (targetFileSizeBytes * MIN_FILE_SIZE_RATIO);
        long maxFileSizeBytes = (long) (targetFileSizeBytes * MAX_FILE_SIZE_RATIO);

        // Guard against the exact trap that produced the 1-in-1-out bug: if a
        // sub-group carries less input than the minimum acceptable file size,
        // its output is born below the band, so it is immediately a candidate
        // again and the tool rewrites it forever without converging. Clamp
        // rather than obey, and say so.
        if (subGroupTargetBytes < minFileSizeBytes) {
            log("COMPACTION_SUBGROUP_TARGET_BYTES=" + subGroupTargetBytes + " is below the minimum "
                    + "acceptable file size (" + minFileSizeBytes + " = " + MIN_FILE_SIZE_RATIO
                    + "x target) -- clamping to that, because a smaller sub-group produces output "
                    + "that is itself immediately undersized, which never converges");
            subGroupTargetBytes = minFileSizeBytes;
        }

        Catalog catalog = IcebergCatalogFactory.load();
        TableIdentifier id = TableIdentifier.of(Namespace.of(appKey), tableName);

        // Derived from the table's own properties, not hardcoded by table name:
        // users/installations set write.upsert.enabled=true (flink-sql/
        // 02_create_tables.sql); events never sets it (EnsureEventsTable.java).
        // This decides which of compactSubGroup's two read paths applies (see
        // that method) -- merge-on-read via GenericDeleteFilter for upsert
        // tables, direct raw-file reads for append-only ones.
        boolean appendOnly = !"true".equalsIgnoreCase(
                catalog.loadTable(id).properties().getOrDefault("write.upsert.enabled", "false"));

        log("watching " + id + " for new snapshots (checkpoint proxy) -- "
                + "append_only=" + appendOnly + ", checkpoint_interval=" + checkpointIntervalSeconds + "s, "
                + "safety_margin=" + safetyMarginSeconds + "s, min_input_files=" + minInputFiles
                + ", subgroup_target=" + humanBytes(subGroupTargetBytes)
                + ", leave_alone_band=" + humanBytes(minFileSizeBytes) + ".." + humanBytes(maxFileSizeBytes)
                + ", enforce_time_box=" + enforceTimeBox
                + ", read_retry_attempts=" + readRetryAttempts
                + ", strategy=" + (dirtiestFirst ? "dirtiest" : "threshold")
                + (sweepOnly ? " -- SWEEP-ONLY MODE: no data rewriting, only unlinking dangling "
                        + "delete files (compaction itself is expected to be done by Flink's "
                        + "maintenance framework, which has no equivalent of this sweep)" : ""));

        // One handle for the whole process, refreshed in place every poll --
        // NOT a fresh catalog.loadTable(id) every 2s (an earlier version of
        // this loop did that "for simplicity"). loadTable() re-resolves the
        // table from scratch each call, which re-triggers Iceberg's own
        // "Loading custom FileIO implementation" INFO log every single
        // poll -- harmless but noisy over a long-running daemon (see
        // simplelogger.properties, which also silences that logger directly
        // as a backstop). Table.refresh() re-fetches just the metadata
        // pointer without rebuilding FileIO, so steady-state polling is both
        // quieter and cheaper. If refresh() ever fails outright (e.g. the
        // table was dropped and recreated from under us -- BootstrapIceberg's
        // clearExistingData() does exactly this during a bootstrap rerun --
        // the old handle's underlying metadata location is simply gone), fall
        // back to a fresh loadTable() to pick up the new table identity
        // rather than looping on a broken handle forever.
        Table table = catalog.loadTable(id);
        Long lastSeenSnapshotId = null;
        while (true) {
            try {
                try {
                    table.refresh();
                } catch (RuntimeException refreshFailed) {
                    log(id + ": refresh() failed (table dropped/recreated since last poll?) -- "
                            + "reloading a fresh handle: " + refreshFailed);
                    table = catalog.loadTable(id);
                }
                Snapshot current = table.currentSnapshot();
                long currentId = current == null ? -1L : current.snapshotId();

                if (lastSeenSnapshotId == null) {
                    // Run a pass against whatever's already there on startup too,
                    // not just future commits. An earlier version of this loop
                    // treated the first-seen snapshot as a no-op baseline, to
                    // avoid racing whatever Flink last did before this process
                    // booted -- reasonable for continuous, always-on ingestion,
                    // but wrong for this PoC's actual replay-based ingestion:
                    // the CDC/events replays are finite (cover a fixed ~2h15m
                    // window, see ARCHITECTURE.md §6b), so once a replay finishes,
                    // NO further commits ever land, and "only react to the next
                    // commit" means existing fragmentation is never touched --
                    // exactly the symptom of "baseline snapshot=X -- waiting for
                    // the next commit" and then nothing, ever, that this was
                    // built to fix. Safe to compact on the very first observed
                    // snapshot regardless: if a real concurrent Flink commit
                    // *is* mid-flight, Iceberg's OCC retry handles the rare race
                    // (see this class's "Commit-conflict risk" doc) -- there's
                    // no actual correctness cost to not waiting.
                    log(id + ": starting snapshot=" + currentId
                            + " -- running an initial compaction pass against any existing fragmentation, "
                            + "then reacting to new commits from here");
                } else if (currentId != lastSeenSnapshotId) {
                    log(id + ": new snapshot detected (" + lastSeenSnapshotId + " -> " + currentId + ") -- starting compaction pass");
                } else {
                    sleep(POLL_INTERVAL_MS);
                    continue;
                }
                lastSeenSnapshotId = currentId;
                if (current == null) {
                    // Empty table (no snapshot at all) -- nothing to compact, and
                    // the pass below can't run anyway: it pins its scan and its
                    // commit validation to a specific snapshot id, which doesn't
                    // exist yet.
                    log(id + ": no snapshot yet -- nothing to compact");
                    sleep(POLL_INTERVAL_MS);
                    continue;
                }
                if (!sweepOnly) {
                    Instant deadline = Instant.now()
                            .plusSeconds(Math.max(1, checkpointIntervalSeconds - safetyMarginSeconds));
                    runCompactionPass(table, deadline, current.snapshotId(), current.sequenceNumber(),
                            minInputFiles, subGroupTargetBytes, minFileSizeBytes, maxFileSizeBytes,
                            targetFileSizeBytes, appendOnly, enforceTimeBox, readRetryAttempts,
                            dirtiestFirst);
                }

                // After the pass, not inside it: the sweep has to see this
                // pass's own commits, since those are what make delete files
                // dangling in the first place. Cheap (metadata only, no data
                // read) and idempotent, so it runs unconditionally rather than
                // only when something was committed -- it also has to clean up
                // delete files that earlier passes stranded.
                removeDanglingDeleteFiles(table);
            } catch (Throwable e) {
                // Throwable, not Exception: confirmed the hard way that a plain
                // `catch (Exception e)` here does NOT stop one bad partition from
                // killing the entire daemon -- a live run hit a real
                // NoClassDefFoundError (a missing transitive Hadoop jar, see
                // pom.xml) while rewriting one partition, which is a
                // java.lang.Error, not an Exception, so it went straight past
                // this catch and killed the process (`restart: unless-stopped`
                // then just crash-loops it against the same partition forever).
                // Any failure (planning error, commit conflict exhausting retries,
                // transient network blip against Polaris, or a hard Error like
                // that one) is logged and swallowed here instead -- this is a
                // daemon, and the next snapshot change will simply trigger
                // another pass. Never let one bad pass kill the watcher.
                log(id + ": compaction pass failed, will retry on next snapshot: " + e);
            }
            sleep(POLL_INTERVAL_MS);
        }
    }

    // -- One pass: plan, prioritize, rewrite until the deadline -----------------

    private static void runCompactionPass(Table table, Instant deadline, long plannedSnapshotId,
                                           long plannedSequenceNumber, int minInputFiles,
                                           long subGroupTargetBytes, long minFileSizeBytes,
                                           long maxFileSizeBytes, long targetFileSizeBytes,
                                           boolean appendOnly, boolean enforceTimeBox,
                                           int readRetryAttempts, boolean dirtiestFirst)
            throws IOException {
        // StructLikeMap, not a plain HashMap<StructLike, ...>: raw StructLike
        // implementations aren't guaranteed to have working equals()/hashCode()
        // across the different concrete classes Iceberg hands back (that's the
        // whole reason this wrapper exists in org.apache.iceberg.util) -- a
        // plain HashMap here would silently fail to group files that share the
        // same partition value, and every group would look like a single file.
        Map<StructLike, PartitionGroup> groups = StructLikeMap.create(table.spec().partitionType());
        // useSnapshot pins planning to exactly the snapshot this pass was
        // triggered by, which is the same snapshot every commit below validates
        // from. Without pinning, the scan would read whatever
        // currentSnapshot() happens to be at scan time, which can drift ahead
        // of plannedSnapshotId if a Flink checkpoint lands mid-planning -- and
        // then validateFromSnapshot would be scoped to a different snapshot
        // than the file set it is validating, which is exactly the kind of
        // inconsistency that produces confusing, hard-to-reproduce commit
        // failures.
        try (CloseableIterable<FileScanTask> tasks =
                     table.newScan().useSnapshot(plannedSnapshotId).planFiles()) {
            // Each task is retained, not just flattened into dataFiles/
            // deleteFiles, because task.deletes() is the only place the
            // per-data-file delete association exists -- see PartitionGroup's
            // doc and compactSubGroup().
            //
            // Safe to treat one task as one whole data file (no dedup needed,
            // no risk of reading the same file twice): planFiles() emits
            // exactly one BaseFileScanTask per live manifest entry, with
            // start()==0 and length()==the full file size. Split tasks
            // (BaseFileScanTask.SplitScanTask, covering a byte range) are
            // produced only by planTasks(), TableScanUtil.splitFiles(), or an
            // explicit task.split(size) -- none of which this tool calls.
            // Verified against Iceberg 1.10.2's BaseTableScan/SnapshotScan/
            // ManifestGroup/BaseContentScanTask source, not assumed.
            for (FileScanTask task : tasks) {
                if (!needsRewrite(task, minFileSizeBytes, maxFileSizeBytes)) {
                    continue;
                }
                StructLike partition = task.file().partition();
                PartitionGroup group = groups.computeIfAbsent(partition, PartitionGroup::new);
                group.tasks.add(task);
                group.dataFiles.add(task.file());
                group.deleteFiles.addAll(task.deletes());
            }
        }

        // Goal 4 filter: only groups that actually look fragmented are
        // candidates. Note every file counted here already failed
        // needsRewrite()'s band check, so these counts are of files that WANT
        // rewriting, not of all live files -- a fully converged partition
        // reaches this filter with an empty group and drops out.
        //   - Normal bar: file count at/above minInputFiles, OR carrying any
        //     deletes at all (equality/positional deletes slow every future
        //     merge-on-read scan regardless of file count).
        //   - Lower bar (>= 2 files, no minInputFiles gate) for events' CLOSED
        //     (non-current-day) partitions specifically: a closed partition
        //     will never receive another write, so there's no re-fragmentation
        //     risk from compacting it now however few files it has -- gating
        //     these on minInputFiles would leave low-traffic ecode partitions
        //     uncompacted indefinitely (see ARCHITECTURE.md §2a and this
        //     class's doc).
        PartitionSpec spec = table.spec();
        List<PartitionGroup> candidates = groups.values().stream()
                .filter(g -> {
                    if (appendOnly && !isCurrentUtcDayPartition(spec, g.partition)) {
                        return g.dataFiles.size() >= 2;
                    }
                    return g.dataFiles.size() >= minInputFiles || !g.deleteFiles.isEmpty();
                })
                .collect(Collectors.toList());

        if (candidates.isEmpty()) {
            // The band is now the usual reason, not minInputFiles -- a fully
            // converged table reaches here because every file is delete-free and
            // correctly sized, which is success, not a threshold being missed.
            log(table.name() + ": nothing to do this pass -- no partition has enough files "
                    + "needing rewrite (min_input_files=" + minInputFiles + ", leave-alone band "
                    + humanBytes(minFileSizeBytes) + ".." + humanBytes(maxFileSizeBytes) + ")");
            return;
        }

        if (dirtiestFirst) {
            // Dirtiest-first: order by delete pressure, not file count, and
            // handle only the single worst partition before re-planning.
            //
            // The distinction matters because file count and delete pressure are
            // different problems. A partition with 40 well-sized delete-free
            // files is fragmented but cheap to read; one with 3 files carrying
            // 500k equality-delete rows is the one making every query slow --
            // and files-desc ordering would service the first one first.
            //
            // Dirtiness is computed from the Iceberg scan directly rather than
            // by regex-ing partition values out of file paths: it is exact,
            // needs no assumption about how a partition is spelled in a path,
            // and works on an unpartitioned table (where there is no path
            // segment to parse and the whole table is one group).
            // Tie-breakers matter as much as the primary key here. On an
            // append-only table every partition scores 0.0, so without them the
            // "dirtiest" partition would be whichever StructLikeMap happened to
            // enumerate first -- quite possibly the current day, which the class
            // doc argues is the worst possible choice since the next checkpoint
            // re-fragments it. So: dirtiness desc, then current-day last, then
            // worst file count first, i.e. threshold mode's ordering as the
            // fallback once delete pressure can't distinguish anything.
            candidates.sort((a, b) -> {
                int byDirt = Double.compare(dirtiness(b), dirtiness(a));
                if (byDirt != 0) {
                    return byDirt;
                }
                boolean aToday = isCurrentUtcDayPartition(spec, a.partition);
                boolean bToday = isCurrentUtcDayPartition(spec, b.partition);
                if (aToday != bToday) {
                    return aToday ? 1 : -1;
                }
                return Integer.compare(b.dataFiles.size(), a.dataFiles.size());
            });

            log(table.name() + ": dirtiest-first ranking of " + candidates.size()
                    + " candidate partition(s), deadline in "
                    + Duration.between(Instant.now(), deadline).getSeconds() + "s --");
            // Capped: on `events` the candidates are (day x ecode) partitions and
            // the long-tail ecode count is exactly what ARCHITECTURE.md §2a warns
            // about, so an uncapped table would be thousands of lines per pass.
            int shown = Math.min(candidates.size(), DIRTINESS_LOG_LIMIT);
            for (int r = 0; r < shown; r++) {
                PartitionGroup g = candidates.get(r);
                log(String.format("    %2d. %-24s dirtiness=%8.2f%%  data_files=%-4d "
                                + "delete_files=%-4d data_rows=%-12d delete_rows=%d",
                        r + 1, describePartition(spec, g.partition), dirtiness(g) * 100,
                        g.dataFiles.size(), g.deleteFiles.size(), dataRows(g), deleteRows(g)));
            }
            if (candidates.size() > shown) {
                log("    ... and " + (candidates.size() - shown) + " more");
            }

            // Deliberately NOT trimmed to candidates.subList(0, 1).
            //
            // Stopping the pass after the top-ranked partition regardless of
            // outcome looks like the obvious reading of "clean the dirtiest",
            // and it deadlocks. On an append-only table a partition carrying an
            // unexpected delete file scores highest every single pass -- and is
            // exactly the partition the loop below refuses to touch. Trimmed to
            // one, the pass would then commit nothing, produce no snapshot, and
            // so never trigger another pass: the daemon idles forever with the
            // fragmentation untouched. The same stall occurs if the top
            // partition's sub-groups all conflict or all fail.
            //
            // Instead the loop walks the ranking in order and stops after the
            // first partition that actually *commits* something. That preserves
            // the intent (service the worst first, then re-rank from scratch
            // rather than acting on a ranking the commit just invalidated) while
            // guaranteeing forward progress.
            log(table.name() + ": will rewrite the highest-ranked partition that yields work, "
                    + "then re-rank from scratch");
        } else {
            // Goal 4 ordering: current-day partitions last (still actively
            // accumulating -- next checkpoint just re-fragments them regardless,
            // see class doc), then worst-fragmented (most files) first within
            // that -- this tool's own stand-in for
            // RewriteDataFiles.REWRITE_JOB_ORDER=files-desc (see class doc).
            candidates.sort((a, b) -> {
                boolean aToday = isCurrentUtcDayPartition(spec, a.partition);
                boolean bToday = isCurrentUtcDayPartition(spec, b.partition);
                if (aToday != bToday) {
                    return aToday ? 1 : -1;
                }
                return Integer.compare(b.dataFiles.size(), a.dataFiles.size());
            });

            log(table.name() + ": " + candidates.size() + " of " + groups.size()
                    + " partition(s) queued, deadline in "
                    + Duration.between(Instant.now(), deadline).getSeconds() + "s");
        }

        Instant passStart = Instant.now();
        int subGroupsCommitted = 0;
        int subGroupsConflicted = 0;
        int subGroupsFailed = 0;
        long rowsWritten = 0;
        boolean timeBoxed = false;

        outer:
        for (PartitionGroup group : candidates) {
            String partitionLabel = describePartition(table.spec(), group.partition);
            // Snapshot the counter so we can tell whether THIS partition
            // produced any committed work -- see the dirtiest-first stop below.
            int committedBeforeThisPartition = subGroupsCommitted;

            // Moved up from the old compactPartition(): decided once per
            // partition rather than re-checked per sub-group, since a
            // partition either has deletes or it doesn't.
            if (appendOnly && !group.deleteFiles.isEmpty()) {
                log("  " + table.name() + " / " + partitionLabel
                        + ": unexpected delete file(s) on an append-only table -- skipping this partition "
                        + "rather than risk an incorrect merge (see CompactTable's class doc)");
                continue;
            }

            // How many of THIS PARTITION's data files each delete file applies
            // to. A sub-group may only retire a delete file if it is rewriting
            // every one of them -- see compactSubGroup's "Which delete files
            // are safe to retire" section for why getting this wrong loses
            // data. Keyed by location() rather than by DeleteFile identity
            // because Iceberg's BaseFile overrides neither equals() nor
            // hashCode(), so a HashSet<DeleteFile> is an identity set, not a
            // value set.
            Map<String, Integer> deleteRefCounts = new HashMap<>();
            for (FileScanTask task : group.tasks) {
                for (DeleteFile delete : task.deletes()) {
                    deleteRefCounts.merge(delete.location(), 1, Integer::sum);
                }
            }

            if (dirtiestFirst) {
                // Order the FILES by delete pressure before bin-packing, so the
                // first sub-group committed is the one that removes the most
                // delete pressure. This is what makes the strategy meaningful on
                // an unpartitioned table: `users` has one partition group but 29
                // files, so ranking files gives the policy something to rank
                // where ranking partitions gives it a list of one.
                //
                // It also means an interrupted or time-boxed pass has done the
                // most valuable work rather than an arbitrary slice of it.
                group.tasks.sort((a, b) -> Double.compare(fileDirtiness(b), fileDirtiness(a)));
                int shownFiles = Math.min(group.tasks.size(), DIRTINESS_LOG_LIMIT);
                log("  " + table.name() + " / " + partitionLabel + ": dirtiest files first --");
                for (int r = 0; r < shownFiles; r++) {
                    FileScanTask t = group.tasks.get(r);
                    log(String.format("      %2d. dirtiness=%8.2f%%  rows=%-10d deletes=%-3d %s",
                            r + 1, fileDirtiness(t) * 100, t.file().recordCount(),
                            t.deletes().size(), shortName(t.file().location())));
                }
                if (group.tasks.size() > shownFiles) {
                    log("      ... and " + (group.tasks.size() - shownFiles) + " more");
                }
            }

            List<List<FileScanTask>> subGroups =
                    splitIntoSubGroups(group.tasks, subGroupTargetBytes, maxFileSizeBytes);
            long bytesBefore = group.dataFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum();
            if (subGroups.isEmpty()) {
                // Every candidate file here was a lone undersized file with
                // nothing to merge against, so rewriting any of them would
                // produce identical output. Nothing to do until a neighbour
                // shows up.
                log("  " + table.name() + " / " + partitionLabel + ": " + group.dataFiles.size()
                        + " file(s) below the target size but none can be usefully merged yet "
                        + "-- skipping (they pair up on a later pass)");
                continue;
            }
            log("  " + table.name() + " / " + partitionLabel + ": " + group.dataFiles.size()
                    + " data file(s), " + group.deleteFiles.size() + " delete file(s), "
                    + humanBytes(bytesBefore) + " -> " + subGroups.size()
                    + " independently-committed sub-group(s) of ~" + humanBytes(subGroupTargetBytes));

            for (int i = 0; i < subGroups.size(); i++) {
                // Only stops the pass when explicitly enabled. See
                // COMPACTION_ENFORCE_TIME_BOX in main() for why the default
                // flipped: the deadline's justification (avoid overlapping a
                // checkpoint, which was thought to cause commit conflicts) was
                // disproven, and enforcing it meant only ~2 sub-groups ran per
                // pass -- slower than ingestion added work, so the table never
                // converged.
                if (enforceTimeBox && Instant.now().isAfter(deadline)) {
                    timeBoxed = true;
                    log(table.name() + ": time-box reached mid-partition " + partitionLabel
                            + " (sub-group " + (i + 1) + "/" + subGroups.size() + ") -- stopping "
                            + "gracefully; everything not yet committed is simply re-planned on a "
                            + "future pass");
                    break outer;
                }
                // Retry loop is per sub-group, deliberately not per file: a
                // read that dies partway through a file has already streamed
                // some of that file's rows into the output, so re-reading just
                // that file would duplicate them. compactSubGroup() aborts and
                // deletes its partial output on failure, so restarting the
                // whole sub-group is the only clean recovery.
                for (int attempt = 1; ; attempt++) {
                    boolean retry = false;
                    try {
                        rowsWritten += compactSubGroup(table, group.partition, subGroups.get(i),
                                deleteRefCounts, plannedSnapshotId, plannedSequenceNumber,
                                targetFileSizeBytes, appendOnly, partitionLabel, i + 1,
                                subGroups.size());
                        subGroupsCommitted++;
                    } catch (UncheckedIOException | IOException ioFailed) {
                        // Transient object-store I/O failure -- retryable.
                        //
                        // UncheckedIOException, not Iceberg's narrower
                        // RuntimeIOException, on purpose: RuntimeIOException
                        // *extends* UncheckedIOException, so catching the JDK
                        // supertype covers the confirmed case (Parquet's
                        // FileIterator.advance() wraps a read IOException in
                        // RuntimeIOException, which is where a truncated MinIO
                        // body surfaces) AND the sibling wrappings thrown from
                        // other layers, which the narrower catch would have let
                        // kill the whole pass.
                        //
                        // Ordering relative to the conflict catch below doesn't
                        // matter -- these types are disjoint from
                        // ValidationException/CommitFailedException. What does
                        // matter is that CommitStateUnknownException is a plain
                        // RuntimeException caught by NEITHER branch, so it
                        // propagates untouched: retrying a commit whose outcome
                        // is unknown is exactly the wrong move.
                        boolean outOfTime = enforceTimeBox && Instant.now().isAfter(deadline);
                        if (attempt >= readRetryAttempts || outOfTime) {
                            // outOfTime is checked here, not just before the
                            // sub-group started: without it, an enforced
                            // time-box could still be overrun by up to
                            // readRetryAttempts x the sub-group duration,
                            // because nothing re-examined the deadline once
                            // retries began.
                            log("  " + table.name() + " / " + partitionLabel + ": sub-group "
                                    + (i + 1) + "/" + subGroups.size() + " failed " + attempt + "/"
                                    + readRetryAttempts + " read attempt(s)"
                                    + (outOfTime ? " and the time-box expired mid-retry" : "")
                                    + ", giving up on it this pass (it gets re-planned on a "
                                    + "later one): " + ioFailed);
                            subGroupsFailed++;
                        } else {
                            log("  " + table.name() + " / " + partitionLabel + ": sub-group "
                                    + (i + 1) + "/" + subGroups.size() + " read failed on attempt "
                                    + attempt + "/" + readRetryAttempts
                                    + ", retrying from scratch: " + ioFailed);
                            retry = true;
                        }
                    } catch (ValidationException | CommitFailedException conflict) {
                        // Per-sub-group, deliberately: this is the recovery
                        // property sub-grouping buys. Previously a conflict
                        // anywhere in a partition threw out that entire
                        // partition's work for the pass (and for `users`, that
                        // meant the entire table's). Now sub-groups already
                        // committed stay committed, later sub-groups still get
                        // their turn, and only the conflicting file set waits
                        // for a later pass, which re-plans from scratch and so
                        // picks up the delete file that caused the conflict.
                        //
                        // NOT retried in-loop: the conflicting delete file
                        // doesn't go away, so an immediate retry against the
                        // same planned file set would fail identically. Only
                        // re-planning fixes it.
                        //
                        // Both types are caught because they're siblings, not
                        // parent/child (both extend RuntimeException directly,
                        // confirmed against 1.10.2's api/.../exceptions/):
                        // ValidationException for "found new delete for
                        // replaced data file", CommitFailedException for an
                        // ordinary OCC compare-and-swap that exhausted
                        // Iceberg's internal retries.
                        log("  " + table.name() + " / " + partitionLabel + ": sub-group " + (i + 1)
                                + "/" + subGroups.size() + " conflicted with a concurrent commit, "
                                + "will retry on a future pass (other sub-groups unaffected): "
                                + conflict);
                        subGroupsConflicted++;
                    }
                    if (!retry) {
                        break;
                    }
                    sleep(1000L * attempt);
                }
            }

            if (dirtiestFirst && subGroupsCommitted > committedBeforeThisPartition) {
                // This partition yielded real work, so the ranking that chose it
                // is now stale -- every commit changes the delete/data balance.
                // Stop and re-rank rather than continuing down a list computed
                // against a table state that no longer exists.
                log(table.name() + ": " + partitionLabel + " rewritten -- ending the pass here to "
                        + "re-rank against the new table state (dirtiest-first)");
                break outer;
            }
        }

        // Doubles as the throughput measurement the redesign spec called out as
        // still missing: every number needed to size subGroupTargetBytes
        // against a real checkpoint interval is right here in the log, measured
        // on the actual read+merge+write path rather than extrapolated from
        // BootstrapIceberg's write-only rate.
        long elapsedMs = Math.max(1, Duration.between(passStart, Instant.now()).toMillis());
        String outcome;
        if (timeBoxed) {
            outcome = "time-boxed with work remaining";
        } else if (Instant.now().isAfter(deadline)) {
            // Only reachable with the time-box advisory (the default). Reported
            // rather than silently ignored, because it's the number to look at
            // if you're deciding whether to raise CHECKPOINT_INTERVAL_SECONDS
            // or turn COMPACTION_ENFORCE_TIME_BOX back on.
            outcome = "all candidates processed, overran the advisory deadline by "
                    + Duration.between(deadline, Instant.now()).getSeconds() + "s";
        } else {
            outcome = "all candidates processed within the deadline";
        }
        log(table.name() + ": compaction pass complete -- " + subGroupsCommitted
                + " sub-group(s) committed, " + subGroupsConflicted + " conflicted, "
                + subGroupsFailed + " failed, " + outcome
                + " -- " + rowsWritten + " rows in " + (elapsedMs / 1000.0) + "s ("
                + (rowsWritten * 1000 / elapsedMs) + " rows/sec)");
        metric("pass",
                "table", table.name(),
                "strategy", dirtiestFirst ? "dirtiest" : "threshold",
                "candidates", candidates.size(),
                "partitions_total", groups.size(),
                "committed", subGroupsCommitted,
                "conflicted", subGroupsConflicted,
                "failed", subGroupsFailed,
                "time_boxed", timeBoxed,
                "rows", rowsWritten,
                "duration_ms", elapsedMs,
                "rows_per_sec", rowsWritten * 1000 / elapsedMs);
    }

    // -- Sweep: unlink delete files that no longer apply to anything -----------

    /**
     * Finds delete files that are still live in the table but apply to no data
     * file, and unlinks them in one metadata-only commit. Runs after every pass.
     *
     * <h3>Why this is necessary and not merely tidy</h3>
     * {@link #compactSubGroup}'s reference-counting rule retires a delete file
     * only when a single commit rewrites <i>all</i> of its referents. That rule
     * is correct, but on an unpartitioned table it almost never fires, and a
     * live run made that concrete: every log line read {@code 0 delete file(s)
     * retired, N still referenced elsewhere}. An equality delete written at
     * sequence N applies to every data file with a lower sequence number -- on
     * {@code users} that was ~20 files, while a sub-group holds three or four.
     * So the counts never matched.
     *
     * <p>Worse, the delete file didn't become retirable later either. Once
     * compaction had eventually rewritten all 20 referents across several
     * sub-groups, the delete file applied to nothing -- which means it stopped
     * appearing in any scan task's {@code deletes()}, so the reference-counting
     * code could no longer even see it. It became permanently dangling: still
     * listed in metadata, still counted by {@code iceberg_metadata()}, applying
     * to nothing. Retirement was structurally unreachable for the common case.
     *
     * <p>This sweep closes that hole from the other direction: instead of asking
     * "did this commit consume the last referent", it asks "does this delete
     * file still have any referent at all". The two together cover both the
     * single-commit case and the across-many-commits case.
     *
     * <h3>Why it's safe, including against a concurrent writer</h3>
     * A dangling delete file can never become live again. An equality delete
     * applies only to data files with a <i>strictly lower</i> sequence number,
     * and a position delete only at {@code deleteSeq >= dataSeq} -- while every
     * newly written data file gets a <i>higher</i> sequence number than any
     * existing delete. So "applies to nothing" is a one-way door, and there is
     * no race where Flink lands a file that resurrects a swept delete.
     *
     * <p>The referenced set comes from {@code planFiles()}, which resolves
     * deletes through the same {@code DeleteFileIndex} every reader uses. If it
     * reports no data file referencing a delete file, no reader will apply it,
     * so unlinking it cannot change query results. That also makes this
     * <i>safer</i> than Iceberg's own {@code RemoveDanglingDeleteFiles} action,
     * which joins on spec id and partition and can therefore misjudge a global
     * (unpartitioned-spec) equality delete under partition evolution -- exactly
     * the hazard flagged against bucketing {@code users}.
     *
     * <p><b>Two things this code must get right, both load-bearing:</b>
     * <ul>
     *   <li>The scan must be <b>unfiltered and pinned to the same snapshot</b>
     *       that was enumerated. Any predicate, partition pruning, or snapshot
     *       drift would leave some data files unplanned, their deletes would
     *       look unreferenced, and this would unlink delete files that are
     *       still needed -- silently resurrecting rows.
     *   <li>Delete files are identified with {@link DeleteFileSet}, not by
     *       location. Deletion vectors pack several logical deletes into one
     *       Puffin file, so keying on path would sweep a sibling DV that is
     *       still live.
     * </ul>
     *
     * <h3>What this deliberately does not do</h3>
     * It unlinks from the current branch's metadata; it does <b>not</b> delete
     * the files from storage. Older snapshots and any tags still reference them,
     * and time-travel readers need them -- reclaiming the bytes is snapshot
     * expiry's job. It also doesn't call {@code validateFromSnapshot}: with no
     * replaced data files, {@code BaseRewriteFiles.validate} skips
     * {@code validateNoNewDeletesForDataFiles} entirely, so scoping would be a
     * no-op. Concurrency safety comes instead from {@code
     * failMissingDeletePaths()}, which is why a concurrent sweep surfaces as a
     * {@code ValidationException} rather than corrupting anything.
     *
     * <p>Shape matches Iceberg's own {@code RemoveDanglingDeletesSparkAction}:
     * {@code newRewrite()} plus {@code deleteFile(DeleteFile)} per file, with no
     * data files involved at all. That is a legal {@code RewriteFiles} commit --
     * its only emptiness precondition is "deletes data files OR deletes delete
     * files".
     *
     * <p><b>Known cost, and where it stops scaling.</b> Deriving the referenced
     * set from {@code planFiles()} plans every data file in the snapshot.
     * Upstream's action deliberately avoids that, computing dangling deletes
     * from metadata tables and per-partition minimum data sequence numbers
     * instead. The trade taken here is deliberate: {@code planFiles()} is
     * metadata-only (no data is read), it's a few dozen files on these tables,
     * and it buys exact agreement with reader semantics -- including the global
     * unpartitioned-spec equality deletes the sequence-number shortcut gets
     * wrong. If this table ever reaches the point where planning is itself
     * expensive, switch to the sequence-number rule (dangling iff
     * {@code posSeq < minDataSeq} or {@code eqSeq <= minDataSeq} per partition)
     * and re-introduce the global-delete special case by hand.
     */
    private static void removeDanglingDeleteFiles(Table table) throws IOException {
        table.refresh();
        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) {
            return;
        }

        DeleteFileSet live = DeleteFileSet.create();
        for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
            // Plain iteration over a ManifestReader yields live entries only
            // (ADDED + EXISTING, never DELETED) -- ManifestReader.iterator()
            // delegates to liveEntries(). The DeleteFile objects it hands back
            // are full copies that preserve sequence numbers and partition
            // data, so they're usable directly in the commit below.
            try (CloseableIterable<DeleteFile> reader =
                         ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                for (DeleteFile deleteFile : reader) {
                    live.add(deleteFile);
                }
            }
        }
        if (live.isEmpty()) {
            return;
        }

        DeleteFileSet referenced = DeleteFileSet.create();
        try (CloseableIterable<FileScanTask> tasks =
                     table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (FileScanTask task : tasks) {
                for (DeleteFile deleteFile : task.deletes()) {
                    referenced.add(deleteFile);
                }
            }
        }

        List<DeleteFile> dangling = new ArrayList<>();
        long danglingRows = 0;
        for (DeleteFile deleteFile : live) {
            if (!referenced.contains(deleteFile)) {
                dangling.add(deleteFile);
                danglingRows += deleteFile.recordCount();
            }
        }

        if (dangling.isEmpty()) {
            log(table.name() + ": " + live.size() + " live delete file(s), all still referenced "
                    + "-- nothing to sweep");
            return;
        }

        RewriteFiles rewrite = table.newRewrite();
        for (DeleteFile deleteFile : dangling) {
            rewrite.deleteFile(deleteFile);
        }
        rewrite.set("netmera.compaction.sweep", "remove-dangling-deletes");
        try {
            rewrite.commit();
        } catch (ValidationException | CommitFailedException concurrent) {
            // failMissingDeletePaths(): a concurrent commit already removed one
            // of these. Nothing is wrong and nothing is lost -- the next pass
            // re-derives the dangling set from scratch.
            log(table.name() + ": dangling-delete sweep lost a race with a concurrent commit, "
                    + "will re-derive next pass: " + concurrent);
            return;
        }

        log(table.name() + ": swept " + dangling.size() + " dangling delete file(s) holding "
                + danglingRows + " delete row(s) -- they applied to no live data file. "
                + (live.size() - dangling.size()) + " delete file(s) still referenced. "
                + "Storage is reclaimed later by snapshot expiry, not here");
        metric("sweep",
                "table", table.name(),
                "delete_files_live", live.size(),
                "delete_files_swept", dangling.size(),
                "delete_rows_swept", danglingRows,
                "delete_files_still_referenced", live.size() - dangling.size());
    }

    // -- Dirtiness: how much delete pressure a partition is carrying ------------

    private static long dataRows(PartitionGroup group) {
        return group.dataFiles.stream().mapToLong(DataFile::recordCount).sum();
    }

    private static long deleteRows(PartitionGroup group) {
        return group.deleteFiles.stream().mapToLong(DeleteFile::recordCount).sum();
    }

    /**
     * Delete rows divided by data rows for one partition group -- the ranking
     * key for {@code COMPACTION_STRATEGY=dirtiest}.
     *
     * <p>This is a <b>priority heuristic, not a measurement</b>, and it's worth
     * being precise about why, because the number can exceed 1.0 and that isn't
     * a bug:
     * <ul>
     *   <li>An equality delete row is a <i>key</i>, not a row reference. The same
     *       key updated ten times contributes ten delete rows while suppressing
     *       one data row.
     *   <li>Delete rows may reference rows already physically gone, so they
     *       suppress nothing while still counting here.
     *   <li>Dangling delete files inflate it until the sweep unlinks them.
     * </ul>
     * All three biases point the same way -- overstating dirtiness -- and none
     * of them reorder partitions relative to each other in practice, which is
     * all the ranking needs. It is deliberately <i>not</i> used as a threshold
     * for any decision, only to sort.
     *
     * <p>Only counts files that passed {@link #needsRewrite}, so a converged
     * partition scores 0 and sorts last rather than being re-serviced.
     */
    /**
     * Delete rows applying to one data file, divided by that file's row count.
     *
     * <p>This is the granularity that makes dirtiest-first useful on an
     * <b>unpartitioned</b> table, which partition-level ranking cannot be:
     * {@code users} is a single partition group, so ranking partitions there
     * ranks a list of one. Ranking files gives 29 things to order instead.
     *
     * <p>It also discriminates in the right direction for free. An equality
     * delete applies only to data files with a lower sequence number, so
     * {@code task.deletes()} is naturally larger for older files -- meaning the
     * oldest files, which have accumulated the most delete pressure and cost
     * readers the most, sort first. No sequence-number arithmetic needed here;
     * Iceberg's scan planning has already done it.
     *
     * <p>Note a delete file's full record count is attributed to every file it
     * applies to, so the numerator over-counts in absolute terms. Harmless: the
     * over-count is identical across files that share a delete file, so it
     * cancels out of the comparison.
     */
    private static double fileDirtiness(FileScanTask task) {
        long rows = task.file().recordCount();
        long deletes = task.deletes().stream().mapToLong(DeleteFile::recordCount).sum();
        if (rows <= 0) {
            return deletes > 0 ? Double.MAX_VALUE : 0.0;
        }
        return (double) deletes / (double) rows;
    }

    private static double dirtiness(PartitionGroup group) {
        long data = dataRows(group);
        if (data <= 0) {
            // No data rows but delete files present: maximally dirty by
            // definition -- everything here is tombstone. Sorts first.
            return deleteRows(group) > 0 ? Double.MAX_VALUE : 0.0;
        }
        return (double) deleteRows(group) / (double) data;
    }

    /** True if {@code partition} is the current UTC calendar day, for any
     * {@code day()}-transform field in {@code spec} -- used only to
     * distinguish "closed" (safe to compact eagerly) from "still open, will
     * be re-fragmented anyway" partitions on append-only tables like {@code
     * events}. Identity-only tables (users/installations) have no day-
     * transform field, so this is always false for them -- harmless, they
     * just never hit the "closed partition" branch in the caller. */
    private static boolean isCurrentUtcDayPartition(PartitionSpec spec, StructLike partition) {
        long todayEpochDay = LocalDate.now(ZoneOffset.UTC).toEpochDay();
        for (int i = 0; i < spec.fields().size(); i++) {
            PartitionField field = spec.fields().get(i);
            if ("day".equals(field.transform().toString())) {
                Object value = partition.get(i, Object.class);
                if (value instanceof Integer && (Integer) value == todayEpochDay) {
                    return true;
                }
            }
        }
        return false;
    }

    // -- Splitting a partition into independently-committed sub-groups ----------

    /**
     * True if rewriting this one data file would accomplish anything. Three
     * reasons it might, and nothing else counts:
     * <ul>
     *   <li>it carries delete files -- rewriting applies them, physically
     *       removing the deleted rows and (once every referent is gone) letting
     *       the delete file itself be retired. True regardless of size;
     *   <li>it is <b>below</b> the band -- too small, so it should be merged
     *       with neighbours;
     *   <li>it is <b>above</b> the band -- too big, so it should be split (the
     *       rolling writer does that for free, rolling at target size).
     * </ul>
     *
     * <p>A file with no deletes whose size is inside the band is <i>done</i>,
     * and saying so is what gives this tool a termination condition. The
     * previous guard only skipped files at or above the target, which no
     * rewritten file ever reached: outputs landed ~180MB against a 512MB
     * target, so every file looked unfinished forever and each pass rewrote its
     * own previous output byte-for-byte. Anything that leaves "done" undefined
     * produces that treadmill.
     */
    private static boolean needsRewrite(FileScanTask task, long minFileSizeBytes, long maxFileSizeBytes) {
        if (!task.deletes().isEmpty()) {
            return true;
        }
        long size = task.file().fileSizeInBytes();
        return size < minFileSizeBytes || size > maxFileSizeBytes;
    }

    /**
     * Bin-packs {@code tasks} into sub-lists of roughly {@code
     * targetBytesPerSubGroup} of input each, one per intended {@code
     * RewriteFiles} commit -- so each sub-group's output is about one
     * correctly-sized file.
     *
     * <p><b>Bytes, not rows.</b> The unit matters, and getting it wrong is what
     * broke the previous version: sized by rows against a target below one
     * input file's row count, every sub-group held exactly one file, so every
     * commit was 1-in-1-out and consolidated nothing while paying the full
     * rewrite cost. The objective here is a well-sized output *file*, and only
     * bytes express that. Input bytes over-estimate output bytes, since deletes
     * remove rows -- which protects the <i>upper</i> edge of the band but not
     * the lower one: a sub-group whose deletes remove more than {@code
     * 1 - MIN_FILE_SIZE_RATIO} of its rows produces output born below the band,
     * so the pass pays full rewrite I/O and the result is a candidate again.
     * It still terminates (the output becomes a lone undersized delete-free
     * file, which is then dropped rather than rewritten), but on a table with
     * heavy delete churn it's worth setting {@code
     * COMPACTION_SUBGROUP_TARGET_BYTES} to a small multiple of the target so
     * each sub-group yields several in-band files and amortizes its one
     * undersized remainder. The trailing partial bin is below the band
     * essentially always, for the same reason.
     *
     * <p>Degenerate single-file sub-groups are dropped rather than committed. A
     * lone undersized file has nothing to merge with, so rewriting it would
     * produce an identically undersized file -- pure I/O for no change, which
     * is exactly the loop this method used to feed. It simply waits for a
     * neighbour to appear on a later pass. A lone file is still kept when
     * rewriting it genuinely does something: it has deletes to apply, or it is
     * oversized and will be split.
     */
    private static List<List<FileScanTask>> splitIntoSubGroups(List<FileScanTask> tasks,
                                                               long targetBytesPerSubGroup,
                                                               long maxFileSizeBytes) {
        List<List<FileScanTask>> packed = new ArrayList<>();
        List<FileScanTask> current = new ArrayList<>();
        long currentBytes = 0;
        for (FileScanTask task : tasks) {
            long size = task.file().fileSizeInBytes();
            // Close the current bin BEFORE adding a file that already fills one
            // on its own. Without this, an oversized file (admitted by
            // needsRewrite for being above the band, and potentially many GB)
            // gets appended to a bin that's already near target, producing one
            // enormous commit -- which defeats the bounded-commit-duration
            // property that is the entire reason sub-groups exist.
            if (!current.isEmpty() && size >= targetBytesPerSubGroup) {
                packed.add(current);
                current = new ArrayList<>();
                currentBytes = 0;
            }
            current.add(task);
            currentBytes += size;
            if (currentBytes >= targetBytesPerSubGroup) {
                packed.add(current);
                current = new ArrayList<>();
                currentBytes = 0;
            }
        }
        if (!current.isEmpty()) {
            packed.add(current);
        }

        List<List<FileScanTask>> useful = new ArrayList<>();
        for (List<FileScanTask> subGroup : packed) {
            if (subGroup.size() == 1) {
                FileScanTask only = subGroup.get(0);
                boolean worthIt = !only.deletes().isEmpty()
                        || only.file().fileSizeInBytes() > maxFileSizeBytes;
                if (!worthIt) {
                    continue;
                }
            }
            useful.add(subGroup);
        }
        return useful;
    }

    // -- One unit of work: rewrite one sub-group's files in one commit ----------

    /**
     * Rewrites one sub-group's data files (and drops the delete files that
     * applied to them) in a single atomic {@code RewriteFiles} commit, and
     * returns the number of rows written.
     *
     * <h3>How rows are read</h3>
     * Two strategies, chosen by {@code appendOnly} (derived once in {@link
     * #main} from the table's own {@code write.upsert.enabled} property):
     * <ul>
     *   <li><b>Append-only ({@code appendOnly=true}, events):</b> no deletes
     *       are ever expected (see class doc), so {@link
     *       #readDataFileStreaming} reads each data file directly via the
     *       low-level Parquet reader. The caller has already refused to touch
     *       an append-only partition that unexpectedly carries deletes.
     *   <li><b>Merge-on-read ({@code appendOnly=false}, users/installations):</b>
     *       one {@link GenericDeleteFilter} per {@link FileScanTask}. This
     *       replaced an {@code IcebergGenerics.read(table).where(filter)} call
     *       that reconstructed a row predicate from the partition value, and
     *       the replacement is not cosmetic -- it fixes a real structural
     *       limitation. That predicate could only be derived for <b>identity</b>
     *       partition transforms, because a transform has to be inverted
     *       ({@code partition value -> col = value}) for the trick to work at
     *       all. A {@code bucket(N, col)} value is a hash and simply is not
     *       invertible, so the old path could never have compacted a
     *       bucket-partitioned table -- the exact partitioning change {@code
     *       users} most wants. {@code GenericDeleteFilter} works at the file
     *       level instead of the row-predicate level: it takes one {@code
     *       FileScanTask} and applies precisely that file's own {@code
     *       task.deletes()}, so no transform ever needs inverting and any
     *       partition spec works unchanged.
     * </ul>
     *
     * <h3>Why the schema projection below is conditional</h3>
     * {@code DeleteFilter.requiredSchema()} can be <i>wider</i> than the
     * schema we asked for, because the filter may need columns purely to match
     * deletes against. Reading at {@code requiredSchema()} is mandatory (the
     * filter reads those columns off each record), but writing at it would be
     * wrong -- {@link RollingFileWriter} writes at {@code table.schema()}, and
     * handing it records with an extra trailing field would not match.
     *
     * <p>Passing {@code table.schema()} as the requested schema bounds how
     * much wider it can get, which is worth knowing precisely (confirmed
     * against 1.10.2's {@code DeleteFilter.fileProjection()}): equality
     * deletes only ever require real table columns, which {@code
     * table.schema()} already contains, so they add nothing. The one possible
     * addition is a trailing {@code _pos} ({@code
     * MetadataColumns.ROW_POSITION}) column, and only when the file actually
     * carries <i>position</i> deletes. So the common case for Flink's
     * equality-delete upserts is {@code requiredSchema() == table.schema()}
     * and no projection is needed at all -- hence the {@code sameSchema()}
     * check rather than an unconditional per-row rebuild of every record.
     * {@code _pos} itself is synthesized by the reader, not read from the
     * file: {@code GenericParquetReaders}' two-arg {@code buildReader} routes
     * every field through {@code
     * ParquetValueReaders.replaceWithMetadataReader}, which maps ROW_POSITION
     * to a real position reader (verified in 1.10.2 source -- the two-arg and
     * three-arg overloads differ only in an identity-partition constants map,
     * which this tool does not need since Iceberg writes partition columns
     * into the data files).
     *
     * <h3>Which delete files are safe to retire (this is the subtle part)</h3>
     * The obvious move -- hand every delete file this sub-group saw to {@code
     * RewriteFiles} as replaced, since the rows written out are already the
     * post-delete view -- is <b>wrong, and silently loses data</b>. An equality
     * delete file applies to <i>every</i> data file in its partition with a
     * lower data sequence number, so the same {@code DeleteFile} appears in
     * {@code task.deletes()} for many tasks and therefore lands in several
     * different sub-groups. Retiring it while committing sub-group 1 removes it
     * from the table while the data files in sub-groups 2..n are still live and
     * still need it: either the next commit fails with {@code Missing required
     * files to delete}, or -- worse, and silently -- the rows that delete file
     * was suppressing come back from the dead.
     *
     * <p>This was correct in the previous per-partition design only because a
     * partition's entire file set was replaced in one commit, which made every
     * one of its delete files dangling by construction. Sub-grouping breaks
     * that invariant, so it has to be re-established explicitly: {@code
     * deleteRefCounts} carries how many of the partition's data files each
     * delete file applies to, and a delete file is retired only when this
     * sub-group is rewriting <i>all</i> of them. Anything else is left live and
     * simply reconsidered on a later pass.
     *
     * <p>Do delete files then live forever? No -- and the reason is a property
     * worth stating precisely, because "the count keeps going up" makes it look
     * otherwise. An equality delete file with sequence number N applies only to
     * data files with a <i>lower</i> data sequence number. Every new file
     * written after it -- by Flink, or by this tool -- has a higher one. So
     * <b>a delete file's referent set can only ever shrink; new writes never
     * add to it.</b> Each rewrite of one of its referents removes one, and once
     * the set is empty the delete file is dangling and gets retired here.
     * Termination is guaranteed per delete file regardless of how much new data
     * arrives.
     *
     * <p>What is <i>not</i> guaranteed is that the total count stays small.
     * That reaches a steady state only if this tool retires delete files at
     * least as fast as ingestion creates them; otherwise the total grows
     * without bound even though each individual file is still on its way out.
     * A live run made this concrete: with the time-box enforced, ~2 sub-groups
     * committed per pass while each checkpoint added two delete files, so the
     * count climbed monotonically. That is a throughput problem, not a
     * correctness or convergence one, and the levers are
     * {@code COMPACTION_ENFORCE_TIME_BOX} (see goal 3) and parallelism.
     *
     * <p>Retiring a delete file here unlinks it from the table. The physical
     * bytes are reclaimed later, by snapshot expiry, once no retained snapshot
     * still references it -- see {@code SNAPSHOT_EXPIRE_AFTER_HOURS}. Note that
     * sub-grouping produces one snapshot per sub-group rather than one per
     * partition, so snapshot expiry matters considerably more than it used to.
     *
     * <h3>Why the commit is scoped to the planned snapshot</h3>
     * {@code validateFromSnapshot(plannedSnapshotId)} is not optional. Iceberg
     * documents that without it, "all ancestor snapshots through the table's
     * initial snapshot are validated" -- and {@code
     * MergingSnapshotProducer.validateNoNewDeletesForDataFiles} then runs with
     * a starting sequence number of 0, which disables its sequence-number
     * filtering entirely. Every equality delete ever written for the partition
     * becomes a candidate "new" delete, so the commit fails with {@code Cannot
     * commit, found new delete for replaced data file} <i>deterministically</i>
     * -- on the first attempt, on a quiet table, with no concurrent writer
     * anywhere. Verified by reading the 1.10.2 source, and it means a bare
     * {@code table.newRewrite()} can never compact a table that has any
     * equality deletes, which is precisely the merge-on-read case this tool
     * exists for.
     *
     * <p>{@code dataSequenceNumber(plannedSequenceNumber)} stamps the new data
     * files with the sequence number the rewrite was planned at, which is what
     * makes the whole thing sound. Pre-existing deletes have sequence numbers
     * at or below it, so they do not apply to the new files (correct -- they
     * were already applied when the rows were written). A delete landing
     * <i>concurrently</i> gets a higher sequence number, so it still applies to
     * the new files and is not silently lost. This pair --
     * {@code validateFromSnapshot} + {@code dataSequenceNumber} -- is exactly
     * what Iceberg's own {@code RewriteDataFilesCommitManager} does, and
     * {@code REWRITE_DATA_FILES}' {@code use-starting-sequence-number} defaults
     * to true there for the same reason.
     *
     * <p>Rows stream straight into {@link RollingFileWriter} and are never
     * buffered, so memory does not scale with sub-group size -- see that
     * class's doc for the {@code OutOfMemoryError} that motivated it.
     */
    private static long compactSubGroup(Table table, StructLike partition, List<FileScanTask> subGroup,
                                        Map<String, Integer> deleteRefCounts, long plannedSnapshotId,
                                        long plannedSequenceNumber, long targetFileSizeBytes,
                                        boolean appendOnly, String partitionLabel,
                                        int subGroupNumber, int subGroupCount)
            throws IOException {
        Set<DataFile> oldDataFiles = new HashSet<>();
        Map<String, DeleteFile> deletesSeen = new HashMap<>();
        Map<String, Integer> localRefCounts = new HashMap<>();
        for (FileScanTask task : subGroup) {
            oldDataFiles.add(task.file());
            for (DeleteFile delete : task.deletes()) {
                deletesSeen.put(delete.location(), delete);
                localRefCounts.merge(delete.location(), 1, Integer::sum);
            }
        }

        // Retire only those delete files whose every referent in this partition
        // is inside this sub-group -- see "Which delete files are safe to
        // retire" above.
        Set<DeleteFile> retiredDeleteFiles = new HashSet<>();
        int retainedDeleteFiles = 0;
        for (Map.Entry<String, Integer> entry : localRefCounts.entrySet()) {
            Integer partitionWide = deleteRefCounts.get(entry.getKey());
            if (partitionWide != null && partitionWide.equals(entry.getValue())) {
                retiredDeleteFiles.add(deletesSeen.get(entry.getKey()));
            } else {
                retainedDeleteFiles++;
            }
        }
        long bytesBefore = oldDataFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum();

        boolean partitioned = partition.size() > 0;
        RollingFileWriter rollingWriter = new RollingFileWriter(table, partitioned, targetFileSizeBytes);
        FileIO io = table.io();
        Schema tableSchema = table.schema();
        long rowsWritten = 0;
        Instant started = Instant.now();

        List<DataFile> newFiles;
        try {
            for (FileScanTask task : subGroup) {
                if (appendOnly) {
                    try (CloseableIterable<Record> reader = readDataFileStreaming(table, task.file())) {
                        for (Record r : reader) {
                            rollingWriter.write(r);
                            rowsWritten++;
                        }
                    }
                } else {
                    GenericDeleteFilter deleteFilter =
                            new GenericDeleteFilter(io, task, tableSchema, tableSchema);
                    Schema readSchema = deleteFilter.requiredSchema();
                    boolean needsProjection = !readSchema.sameSchema(tableSchema);
                    InputFile inputFile = io.newInputFile(task.file().location());
                    try (CloseableIterable<Record> raw = Parquet.read(inputFile)
                            .project(readSchema)
                            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(readSchema, fileSchema))
                            .build();
                         CloseableIterable<Record> filtered = deleteFilter.filter(raw)) {
                        for (Record r : filtered) {
                            rollingWriter.write(needsProjection ? projectToTableSchema(tableSchema, r) : r);
                            rowsWritten++;
                        }
                    }
                }
            }
            newFiles = rollingWriter.close();
        } catch (IOException | RuntimeException | Error readFailed) {
            // Without this, a failure mid-read leaves the current Parquet
            // writer and its output stream open, and leaves every
            // already-rolled output file orphaned in object storage. main()
            // swallows Throwable and keeps polling, so those would accumulate
            // for the lifetime of the daemon.
            rollingWriter.abort();
            throw readFailed;
        }

        if (newFiles.isEmpty()) {
            // Every row in this sub-group was deleted (fully tombstoned) --
            // still commit the removal of the old data/delete files, just with
            // nothing to add back.
            log("  " + table.name() + " / " + partitionLabel + ": sub-group " + subGroupNumber + "/"
                    + subGroupCount + " is fully empty after applying deletes -- removing old files, adding none");
        }

        // Built with the per-file deleteFile/addFile methods rather than the
        // rewriteFiles(Set,Set,Set,Set) overload, which is @Deprecated since
        // 1.3.0 and slated for removal in 2.0.0. This is also the exact shape
        // RewriteDataFilesCommitManager uses.
        RewriteFiles rewrite = table.newRewrite()
                .validateFromSnapshot(plannedSnapshotId)
                .dataSequenceNumber(plannedSequenceNumber);
        for (DataFile old : oldDataFiles) {
            rewrite.deleteFile(old);
        }
        for (DeleteFile retired : retiredDeleteFiles) {
            rewrite.deleteFile(retired);
        }
        for (DataFile added : newFiles) {
            rewrite.addFile(added);
        }
        try {
            rewrite.commit();
        } catch (CommitStateUnknownException stateUnknown) {
            // MUST be caught before the RuntimeException branch below, and must
            // NOT clean anything up. This exception means the metadata write
            // may well have SUCCEEDED and only its confirmation was lost (a
            // network blip against Polaris is exactly the shape of it). If the
            // commit did land, the new data files are live, and deleting them
            // would leave the current snapshot pointing at files that no longer
            // exist -- silent, unrecoverable data loss, made worse by the fact
            // that main() logs and keeps polling. Iceberg's own
            // SnapshotProducer.commit() singles this exception out for the same
            // reason and explicitly refuses to delete files. Leaking a copy of
            // the output is the strictly better outcome; it can be reclaimed
            // later by an orphan-file sweep.
            throw stateUnknown;
        } catch (RuntimeException commitFailed) {
            // The new files were written before the commit was attempted, so a
            // definitively failed commit leaves them referenced by no snapshot.
            // Nothing else will ever clean them up (snapshot expiry only
            // reclaims files that were once reachable), and the caller treats a
            // conflict as routine and retries on a later pass -- so without
            // this, every conflicting pass would leak a full copy of its
            // compaction output.
            for (DataFile orphan : newFiles) {
                try {
                    io.deleteFile(orphan.location());
                } catch (RuntimeException cleanupFailed) {
                    log("  " + table.name() + " / " + partitionLabel + ": could not clean up orphaned "
                            + "file " + orphan.location() + " after a failed commit: " + cleanupFailed);
                }
            }
            throw commitFailed;
        }

        long elapsedMs = Math.max(1, Duration.between(started, Instant.now()).toMillis());
        log("  " + table.name() + " / " + partitionLabel + ": sub-group " + subGroupNumber + "/"
                + subGroupCount + " committed -- " + oldDataFiles.size() + " -> " + newFiles.size()
                + " data file(s), " + retiredDeleteFiles.size() + " delete file(s) retired, "
                + retainedDeleteFiles + " still referenced elsewhere, "
                + humanBytes(bytesBefore) + " in -> "
                // Output bytes, not just input. This is the number that decides
                // whether the whole sizing scheme works -- if committed output
                // lands below the leave-alone band, those files are candidates
                // again next pass and compaction never converges. Logging only
                // input bytes is why that took a live run to notice last time.
                + humanBytes(newFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum()) + " out, "
                + rowsWritten + " rows in " + (elapsedMs / 1000.0)
                + "s (" + (rowsWritten * 1000 / elapsedMs) + " rows/sec)");
        metric("subgroup",
                "table", table.name(),
                "partition", partitionLabel,
                "subgroup", subGroupNumber + "/" + subGroupCount,
                "files_in", oldDataFiles.size(),
                "files_out", newFiles.size(),
                "deletes_retired", retiredDeleteFiles.size(),
                "deletes_retained", retainedDeleteFiles,
                "bytes_in", bytesBefore,
                "bytes_out", newFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum(),
                "rows", rowsWritten,
                "duration_ms", elapsedMs,
                "rows_per_sec", rowsWritten * 1000 / elapsedMs);
        return rowsWritten;
    }

    /**
     * Narrows a record read at {@code DeleteFilter.requiredSchema()} back down
     * to the table schema, dropping whatever extra column(s) the filter needed
     * for its own matching (in practice just a trailing {@code _pos}; see
     * {@link #compactSubGroup}'s doc). Only called when the two schemas
     * actually differ.
     *
     * <p>Uses the same {@code GenericRecord.create(schema).copy(Map)} idiom
     * already proven in {@link BootstrapIceberg}'s document-cleaning methods,
     * rather than a new or unverified API.
     */
    private static Record projectToTableSchema(Schema tableSchema, Record wide) {
        Map<String, Object> fields = new HashMap<>();
        for (Types.NestedField col : tableSchema.columns()) {
            fields.put(col.name(), wide.getField(col.name()));
        }
        return GenericRecord.create(tableSchema).copy(fields);
    }

    // -- Partition-value helpers --------------------------------------------------

    /** Derives a {@link PartitionKey} for writing from a real row already
     * known to belong to the partition being rewritten -- {@link
     * PartitionKey#partition} applies the spec's actual transform function(s)
     * to the row's real source column value(s), so this works for any
     * transform (identity, {@code day()}, {@code bucket()}, etc.), unlike an
     * earlier version of this method that tried to reconstruct a key from an
     * already-transformed partition value directly (only valid for identity
     * transforms -- see {@link #compactSubGroup}'s call site comment). */
    private static PartitionKey partitionKeyFromRow(Table table, Record row) {
        PartitionKey key = new PartitionKey(table.spec(), table.schema());
        key.partition(row);
        return key;
    }

    /** Last path segment of a file location, for logs -- full S3 URIs make the
     * dirtiest-file ranking table unreadable. */
    private static String shortName(String location) {
        int slash = location.lastIndexOf('/');
        return slash >= 0 && slash < location.length() - 1 ? location.substring(slash + 1) : location;
    }

    private static String describePartition(PartitionSpec spec, StructLike partition) {
        if (spec.fields().isEmpty()) {
            return "<unpartitioned>";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < spec.fields().size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(spec.fields().get(i).name()).append("=").append(partition.get(i, Object.class));
        }
        return sb.toString();
    }

    // -- Streaming, size-based rolling data-file writer --------------------------

    /** Streams rows into one or more physical Parquet data files, rolling to
     * a new file once the current one's written length reaches {@code
     * targetFileSizeBytes} -- the standard rolling-writer pattern Iceberg's
     * own {@code BaseTaskWriter}/{@code RollingFileWriter} use internally,
     * hand-rolled here for the same reason the rest of this class is (see
     * class doc's "Why hand-rolled RewriteFiles" -- no Spark/Flink actions
     * runtime dependency). Replaces an earlier "collect every row into a
     * {@code List<Record>}, then divide evenly by a precomputed file count"
     * design -- see the class doc's "Why sub-groups, not a faster algorithm"
     * for why that OOM'd on a live run. At most one output file's worth of
     * rows is buffered in the underlying Parquet writer at a time, regardless
     * of how many rows the whole sub-group has.
     *
     * <p>The partition key (if any) is derived once, lazily, from the first
     * row this instance ever sees -- valid because every row passed to one
     * {@code RollingFileWriter} belongs to the same partition group by
     * construction (see {@link #compactSubGroup}'s call site), so any row,
     * not specifically a designated "first" one, produces the same key via
     * {@link #partitionKeyFromRow}. Every subsequent roll reuses that same
     * cached key -- no need to re-derive it per output file. */
    private static final class RollingFileWriter {
        private final Table table;
        private final boolean partitioned;
        private final long targetFileSizeBytes;
        private final List<DataFile> completed = new ArrayList<>();
        private PartitionKey partitionKey;
        private DataWriter<Record> current;

        RollingFileWriter(Table table, boolean partitioned, long targetFileSizeBytes) {
            this.table = table;
            this.partitioned = partitioned;
            this.targetFileSizeBytes = targetFileSizeBytes;
        }

        void write(Record row) throws IOException {
            if (current == null) {
                if (partitioned && partitionKey == null) {
                    partitionKey = partitionKeyFromRow(table, row);
                }
                current = openWriter();
            }
            current.write(row);
            if (current.length() >= targetFileSizeBytes) {
                roll();
            }
        }

        private DataWriter<Record> openWriter() throws IOException {
            String filename = FileFormat.PARQUET.addExtension(UUID.randomUUID().toString());
            String location = partitionKey != null
                    ? table.locationProvider().newDataLocation(table.spec(), partitionKey, filename)
                    : table.locationProvider().newDataLocation(filename);
            OutputFile outputFile = table.io().newOutputFile(location);

            Parquet.DataWriteBuilder builder = Parquet.writeData(outputFile)
                    .schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(table.spec());
            if (partitionKey != null) {
                builder = builder.withPartition(partitionKey);
            }
            return builder.build();
        }

        private void roll() throws IOException {
            current.close();
            completed.add(current.toDataFile());
            current = null;
        }

        /** Closes whatever writer is still open (if any row was ever written
         * to it) and returns every completed {@link DataFile}, in the order
         * produced. Safe to call having written zero rows total (an empty
         * partition after deletes are applied) -- returns an empty list. */
        List<DataFile> close() throws IOException {
            if (current != null) {
                roll();
            }
            return completed;
        }

        /** Failure counterpart to {@link #close}: closes the open writer and
         * deletes every file this instance has physically written, so an
         * abandoned rewrite leaves nothing behind in object storage. Every
         * step is individually best-effort -- this runs while another
         * exception is already propagating, so it must not throw a second one
         * and mask the first. */
        void abort() {
            if (current != null) {
                try {
                    current.close();
                    completed.add(current.toDataFile());
                } catch (IOException | RuntimeException ignored) {
                    // Nothing useful to do; fall through to deleting whatever
                    // did get recorded.
                } finally {
                    current = null;
                }
            }
            for (DataFile orphan : completed) {
                try {
                    table.io().deleteFile(orphan.location());
                } catch (RuntimeException ignored) {
                    // Best-effort: a leaked file is strictly better than
                    // losing the original exception.
                }
            }
            completed.clear();
        }
    }

    /** Streams every row of one live data file directly, with no delete
     * merging -- only correct for append-only tables (see {@link
     * #compactSubGroup}'s {@code appendOnly=true} branch and this class's
     * doc for why {@code events} qualifies). Returns the lazy {@link
     * CloseableIterable} itself rather than materializing it into a list --
     * the caller ({@link #compactSubGroup}) streams straight into a {@link
     * RollingFileWriter}, so nothing here needs to hold a whole file's rows
     * in memory either. {@code GenericParquetReaders} pairs with {@code
     * GenericParquetWriter}, both in {@code org.apache.iceberg.data.parquet}. */
    private static CloseableIterable<Record> readDataFileStreaming(Table table, DataFile file) throws IOException {
        InputFile inputFile = table.io().newInputFile(file.location());
        return Parquet.read(inputFile)
                .project(table.schema())
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(table.schema(), fileSchema))
                .build();
    }

    // -- Misc ---------------------------------------------------------------------

    private static String humanBytes(long bytes) {
        if (bytes < 1024) {
            return bytes + "B";
        }
        double kb = bytes / 1024.0;
        if (kb < 1024) {
            return String.format("%.1fKB", kb);
        }
        double mb = kb / 1024.0;
        if (mb < 1024) {
            return String.format("%.1fMB", mb);
        }
        return String.format("%.1fGB", mb / 1024.0);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final DateTimeFormatter LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private static void log(String msg) {
        System.out.println(LocalDateTime.now().format(LOG_TIME_FORMAT) + " [compact-table] " + msg);
    }

    /**
     * Emits one machine-parseable metrics line per unit of work, alongside the
     * human-readable log.
     *
     * <p>Format is a fixed prefix plus space-separated {@code key=value} pairs,
     * chosen so it can be consumed with nothing more than
     * {@code docker compose logs | grep compact-metrics} and a split -- no log
     * parser, no structured-logging dependency, and stable enough to plot
     * against over time. Values never contain spaces (partition labels have
     * theirs stripped) so a naive split on whitespace is always correct.
     *
     * <p>Deliberately separate from {@link #log}: the prose lines change freely
     * as the tool evolves, whereas anything grepping these keys would break, so
     * they're treated as an interface.
     */
    private static void metric(String event, Object... keyValuePairs) {
        StringBuilder sb = new StringBuilder();
        sb.append(LocalDateTime.now().format(LOG_TIME_FORMAT))
          .append(" [compact-metrics] event=").append(event);
        for (int i = 0; i + 1 < keyValuePairs.length; i += 2) {
            String value = String.valueOf(keyValuePairs[i + 1]).replace(' ', '_').replace('=', '-');
            sb.append(' ').append(keyValuePairs[i]).append('=').append(value);
        }
        System.out.println(sb);
    }

    /**
     * One partition's live data files + the delete files that apply to them.
     *
     * <p>{@link #tasks} is the authoritative form; {@link #dataFiles} and
     * {@link #deleteFiles} are flattened aggregate views kept only for the
     * threshold/sort/logging logic in {@link #runCompactionPass}, which needs
     * counts and total bytes but not per-file delete association.
     *
     * <p>Flattening alone was the previous shape, and it was <i>lossy in a way
     * that mattered</i>: a {@code Set<DeleteFile>} for the whole partition
     * cannot say which delete applies to which data file, so the only way to
     * get a correct merged row view from it was to re-derive a row predicate
     * from the partition value and re-scan through {@code IcebergGenerics}
     * (the old {@code partitionFilter()} path, now deleted -- see the class
     * doc's "How rows are read"). Each {@link FileScanTask} already carries
     * its own correctly-resolved {@code task.deletes()} straight out of
     * Iceberg's scan planning, so retaining the tasks keeps that association
     * for free and is what makes per-file, per-sub-group rewriting possible
     * at all.
     */
    private static final class PartitionGroup {
        final StructLike partition;
        final Set<DataFile> dataFiles = new HashSet<>();
        // DeleteFileSet, not HashSet: Iceberg's BaseFile overrides neither
        // equals() nor hashCode(), so a HashSet<DeleteFile> is an IDENTITY set.
        // That was tolerable while this was only used for size()/isEmpty(), but
        // deleteRows() now sums recordCount() over it as the dirtiest-first
        // ranking key -- and two distinct DeleteFile instances for the same
        // physical file would double-count and mis-rank. DeleteFileSet gives
        // value identity (location + content offset + size).
        final Set<DeleteFile> deleteFiles = DeleteFileSet.create();
        final List<FileScanTask> tasks = new ArrayList<>();

        PartitionGroup(StructLike partition) {
            this.partition = partition;
        }
    }
}
