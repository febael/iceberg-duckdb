package com.netmera.iceberg;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/**
 * One-off cold-start loader: real Mongo BSON dumps -&gt; Iceberg tables,
 * going through the same Polaris REST catalog Flink and DuckDB use. Java
 * replacement for the retired {@code scripts/bootstrap_iceberg.py} -- see
 * ARCHITECTURE.md §3 for why this moved off PyIceberg.
 *
 * <p>This is NOT the streaming path (that's Flink, see
 * ../flink-sql/04 and 05). This just gets the historical snapshot in place
 * once, so the CDC replay has something real to upsert against.
 *
 * <p>Cleaning rules applied here are the ones already specified in
 * ../../benchmark/SPEC.md §4.2 (reused, not redesigned):
 * <ul>
 *   <li>drop installations with no matching user_id
 *   <li>drop users with zero installations after the above (not applicable
 *       here -- SPEC.md's rule is about installations lacking a user, this
 *       loader mirrors the Python script's actual behavior, which never
 *       implemented the reverse "drop userless users" pass either)
 *   <li>quarantine (log, don't drop) documents with unexpected field shapes
 * </ul>
 *
 * <p>One behavioral improvement over the retired Python script: {@code cdt}/
 * {@code udt}/{@code source_captured_at} are written as real
 * timestamp-without-zone values (java.time.LocalDateTime, per Iceberg's
 * generic data-API convention), not ISO-8601 strings -- the Python script
 * converted BSON dates to strings via {@code to_iso()} before handing them
 * to PyArrow, which doesn't match the tables' actual {@code TIMESTAMP(3)}
 * column type (see flink-sql/02_create_tables.sql). That mismatch was never
 * actually exercised: every prior run failed earlier in the pipeline
 * (catalog/namespace bootstrap errors) before any row was ever appended.
 *
 * <p><b>Idempotent by replacement, not by skipping.</b> Every run clears any
 * existing rows for the two tables before loading (see {@link
 * #clearExistingData}), rather than appending on top of whatever is already
 * there. This was NOT the original behavior: earlier runs during this PoC's
 * build-out plain-appended every time, and because this tool was re-run
 * repeatedly across a long debugging session (compile errors, credential
 * fixes, SQL fixes, etc. -- none of them data problems, so nobody thought to
 * pass --skip-bootstrap), the real ~76M-row user dataset (benchmark/SPEC.md
 * §3) was silently re-appended on top of itself across multiple runs, with
 * no error raised anywhere (appends never
 * deduplicate by primary key -- that only happens for engine-side upserts,
 * e.g. Flink honoring `write.upsert.enabled`, which this raw AppendFiles
 * writer never goes through). Clearing first makes every run -- however
 * many times it's invoked -- leave the table in exactly the state this run's
 * source dump represents, matching this class's own "cold-start loader"
 * framing.
 *
 * <p><b>Chunked commits, not one per batch and not one for the whole table.</b>
 * The original design committed a new {@code AppendFiles} after every
 * 50,000-row batch -- for the real ~76M-row user collection
 * (benchmark/SPEC.md §3), that's roughly 1,520 separate REST-catalog
 * commits. Observed in practice: throughput visibly degrades the further the
 * load progresses (each commit gets slower as the table accumulates more
 * snapshots/manifest entries to build on), to the point of looking "stuck"
 * well before completion. The next design swung to the opposite extreme --
 * a single {@code AppendFiles} opened at the start, staging every batch's
 * data file without
 * committing, and one commit after the whole file was read -- which avoided
 * the slowdown but introduced a new failure mode: a real ~77M-row
 * installations load ran for 30+ minutes with nothing ever committed, then
 * failed on that one final commit with a REST {@code NotAuthorizedException}
 * (Polaris rejecting a bearer token/session that most likely outlived its
 * lifetime across that single uninterrupted run -- see {@link
 * #COMMIT_CHUNK_ROWS}). {@link #loadUsers} and {@link #loadInstallations} now
 * commit every {@link #COMMIT_CHUNK_ROWS} rows instead of either extreme:
 * ~16 commits per table for the real ~76M-row collections (negligible
 * metadata-slowdown risk vs. the old per-batch design's ~1,520), each
 * covering only a few tens of seconds of REST-session lifetime (vs. 30+
 * minutes for the whole-table design). Trade-off, reduced but not
 * eliminated: nothing in a still-open chunk is queryable until that chunk
 * commits, and a mid-chunk crash loses that chunk's progress (not the whole
 * table) -- acceptable given {@link #clearExistingData}'s replace-on-rerun
 * semantics already established above (a rerun starts clean regardless).
 *
 * <p><b>Clearing means drop+recreate, not a logical delete.</b> {@link
 * #clearExistingData} originally issued {@code
 * table.newDelete().deleteFromRowFilter(alwaysTrue()).commit()} -- a
 * metadata-only delete that drops data-file references but leaves the
 * table's full snapshot/{@code metadata-log}/{@code snapshot-log} history
 * intact and growing. Unlike {@code events} (see EnsureEventsTable.java),
 * {@code users}/{@code installations} were never given {@code
 * write.metadata.delete-after-commit.enabled}/{@code
 * write.metadata.previous-versions-max}, and nothing has ever called {@code
 * expireSnapshots()} on them, so every rerun across this PoC's long
 * debugging session piled another full snapshot history onto the last
 * one's, unbounded. That accumulated metadata.json is what eventually blew
 * the heap inside {@code RESTTableOperations.refresh()}: {@code
 * HTTPClient}/{@code EntityUtils.toString()} buffers the entire response
 * body into one contiguous {@code String} before Iceberg parses it, and
 * every commit calls {@code refresh()} at least once. The one-commit-per-
 * load change above stops *this run* from adding ~1,520 new snapshots on
 * top of the pile, but does nothing about the pile already there from past
 * runs -- so even the delete-commit this method used to issue could still
 * OOM on an already-bloated table, no matter how few commits happen from
 * here forward. {@code clearExistingData} now drops the table (its old
 * data/metadata files are orphaned in storage, not purged -- see that
 * method's comment for why) and recreates it from the schema/spec/
 * properties captured off the live {@link Table} handle -- the new table
 * starts with a single, tiny metadata.json and zero snapshot history no
 * matter how bloated the old one had gotten, and the capture step also
 * backfills the two metadata-bounding properties {@code events} already
 * had, so the bloat can't quietly recur even if a future change goes back
 * to per-batch commits.
 *
 * <p><b>Referential-integrity check uses a Bloom filter, not a {@code
 * Set<String>}.</b> {@link #loadInstallations} drops installations whose
 * {@code uid} has no matching user (SPEC.md §4.2), which originally meant
 * {@link #loadUsers} collected every user {@code _id} into a plain {@code
 * HashSet<String>} for {@link #loadInstallations} to check membership
 * against afterward. At the real ~76M-row scale (benchmark/SPEC.md §3),
 * that Set alone runs to roughly 10GB (a 24-char ObjectId hex string costs
 * ~70-90 bytes as a {@code String} object, plus another ~32-48 bytes of
 * {@code HashMap.Node} overhead per entry) -- with no per-batch commits
 * left to mask it (see the note above), this became the dominant memory
 * consumer, and eventually starved the heap out from under completely
 * unrelated, routine allocations (observed: an {@code OutOfMemoryError}
 * inside Parquet's own column-writer buffer growth, nothing to do with
 * Parquet itself). {@code users} and {@code installations} don't share any
 * small dense integer key that would let a {@code BitSet} substitute
 * cleanly here -- {@code installations} only ever carries the user's raw
 * ObjectId string ({@code uid}), never the {@code slot} field {@code
 * users} uses for its own bitmap-targeting index (confirmed against
 * ARCHITECTURE.md's field list) -- so membership testing on the actual key
 * is unavoidable. A {@code BloomFilter<CharSequence>} sized for {@link
 * #EXPECTED_USER_COUNT} at {@link #USER_ID_FILTER_FPP} false-positive
 * probability needs on the order of 150MB instead, at the cost of an
 * acceptable trade for a data-cleanliness heuristic: a small fraction of
 * installations that *should* be dropped as orphaned might slip through
 * undetected (never a false negative the other way -- an installation
 * belonging to a real user is never wrongly dropped).
 */
public final class BootstrapIceberg {

    /**
     * Commit a chunk every this many rows.
     *
     * <p>Both extremes were tried and both failed. Committing per 50,000-row
     * batch meant ~1,520 REST commits for the real ~76M-row collection, and
     * throughput visibly degraded as the table accumulated snapshots to build
     * on -- it looked "stuck" well before completion. Committing once at the
     * very end ran a ~77M-row installations load for 30+ minutes with nothing
     * committed, then died on the final commit with a REST
     * {@code NotAuthorizedException}: Polaris rejecting a bearer token that had
     * outlived its lifetime across one uninterrupted run.
     *
     * <p>5,000,000 gives ~16 commits per table -- far from the per-batch
     * design's ~1,520 -- while keeping any single REST session to low tens of
     * seconds, and bounds a mid-load failure to one chunk rather than the whole
     * table.
     *
     * <p><b>Memory is no longer coupled to this.</b> It used to be:
     * {@code BATCH_SIZE} (deleted) both buffered rows in memory and defined a
     * file, and was pinned equal to this constant. That made one number control
     * peak memory, output file size, and commit cadence at once -- and tuning it
     * for file size (50,000 -> 5,000,000) is what pinned the bootstrap at its
     * heap ceiling, burning ~42% of a core on GC. {@link
     * PartitionedRollingWriter} streams instead of buffering, so peak memory is
     * now one row-group buffer per open partition writer (~1-2 GiB total)
     * regardless of what this value is.
     *
     * <p><b>File size still is coupled to it, unavoidably, and that is why this
     * is 10M rather than 5M.</b> A chunk boundary force-rolls every open writer
     * (see {@link #commitChunk}), so a chunk produces at least one file per
     * partition and chunk size therefore sets a floor on file count. Letting
     * writers roll purely on bytes instead does NOT work here: {@code users} is
     * ~76M rows across 6 partitions, and a 512MB file holds ~12.8M rows, so each
     * partition fills exactly one file and nothing rolls until the very end.
     * Every intermediate commit would drain nothing, create an empty snapshot,
     * and leave the entire load uncommitted until row ~76M -- which is precisely
     * the single-commit-at-the-end shape that produced the {@code
     * NotAuthorizedException} above. For this table, 512MB files and incremental
     * commits are mutually exclusive; incremental commits win.
     *
     * <p>10,000,000 gives ~8 chunks per table: files land around 65MB
     * ({@code users}, 6 partitions) to 130MB ({@code installations}, ~9), each
     * REST session stays well inside the 30+ minutes that failed, and a crash
     * costs at most one chunk. Those files are below compaction's leave-alone
     * band on purpose -- consolidating them is exactly compaction's job, and the
     * original sin this loader had was 27,458 files of ~370KB, not files of
     * 65MB.
     */
    private static final long COMMIT_CHUNK_ROWS = 10_000_000L;

    /** Sized above the real ~76.2M user collection (benchmark/SPEC.md §3's
     * manifest.json row_count) for headroom -- see the class-level
     * "Bloom filter" note above for why this replaced a plain Set. */
    private static final long EXPECTED_USER_COUNT = 80_000_000L;
    private static final double USER_ID_FILTER_FPP = 0.001; // 0.1%

    public static void main(String[] args) throws Exception {
        // First thing, before any table is touched: `users` is partitioned by
        // slot % N and every row written below depends on N, so a missing or
        // bogus value must stop the run now rather than after ~45 minutes of
        // loading. Validated here rather than in a static initializer -- see
        // slotPartitionCount's declaration for the runtime failure that caused.
        slotPartitionCount = requiredSlotPartitionCount();

        String appKey = IcebergCatalogFactory.env("TENANT_APP_KEY", "hesabimstb");
        // Overridable (default unchanged) so a rehearsal/dry-run dataset --
        // see MakeRehearsalDataset.java -- can be pointed at without a code
        // change: set MONGO_DUMP_DIR to wherever the sampled user.bson.gz/
        // installation.bson.gz pair lives instead of the full dump.
        String dumpDir = IcebergCatalogFactory.env("MONGO_DUMP_DIR", "/data/mongo-dump/" + appKey);

        Catalog catalog = IcebergCatalogFactory.load();
        Namespace namespace = Namespace.of(appKey);
        ensureNamespace(catalog, namespace);

        TableIdentifier usersId = TableIdentifier.of(namespace, "users");
        TableIdentifier installationsId = TableIdentifier.of(namespace, "installations");
        Table usersTable = catalog.loadTable(usersId);
        Table installationsTable = catalog.loadTable(installationsId);

        usersTable = clearExistingData(catalog, usersId, usersTable, "users");
        installationsTable = clearExistingData(catalog, installationsId, installationsTable, "installations");

        log("Pass 1/2: streaming users from user.bson.gz");
        BloomFilter<CharSequence> userIds = BloomFilter.create(
                Funnels.unencodedCharsFunnel(), EXPECTED_USER_COUNT, USER_ID_FILTER_FPP);
        List<Map<String, String>> userQuarantine = new ArrayList<>();
        long usersWritten = loadUsers(usersTable, dumpDir + "/user.bson.gz", userIds, userQuarantine);
        log(String.format("users done: %d written, %d quarantined", usersWritten, userQuarantine.size()));

        log("Pass 2/2: streaming installations from installation.bson.gz");
        List<Map<String, String>> installationQuarantine = new ArrayList<>();
        long[] installStats = new long[2]; // [written, droppedOrphan]
        loadInstallations(installationsTable, dumpDir + "/installation.bson.gz", userIds, installationQuarantine, installStats);
        log(String.format("installations done: %d written, %d dropped (orphaned uid), %d quarantined",
                installStats[0], installStats[1], installationQuarantine.size()));

        writeReport(appKey, usersWritten, userQuarantine, installStats, installationQuarantine);
        log("Bootstrap complete: app_key=" + appKey
                + " users_quarantined=" + userQuarantine.size()
                + " installations_quarantined=" + installationQuarantine.size());
    }

    private static void ensureNamespace(Catalog catalog, Namespace namespace) {
        if (!(catalog instanceof SupportsNamespaces)) {
            return; // catalog doesn't model namespaces separately -- nothing to do
        }
        try {
            ((SupportsNamespaces) catalog).createNamespace(namespace);
            log("created namespace " + namespace);
        } catch (AlreadyExistsException e) {
            log("namespace " + namespace + " already exists (created by Flink's DDL run earlier) -- continuing");
        }
    }

    /**
     * Replaces {@code table} with a brand-new table of identical shape, so
     * this run starts from empty -- both zero rows AND zero snapshot
     * history -- regardless of how many times this tool has been run
     * before. See the class-level doc ("Clearing means drop+recreate") for
     * why a logical delete isn't good enough here: it wipes rows but leaves
     * the accumulated metadata.json bloat that caused the OOM in {@code
     * RESTTableOperations.refresh()}. Schema/spec/properties are captured
     * from {@code table} (the live handle, already loaded by the caller)
     * before dropping, so the recreated table matches whatever actually
     * created it (Flink's DDL, or {@link EnsureEventsTable}) rather than
     * re-declaring its shape a third time here.
     *
     * @return the freshly created {@link Table} handle -- callers must use
     *     this, not the {@code table} argument, for all subsequent writes:
     *     the original handle refers to a now-dropped table.
     */
    private static Table clearExistingData(Catalog catalog, TableIdentifier id, Table table, String label) {
        if (table.currentSnapshot() == null) {
            log(label + ": table is already empty -- nothing to clear");
            return table;
        }

        Map<String, String> properties = new HashMap<>(table.properties());
        // Backfill the metadata-bounding properties `events` already has
        // (EnsureEventsTable.java) -- users/installations never had them,
        // which is how this table's metadata.json bloated unbounded in the
        // first place. Only set if absent so an explicit existing value
        // (e.g. from Flink's DDL, if it's ever updated to set these) wins.
        properties.putIfAbsent("write.metadata.delete-after-commit.enabled", "true");
        properties.putIfAbsent("write.metadata.previous-versions-max", "20");

        // purge=false: only deregisters the table from the catalog, leaving its
        // old data/metadata files behind in MinIO as orphans. purge=true would
        // delete them too, but Polaris rejects that with a ForbiddenException
        // unless the server (or this catalog) has DROP_WITH_PURGE_ENABLED set,
        // which nothing in this stack currently turns on. Not worth wiring up
        // for a PoC: the orphaned files don't affect correctness (the
        // recreated table doesn't reference them), and `docker compose down
        // -v` already wipes the whole MinIO volume for a real clean slate.
        catalog.dropTable(id, false);
        Table fresh = catalog.createTable(id, table.schema(), table.spec(), properties);
        log(label + ": dropped and recreated (fresh metadata.json, snapshot history discarded)");
        return fresh;
    }

    // -- Pass 1: users --------------------------------------------------------

    private static long loadUsers(Table table, String path, BloomFilter<CharSequence> userIds,
                                   List<Map<String, String>> quarantine) throws IOException {
        long total = 0;
        long lastMillis = System.currentTimeMillis();
        GenericRecord base = GenericRecord.create(table.schema());
        // Chunked commits (every COMMIT_CHUNK_ROWS), not one for the whole
        // table -- see class-level "Chunked commits" note for why.
        AppendFiles append = table.newAppend();
        PartitionedRollingWriter writer = new PartitionedRollingWriter(table, "slot_bucket");

        try (FileInputStream fis = new FileInputStream(path);
             BsonUtil.BsonFileIterator docs = new BsonUtil.BsonFileIterator(fis)) {
            while (docs.hasNext()) {
                BsonDocument doc = docs.next();
                String id = BsonUtil.asString(doc.get("_id"));
                if (id != null) {
                    userIds.put(id);
                }
                Record row = cleanUserDoc(base, doc, quarantine);
                if (row == null) {
                    continue;
                }
                writer.write(row);
                total++;
                if (total % 1_000_000 == 0) {
                    long now = System.currentTimeMillis();
                    log(String.format("  ...%d users read+encoded (%.0fk rows/sec over the last 1M)"
                                    + " -- %d partition writer(s) open",
                            total, 1_000_000.0 / Math.max(1, now - lastMillis),
                            writer.openWriterCount()));
                    lastMillis = now;
                }
                if (total % COMMIT_CHUNK_ROWS == 0) {
                    append = commitChunk(table, append, writer, total, "users");
                }
            }
            for (DataFile file : writer.closeAll()) {
                append.appendFile(file);
            }
        } catch (IOException | RuntimeException | Error failure) {
            // Without this, a failure mid-load leaves every open Parquet writer
            // and its output stream dangling, and every file written so far
            // orphaned in object storage with no snapshot ever referencing it.
            writer.abort();
            throw failure;
        }
        log("committing final chunk (" + total + " users total)...");
        append.commit();
        return total;
    }

    private static Record cleanUserDoc(GenericRecord base, BsonDocument doc, List<Map<String, String>> quarantine) {
        try {
            BsonDocument prf = doc.containsKey("prf") && doc.get("prf").isDocument()
                    ? doc.getDocument("prf") : new BsonDocument();

            Map<String, Object> fields = new HashMap<>();
            fields.put("user_id", BsonUtil.asString(doc.get("_id")));
            fields.put("cdt", BsonUtil.asLocalDateTime(doc.get("cdt")));
            fields.put("udt", BsonUtil.asLocalDateTime(doc.get("udt")));
            Long slot = BsonUtil.asLong(doc.get("slot"));
            fields.put("slot", slot);
            // `users`' partition key: slot % N. MUST use the same N as
            // 04_cdc_ingest_users.sql, which run.py renders from the same
            // USERS_SLOT_PARTITION_COUNT env var this reads -- see slotBucket()'s
            // comment for what a mismatch would silently do.
            fields.put("slot_bucket", slotBucket(slot));
            fields.put("exid", BsonUtil.asString(doc.get("exid")));
            fields.put("ld", BsonUtil.asString(doc.get("ld")));
            fields.put("prf_rgn", BsonUtil.asString(prf.get("rgn")));
            fields.put("prf_po", BsonUtil.asString(prf.get("po")));
            fields.put("prf_pe", BsonUtil.asLong(prf.get("pe")));
            fields.put("prf_extra", BsonUtil.asJsonOrNull(prf));
            fields.put("email", BsonUtil.asString(doc.get("email")));
            fields.put("msisdn", BsonUtil.asString(doc.get("msisdn")));
            fields.put("wp_number", BsonUtil.asString(doc.get("wpNumber")));
            fields.put("source_captured_at", (LocalDateTime) null); // historical snapshot, no capturedAt
            return base.copy(fields);
        } catch (Exception e) {
            Map<String, String> q = new LinkedHashMap<>();
            q.put("_id", BsonUtil.asString(doc.get("_id")));
            q.put("reason", String.valueOf(e));
            quarantine.add(q);
            return null;
        }
    }

    /** Number of {@code users} partitions, from {@code USERS_SLOT_PARTITION_COUNT}.
     * Read once: it must not be able to change partway through a load. */
    // Assigned once from main(), NOT initialized here.
    //
    // It was `static final ... = requiredSlotPartitionCount()`, and that failed
    // at runtime with `ExceptionInInitializerError: NullPointerException:
    // formatter`. Static initializers run in TEXTUAL order, so this field's
    // initializer ran before LOG_TIME_FORMAT (declared ~300 lines further down)
    // had been assigned -- and requiredSlotPartitionCount() calls log(), which
    // reads that formatter. Compiles fine; a forward reference from a method
    // *body* is legal Java. It just observes a null.
    //
    // Two reasons the fix is "assign from main()" rather than "move
    // LOG_TIME_FORMAT above this line": that would leave the hazard one field
    // reorder away from returning, and a validation failure in a static
    // initializer surfaces as ExceptionInInitializerError, which buries the
    // actual "your env var is missing" message under a wrapper. Validating in
    // main() gives a readable failure.
    private static long slotPartitionCount;

    /**
     * Reads {@code USERS_SLOT_PARTITION_COUNT} with NO fallback, on purpose.
     *
     * <p>A default here is worse than useless -- it is actively dangerous. This
     * value has to match the one run.py renders into 04_cdc_ingest_users.sql, and
     * a silent fallback means an unset or misspelled variable produces a
     * <i>plausible</i> bucketing that differs from the CDC job's. The upsert key
     * is {@code (user_id, slot_bucket)}, so the cold-load row and its updates
     * would stop matching and the table would accumulate duplicate rows,
     * invisible in row counts. That exact hole existed for real: the variable was
     * missing from docker-compose.yml's bootstrap service, so the container never
     * received it and the two sides agreed only because both hardcoded the same
     * literal.
     */
    private static long requiredSlotPartitionCount() {
        String raw = System.getenv("USERS_SLOT_PARTITION_COUNT");
        if (raw == null || raw.trim().isEmpty()) {
            throw new IllegalStateException(
                    "USERS_SLOT_PARTITION_COUNT is not set. It is required, and deliberately has "
                            + "no default: `users` is PARTITIONED BY (slot_bucket) where "
                            + "slot_bucket = slot % N, and N must match what run.py renders into "
                            + "04_cdc_ingest_users.sql. Guessing it would silently duplicate rows "
                            + "instead of upserting them. Set it in poc/.env and make sure "
                            + "docker-compose.yml passes it to this service.");
        }
        long count = Long.parseLong(raw.trim());
        if (count <= 0) {
            throw new IllegalStateException(
                    "USERS_SLOT_PARTITION_COUNT must be positive, got: " + count);
        }
        log("users slot_bucket = slot % " + count + " (" + count + " partition(s))");
        return count;
    }

    /**
     * Maps a {@code slot} to its partition bucket, identically to
     * 04_cdc_ingest_users.sql's {@code CASE ... MOD(slot, N)}.
     *
     * <p>These two implementations must agree exactly, which is why they read
     * the same env var rather than each carrying a literal. If they disagreed, a
     * user's cold-load row would land in one bucket and its CDC updates in
     * another; since the upsert key is {@code (user_id, slot_bucket)}, the
     * updates would no longer match the original row and the table would
     * silently accumulate DUPLICATE rows instead of upserting them. That failure
     * is invisible in row counts until you go looking for it.
     *
     * <p>{@code -1} for a null slot mirrors the SQL's sentinel: {@code
     * slot_bucket} is part of the primary key, so Iceberg marks it required and
     * a null would fail the write outright. A distinct bucket keeps such rows
     * ingestable and findable rather than silently mixed into bucket 0.
     *
     * <p>{@code %} on two {@code long}s is exact, and needs no rounding decision
     * at all -- a real advantage over the range scheme this replaced, where the
     * answer depended on whether Flink's {@code /} yields a decimal and whether
     * {@code CAST ... AS INT} truncates or rounds.
     */
    private static Long slotBucket(Long slot) {
        // Negatives share the null sentinel so the two implementations are
        // identical by construction over the whole domain, not merely over the
        // values observed so far: both Java's % and SQL's MOD keep the dividend's
        // sign, so a negative slot would yield a negative bucket that collides
        // with the -1 sentinel. Slots are documented and measured as strictly
        // incremental and positive, so this branch should be unreachable; it
        // costs one comparison to make that assumption enforced rather than
        // assumed.
        // Long, not Integer: slot_bucket is declared BIGINT (Iceberg long)
        // because a 32-bit partition column inside the equality-delete key makes
        // the table unreadable by DuckDB -- see 02_create_tables.sql. Iceberg's
        // GenericRecord does no widening, so handing an Integer to a long column
        // would fail at write time.
        if (slot == null || slot < 0) {
            return -1L;
        }
        return slot % slotPartitionCount;
    }


    // -- Pass 2: installations --------------------------------------------------

    private static void loadInstallations(Table table, String path, BloomFilter<CharSequence> knownUserIds,
                                           List<Map<String, String>> quarantine, long[] stats) throws IOException {
        long total = 0;
        long droppedOrphan = 0;
        long lastMillis = System.currentTimeMillis();
        GenericRecord base = GenericRecord.create(table.schema());
        // Chunked commits (every COMMIT_CHUNK_ROWS), same as loadUsers() --
        // see this class's top-level "Chunked commits" note for why.
        AppendFiles append = table.newAppend();
        PartitionedRollingWriter writer = new PartitionedRollingWriter(table, "plt");

        try (FileInputStream fis = new FileInputStream(path);
             BsonUtil.BsonFileIterator docs = new BsonUtil.BsonFileIterator(fis)) {
            while (docs.hasNext()) {
                BsonDocument doc = docs.next();
                // referential integrity per benchmark/SPEC.md §4.2: drop installations
                // whose uid doesn't exist in the user collection (dumps were taken a
                // day apart, so this is expected, not exceptional). knownUserIds is a
                // BloomFilter (see class-level doc), so this can rarely, wrongly say
                // "known" for a truly orphaned uid (false positive) -- it will never
                // wrongly say "unknown" for a real user (no false negatives).
                String uid = BsonUtil.asString(doc.get("uid"));
                if (uid == null || !knownUserIds.mightContain(uid)) {
                    droppedOrphan++;
                    continue;
                }
                Record row = cleanInstallationDoc(base, doc, quarantine);
                if (row == null) {
                    continue;
                }
                writer.write(row);
                total++;
                if (total % 1_000_000 == 0) {
                    long now = System.currentTimeMillis();
                    log(String.format("  ...%d installations read+encoded "
                                    + "(%.0fk rows/sec over the last 1M) -- %d partition writer(s) open",
                            total, 1_000_000.0 / Math.max(1, now - lastMillis),
                            writer.openWriterCount()));
                    lastMillis = now;
                }
                if (total % COMMIT_CHUNK_ROWS == 0) {
                    append = commitChunk(table, append, writer, total, "installations");
                }
            }
            for (DataFile file : writer.closeAll()) {
                append.appendFile(file);
            }
        } catch (IOException | RuntimeException | Error failure) {
            writer.abort();
            throw failure;
        }
        log("committing final chunk (" + total + " installations total)...");
        append.commit();
        stats[0] = total;
        stats[1] = droppedOrphan;
    }

    private static Record cleanInstallationDoc(GenericRecord base, BsonDocument doc, List<Map<String, String>> quarantine) {
        try {
            BsonValue laRaw = doc.get("la");
            Long la = BsonUtil.asLong(laRaw);
            if (laRaw != null && !laRaw.isNull() && la == null) {
                log("installation " + BsonUtil.asString(doc.get("_id"))
                        + ": non-numeric `la` value " + laRaw + " -- see ARCHITECTURE.md §6");
            }

            Map<String, Object> fields = new HashMap<>();
            fields.put("iid", BsonUtil.asString(doc.get("_id")));
            fields.put("user_id", BsonUtil.asString(doc.get("uid")));
            fields.put("cdt", BsonUtil.asLocalDateTime(doc.get("cdt")));
            fields.put("udt", BsonUtil.asLocalDateTime(doc.get("udt")));
            fields.put("tkn", BsonUtil.asString(doc.get("tkn")));
            // asLong, not asInt: `plt` is declared BIGINT (Iceberg long) so the
            // table stays readable by DuckDB -- see 02_create_tables.sql's note
            // on this column. Iceberg's GenericRecord does no widening, so an
            // Integer here would fail at write time against a long column.
            fields.put("plt", BsonUtil.asLong(doc.get("plt")));
            fields.put("is_installed", BsonUtil.asBoolean(doc.get("isi")));
            fields.put("is_registered", BsonUtil.asBoolean(doc.get("isr")));
            fields.put("la", la);
            fields.put("dm", BsonUtil.asString(doc.get("dm")));
            fields.put("mnf", BsonUtil.asString(doc.get("mnf")));
            // fullDocument.op = carrier name, see ARCHITECTURE.md §6 gotcha --
            // NOT the CDC envelope's op field (that distinction doesn't apply
            // to this bootstrap pass, which reads plain snapshot docs, but the
            // field name collision risk is the same one flagged there).
            fields.put("carrier", BsonUtil.asString(doc.get("op")));
            fields.put("ov", BsonUtil.asString(doc.get("ov")));
            fields.put("av", BsonUtil.asString(doc.get("av")));
            fields.put("source_captured_at", (LocalDateTime) null);
            return base.copy(fields);
        } catch (Exception e) {
            Map<String, String> q = new LinkedHashMap<>();
            q.put("_id", BsonUtil.asString(doc.get("_id")));
            q.put("reason", String.valueOf(e));
            quarantine.add(q);
            return null;
        }
    }


    /**
     * Streams rows straight into Parquet files, one open writer per partition
     * value, rolling to a new file when the current one reaches the table's
     * {@code write.target-file-size-bytes}.
     *
     * <p><b>Why this replaced buffer-then-write.</b> The old path accumulated
     * {@code BATCH_SIZE} rows into a {@code List<Record>} and wrote the whole
     * batch at once, which made a single constant control three unrelated
     * things: peak memory, output file size, and (because
     * {@code COMMIT_CHUNK_ROWS == BATCH_SIZE}) commit cadence. Tuning it for
     * file size drove it 50,000 -> 5,000,000, and the memory followed: a live
     * run showed the bootstrap pinned at its 6GiB heap ceiling burning ~42% of
     * a core on GC, with {@code installations} loading at ~5.5min per 5M rows
     * against {@code users}' ~1min -- only ~2.3x of which the data justifies
     * (119 compressed bytes/row vs 52).
     *
     * <p>Streaming decouples all three. Memory is one row-group buffer per open
     * partition writer regardless of how many rows pass through; file size is
     * controlled directly in <i>bytes</i>, which is the unit that actually
     * matters and the one row counts kept failing to approximate; and commit
     * cadence becomes a free choice.
     *
     * <p>This is not a new idea here -- {@link CompactTable}'s
     * {@code RollingFileWriter} is the same pattern, adopted there after
     * buffering a partition's rows into a {@code List<Record>} produced a real
     * {@code OutOfMemoryError}. This class is that writer plus partition
     * fan-out, which is what Iceberg's own {@code PartitionedFanoutWriter}
     * does; it's hand-rolled for the same reason the rest of this file is
     * (see the class doc on staying on directly-verified APIs).
     *
     * <p><b>Rolling is by bytes; commit boundaries force a roll anyway.</b> The
     * first draft let writers roll purely on size and drained only what had
     * finished, so a commit boundary wouldn't truncate a file per partition.
     * That was wrong for the shape of this data: {@code users} is ~76M rows over
     * 6 partitions and a 512MB file holds ~12.8M rows, so each partition fills
     * exactly one file and <i>nothing rolls until the load ends</i> -- every
     * intermediate commit drained an empty list, wrote a zero-file snapshot, and
     * left the whole load uncommitted until the final row. That is the
     * single-commit-at-the-end failure this loader already hit once, as a REST
     * {@code NotAuthorizedException}.
     *
     * <p>So {@link #commitChunk} force-rolls every open writer at each chunk
     * boundary. Byte-based rolling still governs <i>within</i> a chunk, which is
     * what keeps a hot partition from producing one oversized file, but chunk
     * size sets the floor on file count. See {@link #COMMIT_CHUNK_ROWS} for the
     * resulting sizes and why files below compaction's leave-alone band are the
     * right trade here.
     */
    private static final class PartitionedRollingWriter {
        private final Table table;
        private final String partitionColumn;
        private final long targetFileSizeBytes;
        // Keyed on the partition column's value. LinkedHashMap so file creation
        // order is deterministic (nicer logs, reproducible runs) and because it
        // tolerates the one null key a nullable partition column can produce.
        private final Map<Object, DataWriter<Record>> openWriters = new LinkedHashMap<>();
        // One PartitionKey per partition value, created once and never mutated
        // again. PartitionKey is mutable and DataFiles.Builder only copies it at
        // close(), so re-deriving into a shared instance would retroactively
        // change the partition recorded for files already written.
        private final Map<Object, PartitionKey> partitionKeys = new LinkedHashMap<>();
        private final List<DataFile> completed = new ArrayList<>();

        PartitionedRollingWriter(Table table, String partitionColumn) {
            requireIdentityPartitionColumn(table, partitionColumn);
            this.table = table;
            this.partitionColumn = partitionColumn;
            this.targetFileSizeBytes = Long.parseLong(table.properties()
                    .getOrDefault("write.target-file-size-bytes", "536870912"));
        }

        void write(Record row) throws IOException {
            Object value = row.getField(partitionColumn);
            DataWriter<Record> writer = openWriters.get(value);
            if (writer == null) {
                PartitionKey key = partitionKeys.get(value);
                if (key == null) {
                    // Derived from a real row via PartitionKey.partition(), so
                    // the spec's own transform is applied to the source value --
                    // correct for identity partitions and for any other
                    // transform, rather than assuming column value == partition
                    // value.
                    key = new PartitionKey(table.spec(), table.schema());
                    key.partition(row);
                    partitionKeys.put(value, key);
                }
                writer = openWriter(key);
                openWriters.put(value, writer);
            }
            writer.write(row);
            if (writer.length() >= targetFileSizeBytes) {
                writer.close();
                completed.add(writer.toDataFile());
                openWriters.remove(value);
            }
        }

        private DataWriter<Record> openWriter(PartitionKey key) throws IOException {
            String filename = FileFormat.PARQUET.addExtension(UUID.randomUUID().toString());
            String location = table.locationProvider()
                    .newDataLocation(table.spec(), key, filename);
            return Parquet.writeData(table.io().newOutputFile(location))
                    .schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(table.spec())
                    .withPartition(key)
                    .build();
        }

        /** Files finished since the last drain. Open writers keep going. */
        List<DataFile> drainCompleted() {
            List<DataFile> drained = new ArrayList<>(completed);
            completed.clear();
            return drained;
        }

        /** Closes every open writer and returns everything not yet drained. */
        List<DataFile> closeAll() throws IOException {
            for (DataWriter<Record> writer : openWriters.values()) {
                writer.close();
                completed.add(writer.toDataFile());
            }
            openWriters.clear();
            return drainCompleted();
        }

        /** Failure counterpart to {@link #closeAll}: closes writers and deletes
         * everything written, so an abandoned load leaves no orphans behind.
         * Best-effort throughout -- this runs while another exception is
         * already propagating and must not throw a second one over it. */
        void abort() {
            for (DataWriter<Record> writer : openWriters.values()) {
                try {
                    writer.close();
                    completed.add(writer.toDataFile());
                } catch (IOException | RuntimeException ignored) {
                    // Nothing useful to do; fall through to deleting the rest.
                }
            }
            openWriters.clear();
            for (DataFile orphan : completed) {
                try {
                    table.io().deleteFile(orphan.location());
                } catch (RuntimeException ignored) {
                    // A leaked file beats losing the original exception.
                }
            }
            completed.clear();
        }

        int openWriterCount() {
            return openWriters.size();
        }
    }

    /**
     * Force-rolls every open writer, appends the resulting files, and commits --
     * returning a fresh {@code AppendFiles} for the next chunk.
     *
     * <p>The force-roll is the point. Draining only naturally-rolled files would
     * commit nothing at all for {@code users}, whose 6 partitions each hold
     * about one 512MB file's worth of rows and so never roll until the load
     * ends. See {@link #COMMIT_CHUNK_ROWS} for why that is unacceptable and why
     * the resulting smaller files are the right trade.
     *
     * <p>Returns the new {@code AppendFiles} rather than mutating a field so the
     * caller can't accidentally keep appending to the committed one -- that
     * would silently drop rows.
     */
    private static AppendFiles commitChunk(Table table, AppendFiles append,
                                            PartitionedRollingWriter writer,
                                            long total, String label) throws IOException {
        // Timed in three parts, because "the chunk took 3 minutes" is not a
        // diagnosis. Without splitting flush from commit there is no way to tell
        // whether time is going into Parquet encoding and S3 PUTs or into the
        // REST catalog round trip -- and those have completely different fixes.
        long flushStart = System.currentTimeMillis();
        List<DataFile> files = writer.closeAll();
        long flushMs = System.currentTimeMillis() - flushStart;

        long bytes = 0;
        for (DataFile file : files) {
            append.appendFile(file);
            bytes += file.fileSizeInBytes();
        }

        long commitStart = System.currentTimeMillis();
        append.commit();
        long commitMs = System.currentTimeMillis() - commitStart;

        log(String.format("  chunk committed at %d %s -- %d file(s), %.1fMB; "
                        + "flush+write %.1fs, catalog commit %.1fs",
                total, label, files.size(), bytes / 1048576.0,
                flushMs / 1000.0, commitMs / 1000.0));
        return table.newAppend();
    }

    /** Shared guard: refuses a column that isn't an identity partition column of
     * the table. Without it the failure is silent and destructive --
     * {@code GenericRecord.getField(String)} returns null for an unknown name
     * rather than throwing, so a typo'd or drifted name routes every row to one
     * writer and stamps that mixed-partition file with a single partition value,
     * corrupting every partition-pruned scan afterwards. */
    private static void requireIdentityPartitionColumn(Table table, String column) {
        // Requires the spec to be EXACTLY this one identity field, not merely to
        // contain it. With `anyMatch` a two-field spec would pass, rows would be
        // keyed by one column while PartitionKey covered both, and rows differing
        // only in the other field would share a writer -- producing exactly the
        // mixed-partition file this guard exists to prevent, while reporting
        // success. Both tables are single-field identity specs today
        // (PARTITIONED BY (slot_bucket) / (plt)); this fails loudly if that
        // changes rather than corrupting quietly.
        boolean matchesSpec = table.spec().fields().size() == 1
                && table.spec().fields().stream()
                .allMatch(f -> f.transform().isIdentity()
                        && column.equals(table.schema().findColumnName(f.sourceId())));
        if (!matchesSpec) {
            throw new IllegalArgumentException(
                    "'" + column + "' is not an identity partition column of " + table.name()
                            + " (spec: " + table.spec() + "). Routing rows by it would write data "
                            + "files spanning several partitions while claiming one partition "
                            + "value, silently corrupting every partition-pruned scan afterwards.");
        }
    }


    // -- Reporting --------------------------------------------------------------

    private static void writeReport(String appKey, long usersWritten, List<Map<String, String>> userQuarantine,
                                     long[] installStats, List<Map<String, String>> installationQuarantine) throws IOException {
        try (PrintWriter out = new PrintWriter("/tmp/cleaning_report.json")) {
            StringBuilder sb = new StringBuilder();
            sb.append("{\n");
            sb.append("  \"app_key\": ").append(jsonString(appKey)).append(",\n");
            sb.append("  \"users_written\": ").append(usersWritten).append(",\n");
            sb.append("  \"users_quarantined\": ").append(userQuarantine.size()).append(",\n");
            sb.append("  \"installations_written\": ").append(installStats[0]).append(",\n");
            sb.append("  \"installations_dropped_orphan\": ").append(installStats[1]).append(",\n");
            sb.append("  \"installations_quarantined\": ").append(installationQuarantine.size()).append(",\n");
            sb.append("  \"users_quarantine_sample\": ").append(jsonArray(userQuarantine, 100)).append(",\n");
            sb.append("  \"installations_quarantine_sample\": ").append(jsonArray(installationQuarantine, 100)).append("\n");
            sb.append("}\n");
            out.write(sb.toString());
        }
    }

    private static String jsonArray(List<Map<String, String>> entries, int limit) {
        StringBuilder sb = new StringBuilder("[");
        int n = Math.min(limit, entries.size());
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            Map<String, String> e = entries.get(i);
            sb.append("{\"_id\": ").append(jsonString(e.get("_id")))
              .append(", \"reason\": ").append(jsonString(e.get("reason"))).append("}");
        }
        sb.append("]");
        return sb.toString();
    }

    private static String jsonString(String s) {
        if (s == null) {
            return "null";
        }
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }

    private static final DateTimeFormatter LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private static void log(String msg) {
        System.out.println(LocalDateTime.now().format(LOG_TIME_FORMAT) + " [bootstrap] " + msg);
    }
}
