package com.netmera.iceberg;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

import org.bson.BsonBinaryWriter;
import org.bson.BsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;

/**
 * Builds a small "rehearsal" copy of the full mongodump fixture -- same 4
 * files (`user.bson.gz`, `installation.bson.gz`, `mongo-stream.jsonl`,
 * `user_events.json`), same shapes, at a fraction of the size -- so a full
 * bootstrap + replay + ingest cycle can be iterated on in a couple of
 * minutes instead of the ~45 the full dataset takes. Useful for exactly the
 * kind of thing this project just went through: chasing a Flink ingestion
 * bug (bounded-vs-streaming execution) where every attempt needs a fresh
 * end-to-end run to verify.
 *
 * <p><b>Two different sampling strategies for two different kinds of file,
 * on purpose:</b>
 * <ul>
 *   <li>{@code user.bson.gz}/{@code installation.bson.gz} are a point-in-time
 *       snapshot, not a time series -- "5%" here means 5% of the ROWS.
 *       {@code users} is sampled by taking every Nth document (N =
 *       round(1/fraction)), which spreads the sample across the whole file
 *       rather than just its first few percent (avoids bias if the dump
 *       happens to be ordered by creation time or similar).
 *       {@code installations} is then filtered to keep only rows whose
 *       {@code uid} matches a SAMPLED user -- not independently
 *       stride-sampled -- so the rehearsal dataset doesn't drop the vast
 *       majority of installations as "orphaned" purely from two independent
 *       samples not overlapping (see {@link BootstrapIceberg}'s own
 *       referential-integrity check, which would otherwise quarantine
 *       nearly everything).
 *   <li>{@code mongo-stream.jsonl}/{@code user_events.json} are a real time
 *       series, paced by {@code cdc_file_producer.py}/
 *       {@code events_file_producer.py} according to the gaps BETWEEN
 *       consecutive lines' timestamps -- so keeping every Nth LINE would
 *       barely speed up a replay at all (same first/last timestamp, same
 *       total elapsed span, just fewer, larger gaps in between). What
 *       actually needs to shrink is the TIME WINDOW itself: both are
 *       filtered down to only the first {@code REHEARSAL_FRACTION} of the
 *       real capture span (e.g. 5% of ~2h15m &asymp; ~6-7 minutes), which
 *       directly cuts replay wall-clock time by the same fraction at any
 *       given SPEED.
 * </ul>
 *
 * <p>Writes into a separate output directory, never touching the source
 * fixture -- see docker-compose.yml for how both get mounted side by side,
 * and {@link BootstrapIceberg}'s (and the producers') {@code MONGO_DUMP_DIR}/
 * {@code MONGO_STREAM_PATH}/{@code EVENTS_STREAM_PATH} env vars for how to
 * point a run at whichever one you want.
 *
 * <p>Usage: {@code REHEARSAL_FRACTION=0.05 java -jar dev-iceberg-tools.jar make-rehearsal-dataset}
 */
public final class MakeRehearsalDataset {

    private static final Pattern CAPTURED_AT_FIELD = Pattern.compile("\"capturedAt\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern TS_FIELD = Pattern.compile("\"ts\"\\s*:\\s*\"([^\"]+)\"");

    public static void main(String[] args) throws Exception {
        double fraction = Double.parseDouble(IcebergCatalogFactory.env("REHEARSAL_FRACTION", "0.05"));
        if (fraction <= 0 || fraction >= 1) {
            throw new IllegalArgumentException("REHEARSAL_FRACTION must be in (0, 1), got " + fraction);
        }
        String appKey = IcebergCatalogFactory.env("TENANT_APP_KEY", "hesabimstb");
        String sourceDir = IcebergCatalogFactory.env("REHEARSAL_SOURCE_DIR", "/data/mongo-dump/" + appKey);
        String outputDir = IcebergCatalogFactory.env("REHEARSAL_OUTPUT_DIR", "/data/mongo-dump-rehearsal/" + appKey);
        int stride = Math.max(1, (int) Math.round(1.0 / fraction));

        Files.createDirectories(Paths.get(outputDir));
        log(String.format("building a %.1f%% rehearsal dataset: %s -> %s", fraction * 100, sourceDir, outputDir));

        log("users: sampling every " + stride + "th document...");
        Set<String> keptUserIds = sampleUsers(sourceDir + "/user.bson.gz", outputDir + "/user.bson.gz", stride);
        log("  kept " + keptUserIds.size() + " user(s)");

        log("installations: keeping rows whose uid matches a sampled user...");
        long keptInstallations = sampleInstallationsByUserIds(
                sourceDir + "/installation.bson.gz", outputDir + "/installation.bson.gz", keptUserIds);
        log("  kept " + keptInstallations + " installation(s)");

        log("mongo-stream.jsonl: keeping the first " + (fraction * 100) + "% of the capture window (by capturedAt)...");
        sampleJsonlByTimeWindow(sourceDir + "/mongo-stream.jsonl", outputDir + "/mongo-stream.jsonl",
                CAPTURED_AT_FIELD, fraction);

        log("user_events.json: keeping the first " + (fraction * 100) + "% of the capture window (by ts)...");
        sampleJsonlByTimeWindow(sourceDir + "/user_events.json", outputDir + "/user_events.json",
                TS_FIELD, fraction);

        log("done -- rehearsal dataset ready at " + outputDir);
    }

    // -- BSON snapshot sampling ---------------------------------------------

    private static Set<String> sampleUsers(String inPath, String outPath, int stride) throws IOException {
        Set<String> keptIds = new HashSet<>();
        try (FileInputStream fis = new FileInputStream(inPath);
             BsonUtil.BsonFileIterator docs = new BsonUtil.BsonFileIterator(fis);
             OutputStream out = new GZIPOutputStream(new FileOutputStream(outPath), 1 << 16)) {
            int i = 0;
            while (docs.hasNext()) {
                BsonDocument doc = docs.next();
                if (i % stride == 0) {
                    writeBsonDocument(out, doc);
                    String id = BsonUtil.asString(doc.get("_id"));
                    if (id != null) {
                        keptIds.add(id);
                    }
                }
                i++;
            }
        }
        return keptIds;
    }

    private static long sampleInstallationsByUserIds(String inPath, String outPath, Set<String> keptUserIds)
            throws IOException {
        long kept = 0;
        try (FileInputStream fis = new FileInputStream(inPath);
             BsonUtil.BsonFileIterator docs = new BsonUtil.BsonFileIterator(fis);
             OutputStream out = new GZIPOutputStream(new FileOutputStream(outPath), 1 << 16)) {
            while (docs.hasNext()) {
                BsonDocument doc = docs.next();
                String uid = BsonUtil.asString(doc.get("uid"));
                if (uid != null && keptUserIds.contains(uid)) {
                    writeBsonDocument(out, doc);
                    kept++;
                }
            }
        }
        return kept;
    }

    /** Re-encodes a decoded {@link BsonDocument} back to raw BSON bytes and
     * writes it to {@code out} -- {@link BsonUtil.BsonFileIterator}'s read
     * side only exposes the parsed document, not the original bytes, so
     * round-tripping through the standard encoder (the write-side
     * counterpart of the decoder {@link BsonUtil} already uses) is simpler
     * and safer than threading raw byte-offsets through a second reader.
     * Semantic fidelity, not necessarily byte-identical output -- fine here,
     * nothing downstream (BootstrapIceberg) cares about anything but the
     * field values. */
    private static void writeBsonDocument(OutputStream out, BsonDocument doc) throws IOException {
        BasicOutputBuffer buffer = new BasicOutputBuffer();
        try (BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
            new BsonDocumentCodec().encode(writer, doc, EncoderContext.builder().build());
        }
        out.write(buffer.toByteArray());
    }

    // -- NDJSON time-series sampling ----------------------------------------

    /** Two passes: first find the real min/max timestamp across every line
     * (whatever order the file is actually in -- don't assume sorted),
     * then write only lines whose timestamp falls within the first
     * {@code fraction} of that [min, max] span. See the class doc for why
     * this (not a line-count sample) is what actually shrinks replay
     * wall-clock time. */
    private static void sampleJsonlByTimeWindow(String inPath, String outPath, Pattern fieldPattern, double fraction)
            throws IOException {
        Instant min = null;
        Instant max = null;
        long totalLines = 0;
        try (BufferedReader r = new BufferedReader(
                new InputStreamReader(new FileInputStream(inPath), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                totalLines++;
                Instant ts = extractInstant(line, fieldPattern);
                if (ts == null) {
                    continue;
                }
                if (min == null || ts.isBefore(min)) {
                    min = ts;
                }
                if (max == null || ts.isAfter(max)) {
                    max = ts;
                }
            }
        }
        if (min == null) {
            log("  " + inPath + ": no line had a parseable timestamp -- writing an empty output file");
            Files.write(Paths.get(outPath), new byte[0]);
            return;
        }

        long spanMillis = Duration.between(min, max).toMillis();
        Instant cutoff = min.plusMillis((long) (spanMillis * fraction));
        long kept = 0;
        try (BufferedReader r = new BufferedReader(
                new InputStreamReader(new FileInputStream(inPath), StandardCharsets.UTF_8));
             Writer w = new OutputStreamWriter(new FileOutputStream(outPath), StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null) {
                Instant ts = extractInstant(line, fieldPattern);
                if (ts == null || ts.isAfter(cutoff)) {
                    continue;
                }
                w.write(line);
                w.write('\n');
                kept++;
            }
        }
        log(String.format("  %s: kept %d/%d line(s) -- first %.1f%% of the %d-minute capture window (cutoff=%s)",
                inPath, kept, totalLines, fraction * 100, Duration.between(min, max).toMinutes(), cutoff));
    }

    private static Instant extractInstant(String line, Pattern fieldPattern) {
        Matcher m = fieldPattern.matcher(line);
        if (!m.find()) {
            return null;
        }
        try {
            return Instant.parse(m.group(1));
        } catch (Exception e) {
            return null;
        }
    }

    private static final DateTimeFormatter LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private static void log(String msg) {
        System.out.println(LocalDateTime.now().format(LOG_TIME_FORMAT) + " [make-rehearsal-dataset] " + msg);
    }
}
