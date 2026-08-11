package com.netmera.iceberg;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.zip.GZIPInputStream;
import org.bson.BsonBinaryReader;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.DecoderContext;

/**
 * Streams raw BSON documents out of a gzipped mongodump {@code *.bson.gz}
 * file -- the Java equivalent of pymongo's
 * {@code bson.decode_file_iter(gzip.open(path, "rb"))}, used by the
 * now-retired {@code bootstrap_iceberg.py}. mongodump's on-disk format is a
 * flat concatenation of standard BSON documents, each self-describing its
 * own length in its first 4 bytes (little-endian int32) -- no extra framing
 * needed beyond that.
 */
public final class BsonUtil {

    private BsonUtil() {}

    /** Iterates the BSON documents in a gzipped mongodump file, closing both
     * the gzip stream and the underlying file when exhausted or closed. */
    public static final class BsonFileIterator implements Iterator<BsonDocument>, AutoCloseable {
        private final DataInputStream in;
        private BsonDocument next;
        private boolean finished = false;

        public BsonFileIterator(InputStream rawIn) throws IOException {
            this.in = new DataInputStream(new GZIPInputStream(rawIn, 1 << 16));
            advance();
        }

        private void advance() {
            if (finished) {
                next = null;
                return;
            }
            try {
                byte[] lenBytes = new byte[4];
                int read = readFullyOrEof(lenBytes);
                if (read < 4) {
                    finished = true;
                    next = null;
                    return;
                }
                int length = ByteBuffer.wrap(lenBytes).order(ByteOrder.LITTLE_ENDIAN).getInt();
                byte[] full = new byte[length];
                System.arraycopy(lenBytes, 0, full, 0, 4);
                in.readFully(full, 4, length - 4);
                ByteBuffer buf = ByteBuffer.wrap(full).order(ByteOrder.LITTLE_ENDIAN);
                try (BsonBinaryReader reader = new BsonBinaryReader(buf)) {
                    next = new BsonDocumentCodec().decode(reader, DecoderContext.builder().build());
                }
            } catch (IOException e) {
                throw new RuntimeException("failed reading BSON stream", e);
            }
        }

        /** Like DataInputStream.readFully, but returns the number of bytes
         * actually read (possibly < len) instead of throwing on clean EOF
         * at a document boundary -- that's the normal end-of-file case here. */
        private int readFullyOrEof(byte[] buf) throws IOException {
            int total = 0;
            while (total < buf.length) {
                int n = in.read(buf, total, buf.length - total);
                if (n < 0) {
                    break;
                }
                total += n;
            }
            return total;
        }

        @Override
        public boolean hasNext() {
            return next != null;
        }

        @Override
        public BsonDocument next() {
            if (next == null) {
                throw new NoSuchElementException();
            }
            BsonDocument current = next;
            advance();
            return current;
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    // -- Field extraction helpers -------------------------------------------
    // Deliberately permissive (mirrors the Python cleaning script's duck-typed
    // dict access): missing/null fields become null rather than throwing, so
    // one malformed field doesn't need to quarantine an otherwise-good doc
    // unless the caller decides it should.

    public static String asString(BsonValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isString()) {
            return v.asString().getValue();
        }
        if (v.isObjectId()) {
            return v.asObjectId().getValue().toHexString();
        }
        return v.toString();
    }

    public static Long asLong(BsonValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isInt32()) {
            return (long) v.asInt32().getValue();
        }
        if (v.isInt64()) {
            return v.asInt64().getValue();
        }
        if (v.isDouble()) {
            return (long) v.asDouble().getValue();
        }
        if (v.isString()) {
            String s = v.asString().getValue();
            if (s.matches("-?\\d+")) {
                return Long.parseLong(s);
            }
            return null;
        }
        return null;
    }

    public static Integer asInt(BsonValue v) {
        Long l = asLong(v);
        return l == null ? null : l.intValue();
    }

    public static Boolean asBoolean(BsonValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isBoolean()) {
            return v.asBoolean().getValue();
        }
        return null;
    }

    /** Timestamp-without-timezone convention for Iceberg's generic data API:
     * a naive LocalDateTime, treating the BSON UTC millis as wall-clock UTC
     * (matching the Python script's `dt.replace(tzinfo=timezone.utc)` --
     * labeling, not shifting). */
    public static LocalDateTime asLocalDateTime(BsonValue v) {
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isDateTime()) {
            long epochMillis = v.asDateTime().getValue();
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC);
        }
        return null;
    }

    /** MongoDB Extended JSON serialization of a sub-document -- used only
     * for catch-all/unpromoted fields (e.g. prf_extra), so exact JSON
     * dialect fidelity doesn't matter, just that it round-trips as text. */
    public static String asJsonOrNull(BsonValue v) {
        if (v == null || v.isNull() || !v.isDocument()) {
            return null;
        }
        BsonDocument doc = v.asDocument();
        return doc.isEmpty() ? null : doc.toJson();
    }
}
