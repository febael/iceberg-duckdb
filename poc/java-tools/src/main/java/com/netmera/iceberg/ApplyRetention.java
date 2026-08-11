package com.netmera.iceberg;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;

/**
 * 30-day TTL for the {@code events} table: deletes everything older than
 * RETENTION_DAYS, then expires old snapshots so the underlying Parquet
 * files for those dropped days are actually reclaimed from MinIO/S3 --
 * deleting rows alone only unlinks them from the *current* snapshot; older
 * snapshots still referencing those files keep them alive on disk until
 * expired too. Java replacement for the retired
 * {@code scripts/apply_retention.py} -- see ARCHITECTURE.md §3 for why this
 * moved off PyIceberg (its {@code table.maintenance.expire_snapshots()} API
 * wasn't even added until pyiceberg 0.10.0; {@code ExpireSnapshots} has been
 * stable in Iceberg's Java API since long before that).
 *
 * <p>Meant to run once a day (see ARCHITECTURE.md §2b). Two steps:
 * <ol>
 *   <li>{@code table.newDelete().deleteFromRowFilter(ts &lt; cutoff)}.
 *       Because {@code events} is partitioned by {@code (day(ts), ecode)}
 *       and the cutoff is aligned to a day boundary, this predicate matches
 *       whole partitions -- Iceberg performs this as a metadata-only
 *       delete (unlink file references), not a rewrite of remaining data.
 *   <li>{@code table.expireSnapshots().expireOlderThan(...)}. Without
 *       this, the data files for deleted days stay on disk, referenced by
 *       older snapshots kept around for time-travel/rollback -- storage
 *       would grow unbounded despite the query-visible window being
 *       bounded to RETENTION_DAYS.
 * </ol>
 *
 * <p>Usage: {@code RETENTION_DAYS=30 SNAPSHOT_EXPIRE_AFTER_HOURS=24 java -jar dev-iceberg-tools.jar retention}
 */
public final class ApplyRetention {

    private static final DateTimeFormatter ISO_NO_ZONE = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    public static void main(String[] args) {
        String appKey = IcebergCatalogFactory.env("TENANT_APP_KEY", "hesabimstb");
        int retentionDays = Integer.parseInt(IcebergCatalogFactory.env("RETENTION_DAYS", "30"));
        int snapshotExpireAfterHours = Integer.parseInt(IcebergCatalogFactory.env("SNAPSHOT_EXPIRE_AFTER_HOURS", "24"));

        Catalog catalog = IcebergCatalogFactory.load();
        Table table = catalog.loadTable(TableIdentifier.of(Namespace.of(appKey), "events"));

        LocalDateTime dataCutoff = midnightUtc(retentionDays);
        // Expressions.lessThan()'s literal conversion does NOT accept a
        // java.time.LocalDateTime/OffsetDateTime object directly -- it
        // throws IllegalArgumentException("Cannot create expression literal
        // from java.time.OffsetDateTime"). It does accept an ISO-8601
        // string, which Iceberg parses according to the column's actual
        // type (here, timestamp-without-zone, so no trailing "Z"/offset).
        // Built explicitly (not LocalDateTime.toString()) so the format is
        // always full "yyyy-MM-ddTHH:mm:ss", never shortened for a
        // midnight/zero-seconds cutoff.
        String cutoffLiteral = ISO_NO_ZONE.format(dataCutoff);
        log("deleting events with ts < " + cutoffLiteral + " (retention=" + retentionDays + "d)");
        table.newDelete()
                .deleteFromRowFilter(Expressions.lessThan("ts", cutoffLiteral))
                .commit();
        log("delete committed (metadata-only, if the cutoff fell on a day/ecode partition boundary)");

        long snapshotCutoffMillis = Instant.now().minusSeconds(snapshotExpireAfterHours * 3600L).toEpochMilli();
        log("expiring snapshots older than " + Instant.ofEpochMilli(snapshotCutoffMillis)
                + " (snapshot_expire_after_hours=" + snapshotExpireAfterHours + ")");
        table.expireSnapshots()
                .expireOlderThan(snapshotCutoffMillis)
                .commit();
        log("snapshot expiry committed -- reclaimed files are now eligible for GC");

        // NOTE: orphan-file removal (files written but never referenced by any
        // snapshot, e.g. from an aborted Flink checkpoint) is a separate
        // maintenance concern, not covered here -- see ARCHITECTURE.md §8.
    }

    private static LocalDateTime midnightUtc(int daysAgo) {
        LocalDate cutoffDate = LocalDate.now(ZoneOffset.UTC).minusDays(daysAgo);
        // naive datetime: the `ts` column is TIMESTAMP(3) without timezone
        return cutoffDate.atStartOfDay();
    }

    private static void log(String msg) {
        System.out.println("[apply-retention] " + msg);
    }
}
