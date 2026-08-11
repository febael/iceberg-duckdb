package com.netmera.iceberg;

import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.types.Types;

/**
 * Creates the {@code events} table with real (day, ecode) hidden partitioning
 * -- see ARCHITECTURE.md &sect;2a for why that partitioning shape was chosen.
 *
 * <p>This does NOT live in flink-sql/02_create_tables.sql, unlike {@code
 * users}/{@code installations}, because Flink's Iceberg DDL cannot express
 * it: Flink SQL has no partition-transform syntax (the original {@code
 * PARTITIONED BY (evt_day, ecode)} with a {@code evt_day AS days(ts)}
 * computed column failed with "No match found for function signature
 * days(&lt;TIMESTAMP&gt;)" -- {@code days()} isn't a real Flink function, and
 * per Iceberg's own Flink DDL docs: "Iceberg supports hidden partitioning but
 * Flink doesn't support partitioning by a function on columns. There is no
 * way to support hidden partitions in the Flink DDL." Flink DDL also doesn't
 * support computed columns for Iceberg tables at all. {@code users} has no
 * partitioning and {@code installations} only needs identity partitioning on
 * a real column (`plt`), both of which Flink DDL does support -- {@code
 * events} is the only table that actually needed a transform, so it's the
 * only one that moved here.
 *
 * <p>Once created this way, Flink's INSERT INTO (06_ingest_events.sql) works
 * against it completely normally -- an engine doesn't need to have created a
 * table to write into it, and Iceberg's hidden partitioning is applied by the
 * writer based on the table's actual PartitionSpec, not by anything in the
 * DML.
 *
 * <p>Schema types below are picked to match exactly what Flink's own
 * FlinkTypeToType conversion would produce for 06_ingest_events.sql's SELECT
 * list (confirmed against the real 1.10.2 source, not assumed): TINYINT/
 * SMALLINT/INT all collapse to Iceberg {@code IntegerType} (Iceberg has no
 * narrower int type), and {@code TIMESTAMP(3)} maps to {@code
 * TimestampType.withoutZone()}. A mismatch here wouldn't fail at table
 * creation -- it would surface later as a schema-incompatibility error the
 * first time Flink's sink tries to write a row.
 */
public final class EnsureEventsTable {

    private EnsureEventsTable() {}

    public static void main(String[] args) {
        String appKey = IcebergCatalogFactory.env("TENANT_APP_KEY", "hesabimstb");
        Catalog catalog = IcebergCatalogFactory.load();
        Namespace namespace = Namespace.of(appKey);
        ensureNamespace(catalog, namespace);

        TableIdentifier id = TableIdentifier.of(namespace, "events");
        if (catalog.tableExists(id)) {
            log("events table already exists -- continuing");
            return;
        }

        // Column order/names/nullability mirror flink-sql/02_create_tables.sql's
        // retired `events` DDL exactly, minus the evt_day computed column
        // (which never should have been a materialized column to begin with
        // -- that's the whole point of "hidden" partitioning).
        Schema schema = new Schema(
                Types.NestedField.optional(1, "appkey", Types.StringType.get()),
                Types.NestedField.optional(2, "ecode", Types.StringType.get()),
                Types.NestedField.optional(3, "user_id", Types.StringType.get()),
                Types.NestedField.optional(4, "iid", Types.StringType.get()),
                Types.NestedField.optional(5, "exid", Types.StringType.get()),
                Types.NestedField.optional(6, "did", Types.StringType.get()),
                Types.NestedField.optional(7, "sid", Types.StringType.get()),
                Types.NestedField.optional(8, "platform", Types.IntegerType.get()),
                Types.NestedField.optional(9, "app_version", Types.StringType.get()),
                Types.NestedField.optional(10, "revenue", Types.DoubleType.get()),
                Types.NestedField.optional(11, "ts", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(12, "attrs", Types.StringType.get())
        );

        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .day("ts", "evt_day")
                .identity("ecode")
                .build();

        Map<String, String> properties = new HashMap<>();
        properties.put("format-version", "2");
        properties.put("write.distribution-mode", "hash");
        properties.put("write.target-file-size-bytes", "536870912");  // 512 MB -- bumped from
                                                                        // 128 MB to match users/
                                                                        // installations (flink-sql/
                                                                        // 02_create_tables.sql)
        properties.put("write.parquet.compression-codec", "snappy");
        // 30-day TTL is enforced by ApplyRetention (delete + expire snapshots),
        // not by these two -- see flink-sql/02_create_tables.sql's original
        // comment, which still applies.
        properties.put("write.metadata.delete-after-commit.enabled", "true");
        properties.put("write.metadata.previous-versions-max", "100");

        Table table = catalog.createTable(id, schema, spec, properties);
        log("created events table at " + table.location() + " with spec " + spec);
    }

    private static void ensureNamespace(Catalog catalog, Namespace namespace) {
        if (!(catalog instanceof SupportsNamespaces)) {
            return;
        }
        try {
            ((SupportsNamespaces) catalog).createNamespace(namespace);
            log("created namespace " + namespace);
        } catch (AlreadyExistsException e) {
            log("namespace " + namespace + " already exists -- continuing");
        }
    }

    private static void log(String msg) {
        System.out.println("[ensure-events-table] " + msg);
    }
}
