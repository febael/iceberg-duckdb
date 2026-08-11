package com.netmera.iceberg;

import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;

/**
 * Builds the same Polaris REST catalog connection Flink, DuckDB, and (until
 * this conversion) PyIceberg all use -- see ARCHITECTURE.md §3. Same
 * property map as flink-sql/01_create_catalog.sql, PyIceberg's old
 * catalog(), and query_console.py's ATTACH -- this exact combination is
 * already proven to work against Polaris in this project, so it's reused
 * as-is rather than re-derived.
 *
 * <p>Built directly via {@link CatalogUtil#buildIcebergCatalog}, not through
 * any engine-specific catalog factory. That's deliberate: Flink's
 * FlinkCatalogFactory unconditionally builds a Hadoop {@code Configuration}
 * for ANY catalog type (apache/iceberg#3117), which is what forced the
 * flink-s3-fs-hadoop / hadoop-hdfs-client jar workarounds in
 * flink/Dockerfile. {@code CatalogUtil.buildIcebergCatalog}'s third
 * parameter is deliberately typed {@code Object} (not
 * {@code Configuration}) precisely so callers without Hadoop on the
 * classpath can pass {@code null} -- so this sidesteps that codepath
 * entirely. (The Parquet *writer* path still needs a plain
 * {@code org.apache.hadoop.conf.Configuration} class on the classpath for
 * an unrelated reason -- apache/iceberg#10180 -- hence the hadoop-common
 * Maven dependency in pom.xml; a normal Maven dependency resolves its full
 * transitive graph, so this doesn't reopen the jar-by-jar chase we had for
 * Flink.)
 */
public final class IcebergCatalogFactory {

    private IcebergCatalogFactory() {}

    public static Catalog load() {
        Map<String, String> props = new HashMap<>();
        props.put("type", "rest");
        props.put("uri", "http://polaris:8181/api/catalog");
        props.put("credential", env("POLARIS_PRINCIPAL_CLIENT_ID", "root")
                + ":" + env("POLARIS_PRINCIPAL_CLIENT_SECRET", "changeme"));
        // Both explicit only to silence warnings, not to change behavior --
        // these are exactly the values Iceberg's REST client already infers/
        // defaults to when `credential` is set and oauth2-server-uri is
        // absent (AuthManagers/OAuth2Manager, apache/iceberg#10537). Iceberg
        // says both auto-behaviors will eventually be removed, so pin them
        // now rather than waiting for a future bump to break silently.
        props.put("rest.auth.type", "oauth2");
        props.put("oauth2-server-uri", "http://polaris:8181/api/catalog/v1/oauth/tokens");
        props.put("warehouse", env("POLARIS_CATALOG_NAME", "poc_catalog"));
        props.put("scope", "PRINCIPAL_ROLE:ALL");
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("s3.endpoint", "http://minio:9000");
        props.put("s3.path-style-access", "true");
        return CatalogUtil.buildIcebergCatalog("polaris", props, null);
    }

    public static String env(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? fallback : v;
    }
}
