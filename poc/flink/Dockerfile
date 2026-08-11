# Flink + Iceberg + S3 connector jars for the dev-iceberg PoC.
# Pin versions explicitly rather than "latest" so the PoC is reproducible.
#
# No Kafka connector here: ingestion reads from the `filesystem` table
# connector (built into flink-table-runtime, no extra jar needed) instead of
# Kafka -- see ARCHITECTURE.md §2 for why. flink-json is still required since
# both filesystem sources and the JSON records they read use the same format.

FROM flink:1.20-scala_2.12-java17

ARG ICEBERG_VERSION=1.11.0
ARG FLINK_MAJOR_MINOR=1.20

RUN set -eux; \
    cd /opt/flink/lib; \
    curl -fLO https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-${FLINK_MAJOR_MINOR}/${ICEBERG_VERSION}/iceberg-flink-runtime-${FLINK_MAJOR_MINOR}-${ICEBERG_VERSION}.jar; \
    curl -fLO https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar; \
    curl -fLO https://repo.maven.apache.org/maven2/org/apache/flink/flink-json/${FLINK_MAJOR_MINOR}.0/flink-json-${FLINK_MAJOR_MINOR}.0.jar

# Note: iceberg-aws-bundle brings its own S3/STS clients, so we don't need a
# separate hadoop-aws jar for the REST-catalog + S3 FileIO path used here.
#
# We DO still need a `org.apache.hadoop.conf.Configuration` class on the
# classpath, though: iceberg-flink-runtime's FlinkCatalogFactory
# unconditionally tries to build a Hadoop Configuration when a catalog is
# created, regardless of catalog-type (rest/hive/hadoop) or FileIO
# implementation -- a long-open upstream gap (apache/iceberg#3117, a
# proposed fix has been pending validation for a while) still present as of
# ICEBERG_VERSION above. Without it, catalog creation fails with
# ClassNotFoundException: org.apache.hadoop.conf.Configuration. If a future
# Iceberg bump finally lands the fix, try dropping this workaround (and the
# hadoop-hdfs-client one below) before assuming it's still required.
#
# Flink's own distribution already ships a shaded Hadoop-S3 filesystem jar
# under opt/ (unused by default -- it's for Flink's own S3 filesystem
# plugin, not for Iceberg). Copying it into lib/ puts its shaded Hadoop
# classes on the main classpath, which is enough to satisfy
# FlinkCatalogFactory's `new Configuration()` call without pulling in a
# real Hadoop distribution.
# (Copying into plugins/ instead would NOT work here -- Flink's plugin
# classloader is isolated from the classloader iceberg-flink-runtime runs
# under.)
RUN cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/lib/

# That shaded S3 jar is a minimal subset of Hadoop, though -- enough for
# `org.apache.hadoop.conf.Configuration`, not enough for
# `org.apache.hadoop.hdfs.HdfsConfiguration`, which FlinkCatalogFactory also
# instantiates regardless of catalog-type/FileIO (same root cause as above:
# apache/iceberg#3117). A real, standalone hadoop-hdfs-client jar is the
# documented fix -- its own classes cover HdfsConfiguration, and it relies
# on the Configuration class already on the classpath from the jar above.
ARG HADOOP_VERSION=3.3.4
RUN curl -fLo /opt/flink/lib/hadoop-hdfs-client-${HADOOP_VERSION}.jar \
    https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-hdfs-client/${HADOOP_VERSION}/hadoop-hdfs-client-${HADOOP_VERSION}.jar

# Silence a handful of harmless, non-fatal log lines that are pure noise for
# this PoC (none of them indicate a real problem -- see each note below).
# All go through Log4j2 via SLF4J, same as the base image's own Netty
# suppression at the bottom of this file.
#
# 1) org.apache.iceberg.rest.RESTMetricsReporter -- Iceberg's RESTCatalog
#    always attaches this reporter, which POSTs commit metrics to the REST
#    catalog after every commit ("the default metrics reporter when using
#    RESTCatalog", no config flag to opt out). Polaris's bootstrapped `root`
#    principal (seeded by the polaris-bootstrap one-off service in
#    docker-compose.yml -- see ARCHITECTURE.md §3) has
#    service_admin/catalog_admin, which doesn't include the separate
#    REPORT_WRITE_METRICS privilege, so every commit logs a
#    ForbiddenException stack trace. Genuinely inert: the reporter task runs
#    with .suppressFailureWhenFinished(), so the table commit already
#    succeeded before this fires (confirm in the logs: "Committed snapshot
#    ... MergeAppend" always appears right before it, and totalRecords keeps
#    growing normally).
# 2) org.apache.hadoop.util.NativeCodeLoader -- "Unable to load
#    native-hadoop library" is Hadoop's standard fallback notice when no
#    native libhadoop.so is installed (we only carry hadoop-hdfs-client/
#    hadoop-common on the classpath for the `Configuration`/`HdfsConfiguration`
#    classes FlinkCatalogFactory needs, not a full native Hadoop
#    distribution -- see the workaround above). Falling back to pure-Java
#    codecs is expected and has no meaningful performance impact at this
#    PoC's scale.
# 3) org.apache.hadoop.io.compress.CodecPool -- "Got brand-new compressor
#    [.gz]" fires once per Iceberg manifest-list write (gzip is Iceberg's
#    default manifest-list codec), so it repeats once per checkpoint commit
#    for the life of a long-running streaming job -- correct behavior,
#    just at a noisier log level than useful here.
# 4) org.apache.iceberg.metrics.LoggingMetricsReporter -- a second reporter
#    Iceberg attaches by default alongside RESTMetricsReporter, which dumps
#    the entire CommitMetricsResult object at INFO on every commit. Purely
#    informational -- "Committed snapshot ... (MergeAppend)" from
#    SnapshotProducer already confirms each commit succeeded.
RUN echo "" >> /opt/flink/conf/log4j-console.properties && \
    echo "# Suppress known-harmless noise -- see flink/Dockerfile for why each exists." >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.iceberg_rest_metrics.name = org.apache.iceberg.rest.RESTMetricsReporter" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.iceberg_rest_metrics.level = OFF" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.hadoop_native.name = org.apache.hadoop.util.NativeCodeLoader" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.hadoop_native.level = ERROR" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.hadoop_codecpool.name = org.apache.hadoop.io.compress.CodecPool" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.hadoop_codecpool.level = WARN" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.iceberg_logging_metrics.name = org.apache.iceberg.metrics.LoggingMetricsReporter" >> /opt/flink/conf/log4j-console.properties && \
    echo "logger.iceberg_logging_metrics.level = OFF" >> /opt/flink/conf/log4j-console.properties

# A handful of dependencies (e.g. the Apache HttpClient shaded into
# iceberg-aws-bundle under org.apache.iceberg.aws.shaded.org.apache.http)
# talk to Jakarta Commons Logging directly instead of SLF4J, and JCL
# auto-detects classic Log4j 1.x on the classpath (pulled in transitively by
# hadoop-common). With no log4j.properties (the OLD, non-Log4j2 format) on
# the classpath, Log4j 1.x's default init prints "No appenders could be
# found ... Please initialize the log4j system properly" once per distinct
# logger name that hits it. This is unrelated to (and not fixed by) the
# Log4j2 config above -- it's a separate logging framework entirely. A
# minimal classic config file is enough to satisfy it.
RUN printf '%s\n' \
    'log4j.rootLogger=ERROR, console' \
    'log4j.appender.console=org.apache.log4j.ConsoleAppender' \
    'log4j.appender.console.layout=org.apache.log4j.PatternLayout' \
    'log4j.appender.console.layout.ConversionPattern=%d{yyyy-MM-dd HH:mm:ss} %-5p %c - %m%n' \
    > /opt/flink/conf/log4j.properties
