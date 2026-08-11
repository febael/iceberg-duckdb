# Java replacement for scripts/bootstrap_iceberg.py and
# scripts/apply_retention.py -- see ARCHITECTURE.md §3 for why: PyIceberg
# repeatedly lagged the Iceberg spec/REST-catalog surface behind the Java
# reference implementation during this PoC's build-out. This depends on the
# same iceberg-core Java library iceberg-flink-runtime is built on -- see
# pom.xml for why its version is pinned one minor release *behind*
# flink/Dockerfile's ICEBERG_VERSION (deliberately, not an oversight).
#
# Multi-stage: Maven resolves the full dependency graph properly (unlike
# flink/Dockerfile's manual jar-by-jar curling for Hadoop classes), so there
# is no repeat of the ClassNotFoundException chase from wiring up Flink.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
# Warm the local repo cache in its own layer so a source-only change doesn't
# force re-resolving every dependency from Maven Central on every build.
RUN mvn -B dependency:go-offline
COPY src ./src
RUN mvn -B -q package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/target/dev-iceberg-tools.jar ./dev-iceberg-tools.jar

# Default command is overridden per-service in docker-compose.yml (see
# BootstrapIceberg vs. ApplyRetention).
CMD ["java", "-cp", "dev-iceberg-tools.jar", "com.netmera.iceberg.BootstrapIceberg"]
