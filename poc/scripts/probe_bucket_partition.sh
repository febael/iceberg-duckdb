#!/usr/bin/env bash
#
# Probe: can DuckDB read a PARTITIONED Flink-upsert Iceberg table, and if so,
# under what partition-column type?
#
# Background. `users` became unreadable by DuckDB the moment it was partitioned:
#     INTERNAL Error: Expected unified vector format of type INT32,
#                     but found type INT64      (in ApplyEqualityDeletes)
# `installations` has always failed the same way. Both have a NON-STRING integer
# column that is simultaneously the partition column and part of the primary key
# -- which under write.upsert.enabled is also the equality-delete key, because
# Flink requires partition columns to be included in the equality fields.
#
# WORKING HYPOTHESIS (unproven): DuckDB reconstructs an identity-partition
# column's value as a constant from metadata at 64-bit width, while reading the
# delete file's copy at the column's declared width. A declared INT32 therefore
# mismatches; a declared INT64 would not.
#
# That hypothesis is cheap to falsify, and if it holds the fix is one word in
# 02_create_tables.sql. This script tests it on throwaway tables against the
# running stack -- no re-bootstrap, ~15 minutes.
#
#   variant int      slot_bucket INT     -- reproduces the current failure
#   variant bigint   slot_bucket BIGINT  -- the one-word fix, if the theory holds
#   variant computed shard_id AS CAST(buckets(6, slot) AS BIGINT)
#                                        -- Gemini's suggestion; ALSO tests
#                                           whether Flink accepts computed
#                                           columns for Iceberg tables at all,
#                                           which 02_create_tables.sql claims it
#                                           does not
#
# Equality deletes are generated simply by inserting twice: with
# write.upsert.enabled=true, Flink's BaseDeltaTaskWriter emits a deleteKey for
# EVERY row it writes, not only for updates -- so two small INSERTs are enough
# to produce real equality-delete files.
#
# Read the OUTCOMES section at the bottom for what each result implies.
set -uo pipefail   # NOT -e: a variant failing is a RESULT, not a reason to stop

cd "$(dirname "$0")/.."

PROBE_DIR="flink-sql-rendered/probe"
mkdir -p "$PROBE_DIR"

VARIANTS="${VARIANTS:-int bigint computed}"
RESULTS=()

emit_sql() {
  local variant="$1" tbl="probe_$1" file="$PROBE_DIR/$1.sql"
  {
    cat flink-sql/01_create_catalog.sql
    echo
    echo "USE CATALOG polaris_catalog;"
    echo "USE hesabimstb;"
    echo "DROP TABLE IF EXISTS ${tbl};"
    echo
    case "$variant" in
      int)
        cat <<SQL
CREATE TABLE ${tbl} (
  user_id     STRING,
  slot        BIGINT,
  email       STRING,
  slot_bucket INT,
  PRIMARY KEY (user_id, slot_bucket) NOT ENFORCED
) PARTITIONED BY (slot_bucket) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.distribution-mode' = 'hash'
);
SQL
        ;;
      bigint)
        cat <<SQL
CREATE TABLE ${tbl} (
  user_id     STRING,
  slot        BIGINT,
  email       STRING,
  slot_bucket BIGINT,
  PRIMARY KEY (user_id, slot_bucket) NOT ENFORCED
) PARTITIONED BY (slot_bucket) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.distribution-mode' = 'hash'
);
SQL
        ;;
      computed)
        # PRIMARY KEY (user_id, slot), not (user_id, shard_id): if the computed
        # column becomes a HIDDEN transform then `slot` is the partition field's
        # source column and is what Flink requires in the equality fields. If
        # Flink instead materialises shard_id as a real column it will reject
        # this and name the column it wanted -- which is itself the answer.
        cat <<SQL
CREATE TABLE ${tbl} (
  user_id  STRING,
  slot     BIGINT,
  email    STRING,
  shard_id AS CAST(buckets(6, slot) AS BIGINT),
  PRIMARY KEY (user_id, slot) NOT ENFORCED
) PARTITIONED BY (shard_id) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);
SQL
        ;;
    esac
    echo
    echo "SET 'execution.runtime-mode' = 'streaming';"
    echo "SET 'execution.checkpointing.interval' = '5s';"
    echo "SET 'pipeline.name' = 'probe-${variant}';"
    echo
    # Two INSERTs so equality deletes definitely exist. The second re-uses the
    # same primary keys with changed emails, which is an upsert.
    if [ "$variant" = "computed" ]; then
      cat <<SQL
INSERT INTO ${tbl} (user_id, slot, email)
  VALUES ('u1',1,'a@x.com'),('u2',2,'b@x.com'),('u3',3,'c@x.com'),
         ('u4',4,'d@x.com'),('u5',5,'e@x.com'),('u6',6,'f@x.com');
SQL
    else
      cat <<SQL
INSERT INTO ${tbl}
  VALUES ('u1',1,'a@x.com',CAST(MOD(1,6) AS ${2})),('u2',2,'b@x.com',CAST(MOD(2,6) AS ${2})),
         ('u3',3,'c@x.com',CAST(MOD(3,6) AS ${2})),('u4',4,'d@x.com',CAST(MOD(4,6) AS ${2})),
         ('u5',5,'e@x.com',CAST(MOD(5,6) AS ${2})),('u6',6,'f@x.com',CAST(MOD(6,6) AS ${2}));
SQL
    fi
  } > "$file"
  echo "$file"
}

emit_update_sql() {
  local variant="$1" tbl="probe_$1" file="$PROBE_DIR/$1_update.sql" type="${2:-}"
  {
    cat flink-sql/01_create_catalog.sql
    echo
    echo "USE CATALOG polaris_catalog;"
    echo "USE hesabimstb;"
    echo "SET 'execution.runtime-mode' = 'streaming';"
    echo "SET 'execution.checkpointing.interval' = '5s';"
    echo "SET 'pipeline.name' = 'probe-${variant}-update';"
    echo
    if [ "$variant" = "computed" ]; then
      cat <<SQL
INSERT INTO ${tbl} (user_id, slot, email)
  VALUES ('u1',1,'CHANGED1@x.com'),('u2',2,'CHANGED2@x.com'),('u3',3,'CHANGED3@x.com');
SQL
    else
      cat <<SQL
INSERT INTO ${tbl}
  VALUES ('u1',1,'CHANGED1@x.com',CAST(MOD(1,6) AS ${type})),
         ('u2',2,'CHANGED2@x.com',CAST(MOD(2,6) AS ${type})),
         ('u3',3,'CHANGED3@x.com',CAST(MOD(3,6) AS ${type}));
SQL
    fi
  } > "$file"
  echo "$file"
}

run_sql() {   # run_sql <host-path> ; echoes combined output, returns exit code
  local host_file="$1"
  local container_file="/opt/flink-sql-rendered/probe/$(basename "$host_file")"
  docker compose exec -T flink-jobmanager ./bin/sql-client.sh -f "$container_file" 2>&1
}

duck() {      # duck <sql> ; echoes output
  docker compose run --rm -T duckdb-console python query_console.py --sql "$1" 2>&1
}

preflight() {
  # Everything below assumes a live, catalog-bootstrapped stack. When that
  # assumption was wrong the first time, the script ran all three variants
  # against nothing and reported "no delete files present" -- while
  # `docker compose run duckdb-console` quietly started minio/postgres/polaris
  # via depends_on and created fresh volumes, making a missing stack look like
  # a Polaris fault.
  local failed=0

  for svc in flink-jobmanager polaris; do
    if ! docker compose ps --status running --services 2>/dev/null | grep -qx "$svc"; then
      echo "PREFLIGHT: $svc is not running." >&2
      failed=1
    fi
  done

  if [ "$failed" -eq 0 ]; then
    # Proves Polaris is not merely up but BOOTSTRAPPED (a fresh postgres volume
    # returns HTTP 500 from the token endpoint) and that the catalog and
    # namespace exist -- which every statement below depends on.
    local check
    check=$(duck "SELECT 1" 2>&1)
    if echo "$check" | grep -qiE "Error|Exception|Traceback"; then
      echo "PREFLIGHT: catalog not usable from DuckDB yet:" >&2
      echo "$check" | tail -3 >&2
      failed=1
    fi
  fi

  if [ "$failed" -ne 0 ]; then
    cat >&2 <<'HOWTO'

This probe needs a running, catalog-bootstrapped stack. It does NOT need any
data -- it creates its own throwaway tables -- so skip the long bootstrap and
the producers:

    python3 scripts/run.py --skip-bootstrap --skip-cdc-producer \
                           --skip-events-producer --compaction none

That brings up minio/postgres/polaris/flink, bootstraps the Polaris realm,
creates the catalog and the (empty) tables, and stops. Then re-run this probe.
HOWTO
    exit 1
  fi
  echo "preflight OK: flink-jobmanager + polaris running, catalog reachable"
}

echo "=============================================================="
echo " bucket/partition-type probe"
echo " variants: $VARIANTS"
echo "=============================================================="
preflight

for V in $VARIANTS; do
  case "$V" in
    int)      TYPE=INT ;;
    bigint)   TYPE=BIGINT ;;
    computed) TYPE="" ;;
    *) echo "unknown variant: $V" >&2; continue ;;
  esac

  echo
  echo "-------------------------------------------------------------"
  echo " VARIANT: $V   (probe_$V)"
  echo "-------------------------------------------------------------"

  CREATE_FILE=$(emit_sql "$V" "$TYPE")
  echo "--- DDL + first insert ---"
  OUT=$(run_sql "$CREATE_FILE")
  echo "$OUT" | tail -25
  # "is not running" / "no such service" are in this list because the first run
  # of this probe matched none of the SQL-level patterns and marched on for two
  # full variants against a stack that wasn't there.
  ERR_PATTERN='\[ERROR\]|Exception|Unsupported|not supported|is not running|no such service|Cannot connect'
  if echo "$OUT" | grep -qiE "$ERR_PATTERN"; then
    echo
    echo ">>> RESULT[$V]: DDL/INSERT DID NOT SUCCEED"
    echo "$OUT" | grep -iE "$ERR_PATTERN" | head -4
    RESULTS+=("$V: FLINK REJECTED or UNREACHABLE — see output above")
    continue
  fi

  echo "--- waiting 45s for the bounded insert job to checkpoint + finish ---"
  sleep 45

  UPDATE_FILE=$(emit_update_sql "$V" "$TYPE")
  echo "--- second insert (generates equality deletes via upsert) ---"
  run_sql "$UPDATE_FILE" | tail -8
  echo "--- waiting 45s ---"
  sleep 45

  echo "--- what did Iceberg actually write? ---"
  META=$(duck "SELECT content, count(*) AS files, sum(record_count) AS rows
                FROM iceberg_metadata('tenant.hesabimstb.probe_$V') GROUP BY content")
  echo "$META"
  if ! echo "$META" | grep -qi "DELETE"; then
    echo ">>> WARNING[$V]: no delete files present -- the read test below proves nothing."
    RESULTS+=("$V: INCONCLUSIVE — no equality deletes were produced")
    continue
  fi

  echo "--- the actual test: can DuckDB scan it? ---"
  SCAN=$(duck "SELECT count(*) FROM probe_$V")
  echo "$SCAN"
  if echo "$SCAN" | grep -qiE "INTERNAL Error|Expected unified vector|FatalException"; then
    RESULTS+=("$V: DuckDB CRASHED (the INT32/INT64 bug)")
  elif echo "$SCAN" | grep -qiE "Error|Exception"; then
    RESULTS+=("$V: DuckDB failed for some OTHER reason — read the output")
  else
    RESULTS+=("$V: DuckDB READ IT SUCCESSFULLY")
  fi
done

echo
echo "=============================================================="
echo " RESULTS"
echo "=============================================================="
for R in "${RESULTS[@]}"; do echo "  $R"; done
cat <<'OUTCOMES'

 OUTCOMES — what each combination means

 int CRASHED + bigint READ
     The width hypothesis is confirmed. Fix is one word: change
     `slot_bucket INT` -> `BIGINT` in 02_create_tables.sql and the CAST in
     04_cdc_ingest_users.sql. Keeps partitioning, keeps Flink SQL, no Java
     API, no Spark. Requires a re-bootstrap but nothing else.

 int CRASHED + bigint CRASHED
     Hypothesis dead. Integer width is not the trigger; any non-string column
     in the equality-delete key breaks DuckDB. Partitioning an upsert table is
     then simply incompatible with DuckDB here -> revert users to
     unpartitioned, and treat this as a headline PoC finding.

 computed REJECTED
     Flink SQL genuinely cannot do computed columns for Iceberg tables, and
     02_create_tables.sql's existing comment is correct. Hidden bucket
     partitioning would need the Java API (EnsureEventsTable already does
     exactly this via PartitionSpec.builderFor(schema).bucket(...)) or a
     one-off Spark SQL container.

 computed ACCEPTED + READ
     Best outcome: real hidden bucket partitioning, no synthetic column, and
     DuckDB-readable. Worth adopting over the materialised-column design.

 CLEANUP when you're done:
   docker compose exec -T flink-jobmanager ./bin/sql-client.sh -f \
     /opt/flink-sql-rendered/probe/cleanup.sql
OUTCOMES

{
  cat flink-sql/01_create_catalog.sql
  echo
  echo "USE CATALOG polaris_catalog;"
  echo "USE hesabimstb;"
  for V in $VARIANTS; do echo "DROP TABLE IF EXISTS probe_${V};"; done
} > "$PROBE_DIR/cleanup.sql"
echo
echo " (cleanup.sql written to $PROBE_DIR/)"
