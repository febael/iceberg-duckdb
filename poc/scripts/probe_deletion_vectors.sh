#!/usr/bin/env bash
#
# Probe: is the deletion-vector direction open to us at all?
#
# WHY THIS EXISTS
# ---------------
# The plan under consideration is two-tier compaction, GC-style: a cheap
# frequent pass that converts equality deletes into a read-efficient form, and
# an expensive infrequent pass that rewrites data files. Iceberg is building
# exactly this as the Flink TableMaintenance `ConvertEqualityDeletes` task,
# which resolves equality deletes into DELETION VECTORS.
#
# Deletion vectors are format-version 3. Our tables are v2
# (flink-sql/02_create_tables.sql lines 59 and 183). So before anyone writes a
# line of conversion logic, two things have to be true, and neither is known:
#
#   1. Flink 1.20 + iceberg 1.11.0 can CREATE and WRITE a v3 upsert table.
#   2. DuckDB's iceberg extension can READ the result.
#
# (2) is the one that kills the direction if it fails. Converting equality
# deletes into something DuckDB cannot read would take tables that are merely
# slow and make them unreadable -- which is precisely what happened when
# `users` was first partitioned, and it cost days. DuckDB crashed outright on a
# 32-bit partition column; assuming it handles Puffin-encoded roaring bitmaps
# would be the same mistake in a new costume.
#
# WHAT THIS IS NOT
# ----------------
# NOT a performance test. Six rows measure nothing. The question here is
# strictly "does it work", and performance only becomes worth measuring if the
# answer is yes. Do not read the timings.
#
# HOW DELETES ARE PRODUCED
# ------------------------
# Same trick as probe_bucket_partition.sh: with write.upsert.enabled, Flink's
# BaseDeltaTaskWriter emits a delete key for EVERY row it writes, not only for
# updates. So an INSERT followed by a second INSERT on the same primary keys
# produces real equality deletes plus real position deletes (v2) or deletion
# vectors (v3), with no need to drive an actual DELETE statement.
#
# THE ONLY DIFFERENCE BETWEEN VARIANTS IS format-version
# ------------------------------------------------------
# Both use the production shape -- PARTITIONED BY (slot_bucket BIGINT), upsert,
# hash distribution -- because that shape is already known to read correctly
# under v2. Holding it fixed means anything that changes is attributable to the
# format version and nothing else.
#
#   v2   format-version 2  -> equality deletes + position delete files (control)
#   v3   format-version 3  -> equality deletes + deletion vectors (.puffin)
#
# Read the OUTCOMES section at the bottom for what each result implies.

set -uo pipefail   # NOT -e: a variant failing is a RESULT, not a reason to stop

cd "$(dirname "$0")/.."

PROBE_DIR="flink-sql-rendered/probe"
mkdir -p "$PROBE_DIR"

VARIANTS="${VARIANTS:-v2 v3}"
RESULTS=()

emit_sql() {
  local variant="$1" fmt="$2" tbl="probe_dv_$1" file="$PROBE_DIR/dv_$1.sql"
  {
    cat flink-sql/01_create_catalog.sql
    echo
    echo "USE CATALOG polaris_catalog;"
    echo "USE hesabimstb;"
    echo "DROP TABLE IF EXISTS ${tbl};"
    echo
    cat <<SQL
CREATE TABLE ${tbl} (
  user_id     STRING,
  slot        BIGINT,
  email       STRING,
  slot_bucket BIGINT,
  PRIMARY KEY (user_id, slot_bucket) NOT ENFORCED
) PARTITIONED BY (slot_bucket) WITH (
  'format-version' = '${fmt}',
  'write.upsert.enabled' = 'true',
  'write.distribution-mode' = 'hash'
);
SQL
    echo
    echo "SET 'execution.runtime-mode' = 'streaming';"
    echo "SET 'execution.checkpointing.interval' = '5s';"
    echo "SET 'pipeline.name' = 'probe-dv-${variant}';"
    echo
    cat <<SQL
INSERT INTO ${tbl}
  VALUES ('u1',1,'a@x.com',CAST(MOD(1,6) AS BIGINT)),('u2',2,'b@x.com',CAST(MOD(2,6) AS BIGINT)),
         ('u3',3,'c@x.com',CAST(MOD(3,6) AS BIGINT)),('u4',4,'d@x.com',CAST(MOD(4,6) AS BIGINT)),
         ('u5',5,'e@x.com',CAST(MOD(5,6) AS BIGINT)),('u6',6,'f@x.com',CAST(MOD(6,6) AS BIGINT));
SQL
  } > "$file"
  echo "$file"
}

emit_update_sql() {
  local variant="$1" tbl="probe_dv_$1" file="$PROBE_DIR/dv_${1}_update.sql"
  {
    cat flink-sql/01_create_catalog.sql
    echo
    echo "USE CATALOG polaris_catalog;"
    echo "USE hesabimstb;"
    echo "SET 'execution.runtime-mode' = 'streaming';"
    echo "SET 'execution.checkpointing.interval' = '5s';"
    echo "SET 'pipeline.name' = 'probe-dv-${variant}-update';"
    echo
    cat <<SQL
INSERT INTO ${tbl}
  VALUES ('u1',1,'CHANGED1@x.com',CAST(MOD(1,6) AS BIGINT)),
         ('u2',2,'CHANGED2@x.com',CAST(MOD(2,6) AS BIGINT)),
         ('u3',3,'CHANGED3@x.com',CAST(MOD(3,6) AS BIGINT));
SQL
  } > "$file"
  echo "$file"
}

run_sql() {
  local host_file="$1"
  local container_file="/opt/flink-sql-rendered/probe/$(basename "$host_file")"
  docker compose exec -T flink-jobmanager ./bin/sql-client.sh -f "$container_file" 2>&1
}

duck() {
  docker compose run --rm -T duckdb-console python query_console.py --sql "$1" 2>&1
}

preflight() {
  # Copied in spirit from probe_bucket_partition.sh, which learned this the hard
  # way: with the stack down, `docker compose run duckdb-console` quietly starts
  # minio/postgres/polaris via depends_on and creates fresh volumes, so a missing
  # stack presents as a Polaris fault and the probe reports nonsense.
  local failed=0
  for svc in flink-jobmanager polaris; do
    if ! docker compose ps --status running --services 2>/dev/null | grep -qx "$svc"; then
      echo "PREFLIGHT: $svc is not running." >&2
      failed=1
    fi
  done
  if [ "$failed" -eq 0 ]; then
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
data -- it creates its own throwaway tables -- so skip the bootstrap and the
producers:

    python3 scripts/run.py --skip-bootstrap --skip-cdc-producer \
                           --skip-events-producer --compaction none

Then re-run this probe.
HOWTO
    exit 1
  fi
  echo "preflight OK: flink-jobmanager + polaris running, catalog reachable"
}

echo "=============================================================="
echo " deletion-vector probe"
echo " variants: $VARIANTS"
echo "=============================================================="
preflight

for V in $VARIANTS; do
  case "$V" in
    v2) FMT=2 ;;
    v3) FMT=3 ;;
    *) echo "unknown variant: $V" >&2; continue ;;
  esac

  TBL="probe_dv_$V"
  echo
  echo "-------------------------------------------------------------"
  echo " VARIANT: $V   (format-version $FMT, table $TBL)"
  echo "-------------------------------------------------------------"

  echo "--- DDL + first insert ---"
  OUT=$(run_sql "$(emit_sql "$V" "$FMT")")
  echo "$OUT" | tail -25
  ERR_PATTERN='\[ERROR\]|Exception|Unsupported|not supported|is not running|no such service|Cannot connect'
  if echo "$OUT" | grep -qiE "$ERR_PATTERN"; then
    echo
    echo ">>> RESULT[$V]: DDL/INSERT DID NOT SUCCEED"
    echo "$OUT" | grep -iE "$ERR_PATTERN" | head -4
    # For v3 specifically this is the most likely failure and it is decisive:
    # if Flink cannot write v3, ConvertEqualityDeletes is unreachable no matter
    # what DuckDB can read.
    RESULTS+=("$V: FLINK REJECTED format-version $FMT — see output above")
    continue
  fi

  echo "--- waiting 45s for the bounded insert job to checkpoint + finish ---"
  sleep 45

  echo "--- second insert (same PKs -> upsert -> deletes) ---"
  OUT=$(run_sql "$(emit_update_sql "$V")")
  echo "$OUT" | tail -15
  if echo "$OUT" | grep -qiE "$ERR_PATTERN"; then
    echo ">>> RESULT[$V]: UPDATE INSERT FAILED"
    RESULTS+=("$V: update insert failed — no deletes produced, read result meaningless")
    continue
  fi
  sleep 45

  echo
  echo "--- what delete artifacts exist? ---"
  # The discriminator: a deletion vector is stored in a Puffin blob, so its
  # file_path ends .puffin. A v2 position delete is a .parquet file. If v3 was
  # accepted but the delete files are still .parquet, Flink created a v3 table
  # and then wrote v2-style deletes into it -- which would mean the conversion
  # target does not exist yet and the whole plan needs rethinking.
  META=$(duck "SELECT status, content,
                      CASE WHEN file_path LIKE '%.puffin' THEN 'PUFFIN (deletion vector)'
                           WHEN file_path LIKE '%.parquet' THEN 'parquet'
                           ELSE 'other' END AS kind,
                      count(*) AS files, sum(record_count) AS rows
               FROM iceberg_metadata('tenant.hesabimstb.${TBL}')
               WHERE status IN ('ADDED','EXISTING')
               GROUP BY 1,2,3 ORDER BY 1,2,3")
  echo "$META"

  HAS_PUFFIN=no
  echo "$META" | grep -qi "PUFFIN" && HAS_PUFFIN=yes

  echo
  echo "--- can DuckDB read it? ---"
  # Sentinel-wrapped rather than a bare count(*): the classification below greps
  # the output, and a bare number is matched by any stray digit in the box
  # drawing or a timing line (0.6 would read as a 6). 'ROWCOUNT=6' cannot be
  # produced by accident.
  CNT=$(duck "SELECT 'ROWCOUNT=' || count(*) AS probe FROM tenant.hesabimstb.${TBL}")
  echo "$CNT"
  ROWS=$(duck "SELECT user_id, email FROM tenant.hesabimstb.${TBL} ORDER BY user_id")
  echo "$ROWS"

  # Six rows in, three updated in place. Anything other than 6 means deletes
  # were applied wrongly -- 9 would mean they were not applied at all, which is
  # a correctness failure that looks like success if you only check for a crash.
  if echo "$CNT$ROWS" | grep -qiE "Error|Exception|Traceback"; then
    RESULTS+=("$V: puffin=$HAS_PUFFIN — DUCKDB CANNOT READ (error above)")
  elif echo "$CNT" | grep -q 'ROWCOUNT=6'; then
    if echo "$ROWS" | grep -q "CHANGED1"; then
      RESULTS+=("$V: puffin=$HAS_PUFFIN — READ OK, 6 rows, updates visible")
    else
      RESULTS+=("$V: puffin=$HAS_PUFFIN — 6 rows but updates NOT visible (stale reads)")
    fi
  else
    RESULTS+=("$V: puffin=$HAS_PUFFIN — WRONG COUNT (expected 6) — deletes misapplied")
  fi
done

echo
echo "=============================================================="
echo " RESULTS"
echo "=============================================================="
for R in "${RESULTS[@]}"; do echo "  $R"; done

cat <<'OUTCOMES'

==============================================================
 OUTCOMES -- what each result means
==============================================================

v3 REJECTED BY FLINK
    Direction closed at the first gate. ConvertEqualityDeletes needs a v3
    table and we cannot produce one on Flink 1.20 + iceberg 1.11.0. Options
    become: upgrade the Flink iceberg runtime, or implement minor compaction
    ourselves against v2 position deletes via RowDelta. The second is
    unglamorous and entirely within reach -- position deletes already give
    most of the read benefit; deletion vectors are an encoding improvement on
    top, not the source of the win.

v3 WRITES, puffin=no
    Flink accepted format-version 3 but is still writing parquet position
    deletes. There is nothing to convert TO yet. Same fallback as above, and
    worth confirming against the iceberg release notes before concluding.

v3 WRITES puffin=yes, DUCKDB CANNOT READ
    The decisive negative, and the reason this probe exists. Converting
    equality deletes to DVs would make the tables unreadable by our query
    engine -- strictly worse than the slow reads we have now. Either the
    serving layer stops being DuckDB-on-Iceberg (see bench_duckdb_replica.py,
    which sidesteps Iceberg reads entirely), or minor compaction targets v2
    position deletes instead.

v3 WRITES puffin=yes, READ OK
    Direction open. THEN measure performance, which this probe deliberately
    does not: build a table with millions of rows and real delete pressure and
    compare DV reads against equality-delete reads. Only that comparison
    justifies the work, because the entire premise is that equality-delete
    application is the bottleneck -- 486s for a count(*) on installations.

v2 CONTROL FAILS
    Something is wrong with the probe or the stack, not with v3. Every v3
    result above is uninterpretable until the control passes; v2 upsert reads
    are known to work since the BIGINT fix.
OUTCOMES
