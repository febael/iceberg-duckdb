#!/usr/bin/env bash
#
# Runs the three compaction strategies back to back under live CDC, sampling
# query latency and table shape throughout, and leaves three pairs of CSVs in
# ./staging/bench for comparison.
#
# ---------------------------------------------------------------------------
# THE METHODOLOGICAL POINT, because it decides whether the numbers mean anything
#
# Compaction changes the table. So if the three strategies run back to back
# against the same table, strategy 2 starts from whatever strategy 1 cleaned up,
# and strategy 3 from both. The comparison would then measure "third run" as much
# as "dirtiest-first", and the ordering alone could invent a winner.
#
# So by default this does a full reset between strategies: `down -v`, clear
# staging, re-bootstrap, replay. Every strategy sees the same starting shape and
# the same CDC stream from the same offset. That costs ~45min of bootstrap each,
# so the whole matrix is ~3 hours.
#
# --no-reset runs them back to back without resetting. Much faster (~50min), and
# genuinely useful as a smoke test that all three modes work -- but the results
# are confounded by order and should not be read as a comparison. The script
# stamps which mode was used into the output directory name so a confounded run
# can't be mistaken for a clean one later.
# ---------------------------------------------------------------------------
set -euo pipefail

cd "$(dirname "$0")/.."

MINUTES="${MINUTES:-15}"
INTERVAL="${INTERVAL:-15}"
STRATEGIES="${STRATEGIES:-java dirtiest flink}"
RESET=1

for arg in "$@"; do
  case "$arg" in
    --no-reset) RESET=0 ;;
    --help|-h)
      sed -n '2,28p' "$0" | sed 's/^# \?//'
      echo
      echo "Usage: $0 [--no-reset]"
      echo "Env: MINUTES=$MINUTES INTERVAL=$INTERVAL STRATEGIES=\"$STRATEGIES\""
      exit 0 ;;
    *) echo "unknown argument: $arg (see --help)" >&2; exit 2 ;;
  esac
done

# OUT_DIR is overridable so an interrupted matrix can be resumed into the SAME
# directory -- otherwise each invocation timestamps a new one and plot_bench.py,
# which discovers strategies by globbing queries_*.csv in one directory, would
# only ever see the strategies from the last run.
#   OUT_DIR=staging/bench/20260802T142000Z-clean STRATEGIES="dirtiest flink" ./scripts/bench_all_strategies.sh
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
# The suffix is deliberately shouty for a confounded run: these directories
# outlive the terminal session that produced them, and "which mode was this?"
# is exactly what gets forgotten before the numbers get quoted at someone.
if [ "$RESET" -eq 1 ]; then
  SUFFIX="clean"
else
  SUFFIX="CONFOUNDED-no-reset"
fi
OUT_HOST="${OUT_DIR:-staging/bench/${STAMP}-${SUFFIX}}"
# The container sees ./staging at /staging (see the duckdb-console volume), so
# the container-side path is the host path with `staging/` swapped for /staging/.
# That mapping only holds for paths under staging/ -- anywhere else and the
# container would write somewhere the host never sees, losing every sample.
case "$OUT_HOST" in
  staging/*) ;;
  *) echo "OUT_DIR must be under staging/ (it is the only host dir the sampler" >&2
     echo "container can write to -- see duckdb-console's ./staging:/staging mount)." >&2
     echo "Got: $OUT_HOST" >&2
     exit 2 ;;
esac
OUT_CONTAINER="/staging/${OUT_HOST#staging/}"
mkdir -p "$OUT_HOST"

echo "=============================================================="
echo " compaction strategy benchmark"
echo "   strategies : $STRATEGIES"
echo "   per run    : ${MINUTES}min, sampling every ${INTERVAL}s"
echo "   reset      : $([ "$RESET" -eq 1 ] && echo 'yes (fresh bootstrap per strategy)' \
                         || echo 'NO -- results are order-confounded')"
echo "   output     : $OUT_HOST"
echo "=============================================================="

# One build up front. Doing it per strategy would waste ~10min x3 and, worse,
# a mid-matrix rebuild would mean the strategies didn't all run the same code.
echo
echo "--- building images once (so all strategies run identical code) ---"
docker compose build compact-users compact-installations compact-events bootstrap duckdb-console

# PREFLIGHT. Everything below this line is cheap; everything after the first
# bootstrap is not. This exists because the sampler was once invoked for the
# first time at the END of a 45-minute bootstrap, and failed instantly with
# `can't open file '/app/bench_compaction.py'` -- the script wasn't in the image
# (scripts/Dockerfile copied an explicit file list) and the output directory
# wasn't mounted (duckdb-console had no ./staging volume). Both are one-second
# checks. Neither was checked until 45 minutes in.
echo
echo "--- preflight: can the sampler actually run and write? ---"
docker compose run --rm -T duckdb-console python bench_compaction.py --help > /dev/null \
  || { echo "PREFLIGHT FAILED: bench_compaction.py is not runnable in the duckdb-console image." >&2
       echo "  Is it COPYed by scripts/Dockerfile? Did the build above succeed?" >&2
       exit 1; }
docker compose run --rm -T duckdb-console \
  python -c "import os,sys; p='${OUT_CONTAINER}/.preflight'; os.makedirs(os.path.dirname(p),exist_ok=True); open(p,'w').write('ok')" \
  || { echo "PREFLIGHT FAILED: cannot write to ${OUT_CONTAINER} inside the container." >&2
       echo "  Does duckdb-console mount ./staging:/staging in docker-compose.yml?" >&2
       exit 1; }
[ -f "${OUT_HOST}/.preflight" ] \
  || { echo "PREFLIGHT FAILED: the container wrote ${OUT_CONTAINER}/.preflight but it did not" >&2
       echo "  appear at ${OUT_HOST}/.preflight on the host -- the mount is not the bind mount" >&2
       echo "  we think it is, so results would be discarded when the container exits." >&2
       exit 1; }
rm -f "${OUT_HOST}/.preflight"
echo "preflight OK: sampler runs, and container writes land on the host"

for STRATEGY in $STRATEGIES; do
  echo
  echo "=============================================================="
  echo " strategy: $STRATEGY"
  echo "=============================================================="

  if [ "$RESET" -eq 1 ]; then
    echo "--- resetting: down -v + clearing staging (NOT cleared by down -v: bind mount) ---"
    docker compose down -v
    # Preserve results from earlier strategies in this same matrix -- they live
    # under staging/bench, which is inside the tree being cleared.
    find staging/cdc staging/events staging/.offsets -type f -delete 2>/dev/null || true
    # Deliberately NOT --build: the images were built once above, and passing
    # --build here would rebuild before every strategy. That defeats the whole
    # point of the single build -- any source edit made mid-matrix (which is
    # exactly when you notice something worth fixing) would silently land in the
    # later strategies only, so they would no longer be running identical code
    # and the comparison would be measuring the edit as much as the strategy.
    echo "--- full cold start with --compaction $STRATEGY ---"
    python3 scripts/run.py --compaction "$STRATEGY"
  else
    echo "--- switching compaction mode in place (no reset) ---"
    docker compose stop compact-users compact-installations compact-events 2>/dev/null || true
    case "$STRATEGY" in
      java)     SWEEP=false; STRAT=threshold ;;
      dirtiest) SWEEP=false; STRAT=dirtiest ;;
      flink)    SWEEP=true;  STRAT=threshold ;;
      none)     SWEEP=false; STRAT=threshold ;;
    esac
    if [ "$STRATEGY" != "none" ]; then
      COMPACTION_SWEEP_ONLY=$SWEEP COMPACTION_STRATEGY=$STRAT \
        docker compose --profile compaction up -d
    fi
    echo "NOTE: --no-reset cannot enable Flink's post-commit compaction, which is"
    echo "      injected into the ingestion SQL at submission time. A 'flink' run"
    echo "      here measures the sweep daemons only. Use a reset run for flink."
  fi

  echo "--- sampling for ${MINUTES}min ---"
  # No `-e VAR` pass-throughs: the duckdb-console service already declares every
  # variable the sampler needs, interpolated from .env. `-e VAR` with no value
  # forwards the HOST shell's value, which is normally unset here -- so it can
  # override a correct value with an empty one. -T because this is scripted, not
  # interactive, and the service sets tty: true for the REPL use case.
  docker compose run --rm -T \
    duckdb-console python bench_compaction.py \
      --strategy "$STRATEGY" \
      --minutes "$MINUTES" \
      --interval "$INTERVAL" \
      --out-dir "$OUT_CONTAINER"

  echo "--- capturing compaction logs for $STRATEGY ---"
  for svc in compact-users compact-installations compact-events; do
    docker compose logs --no-color "$svc" > "$OUT_HOST/${svc}_${STRATEGY}.log" 2>/dev/null || true
  done
  # The [compact-metrics] lines are the parseable subset -- one file per strategy
  # so the plot script doesn't have to filter noise out of full container logs.
  grep -h "compact-metrics" "$OUT_HOST"/compact-*_"${STRATEGY}".log \
    > "$OUT_HOST/metrics_${STRATEGY}.log" 2>/dev/null || true
done

echo
echo "=============================================================="
echo " done. results in $OUT_HOST"
ls -la "$OUT_HOST"
echo
echo " plot with:"
echo "   python3 scripts/plot_bench.py $OUT_HOST"
echo "=============================================================="
