#!/usr/bin/env bash
#
# Query the dev-iceberg PoC stack with DuckDB, without having to copy/paste
# the ATTACH incantation run.py's print_summary() prints out. Run with
# --help for full usage, modes, and a set of ready-to-paste example queries.
#
# --local mechanics, for anyone editing this: `-init FILE` (DuckDB CLI, see
# https://duckdb.org/docs/current/clients/cli/overview -- "Configuring the
# CLI") runs the ATTACH setup before handing control to the prompt; `-c "SQL"`
# (same page, the stdin/pipe example) runs one command non-interactively and
# exits. Combined (`-init FILE -c "SQL"`), the setup runs first, then the
# one-shot query, then the process exits -- this is the documented DuckDB/
# SQLite-shell-lineage CLI behavior, not a guess, though it was verified
# against the docs rather than an end-to-end local run (no network access to
# fetch the duckdb binary in the environment this script was written in) --
# if your duckdb version behaves differently, please report back.
set -euo pipefail

POC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$POC_DIR/.env"

MODE="local"
ONE_SHOT_SQL=""
SHOW_TIME=false

print_help() {
    cat <<'EOF'
Query the dev-iceberg PoC stack with DuckDB, without having to copy/paste
the ATTACH incantation run.py's print_summary() prints out. Wraps two of
the three options listed there:

  --local (default)   the local `duckdb` CLI, against the same host-published
                       ports print_summary() lists (localhost:8181 etc.)
  --container          the in-container REPL (query_console.py via
                       `docker compose run --rm duckdb-console`)

Either mode can be combined with --one-shot "<SQL>" to run a single query
and exit instead of opening a REPL.

Usage:
  ./run_duckdb.sh                                            local, interactive (default)
  ./run_duckdb.sh --local                                    same, explicit
  ./run_duckdb.sh --container                                interactive REPL inside the container
  ./run_duckdb.sh --one-shot "select count(*) from users"    local, one query, exit
  ./run_duckdb.sh --container --one-shot "select count(*) from users" --time

Options:
  --local               use the local duckdb CLI (default)
  --container           use the in-container REPL (query_console.py)
  --one-shot "<SQL>"    run a single query and exit, instead of a REPL
  --time                print elapsed wall-clock time (with --one-shot)
  -h, --help            show this help and exit

Requires: the stack already up (see run.py). For --local: the `duckdb` CLI
on PATH -- https://duckdb.org/docs/installation/. That's the standalone
binary; `pip install duckdb` is a separate Python library and does NOT
provide a `duckdb` command, so it won't satisfy this.

Example queries -- installations JOIN users on user_id, simple to complex.
Copy any of these (as-is, they're single-line) into --one-shot "<SQL>":

  MINIMUM VERSION: this needs `duckdb >= 1.5.5`. duckdb 1.5.0 through at
  least 1.5.1 crash (SIGSEGV/SIGBUS, ~90% of runs) reading `installations`
  specifically -- confirmed via lldb to be inside the iceberg extension's
  manifest_file::GetBounds, and reproduced identically on two different
  duckdb builds. `users` (same upsert config, but unpartitioned unlike
  `installations`'s PARTITIONED BY (plt)) was reliable throughout, which is
  what pointed at the partitioned-manifest-bounds code path. Confirmed fixed
  on 1.5.5 (10/10 clean runs, both threads=1 and default threading) --
  not yet bisected to the exact point release that fixed it, so don't
  casually go below 1.5.5. Check with `duckdb --version`; upgrade with
  whatever installed it (`brew upgrade duckdb`, or redownload from
  https://duckdb.org/docs/installation/). See README.md's "Known
  limitations" for the full investigation. `events` is unaffected (no
  upsert, not partitioned by the affected dimension).

  1) Sanity check the join:
     SELECT u.user_id, u.email, i.iid, i.plt FROM users u JOIN installations i ON i.user_id = u.user_id LIMIT 20;

  2) Registered installs on one platform:
     SELECT DISTINCT u.user_id, u.email, u.msisdn, i.plt, i.is_registered FROM users u JOIN installations i ON i.user_id = u.user_id WHERE i.plt = 1 AND i.is_registered = true;

  3) Multi-device users:
     SELECT u.user_id, u.email, count(*) AS installation_count FROM users u JOIN installations i ON i.user_id = u.user_id GROUP BY u.user_id, u.email HAVING count(*) > 1 ORDER BY installation_count DESC;

  4) Region + carrier filter:
     SELECT u.user_id, u.email, u.prf_rgn, i.carrier, i.plt, i.is_installed FROM users u JOIN installations i ON i.user_id = u.user_id WHERE u.prf_rgn = 'TR' AND i.carrier = 'Turk Telekom' AND i.is_installed = true;

  5) Cross-platform users:
     SELECT u.user_id, u.email, count(DISTINCT i.plt) AS platform_count, array_agg(DISTINCT i.plt) AS platforms FROM users u JOIN installations i ON i.user_id = u.user_id GROUP BY u.user_id, u.email HAVING count(DISTINCT i.plt) > 1;

  6) Latest installation per user (window function):
     SELECT * FROM (SELECT u.user_id, u.email, i.plt, i.av, i.dm, i.mnf, i.udt, row_number() OVER (PARTITION BY u.user_id ORDER BY i.udt DESC) AS rn FROM users u JOIN installations i ON i.user_id = u.user_id) latest WHERE rn = 1 AND mnf = 'Samsung' AND udt >= now() - INTERVAL 30 DAY;

  7) Anti-join -- users with zero installations:
     SELECT u.user_id, u.email, i.iid FROM users u LEFT JOIN installations i ON i.user_id = u.user_id WHERE i.iid IS NULL;

  8) Campaign segment (multi-platform, contactable, stale):
     WITH per_user AS (SELECT u.user_id, u.email, u.msisdn, count(DISTINCT i.plt) AS platform_count, max(i.udt) AS last_seen, bool_or(i.is_registered) AS any_registered FROM users u JOIN installations i ON i.user_id = u.user_id GROUP BY u.user_id, u.email, u.msisdn) SELECT * FROM per_user WHERE platform_count > 1 AND any_registered AND (email IS NOT NULL OR msisdn IS NOT NULL) AND last_seen < now() - INTERVAL 30 DAY;
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --local)
            MODE="local"
            shift
            ;;
        --container)
            MODE="container"
            shift
            ;;
        --one-shot)
            if [[ $# -lt 2 ]]; then
                echo "[run_duckdb] --one-shot requires a SQL string argument" >&2
                exit 1
            fi
            ONE_SHOT_SQL="$2"
            shift 2
            ;;
        --time)
            SHOW_TIME=true
            shift
            ;;
        -h|--help)
            print_help
            exit 0
            ;;
        *)
            echo "[run_duckdb] unknown argument: $1 (see --help)" >&2
            exit 1
            ;;
    esac
done

if [[ ! -f "$ENV_FILE" ]]; then
    echo "[run_duckdb] $ENV_FILE not found -- copy .env.example to .env first" >&2
    exit 1
fi

# --- --container: delegate entirely to the existing duckdb-console service /
# query_console.py, same as `docker compose run --rm duckdb-console` already
# documented in print_summary() -- this branch just saves typing the compose
# invocation (and, for --one-shot, the python query_console.py args). ---
if [[ "$MODE" == "container" ]]; then
    if [[ -n "$ONE_SHOT_SQL" ]]; then
        # Plain string, not an array: macOS ships bash 3.2 (Apple never
        # updated past the GPLv2 releases), and under `set -u` bash 3.2
        # throws "unbound variable" expanding "${arr[@]}" on a zero-element
        # array -- a bash 3.2-specific bug, fixed in 4.x+, that doesn't show
        # up when developing/testing against a newer bash. A plain string,
        # left unquoted below so it word-splits away to nothing when empty,
        # sidesteps it -- safe here since its only non-empty value is the
        # single flag "--time", no spaces/globbing to worry about.
        TIME_FLAG=""
        $SHOW_TIME && TIME_FLAG="--time"
        exec docker compose -f "$POC_DIR/docker-compose.yml" run --rm duckdb-console \
            python query_console.py --sql "$ONE_SHOT_SQL" $TIME_FLAG
    fi
    exec docker compose -f "$POC_DIR/docker-compose.yml" run --rm duckdb-console
fi

# --- --local (default) from here on. ---
if ! command -v duckdb >/dev/null 2>&1; then
    echo "[run_duckdb] the 'duckdb' CLI isn't on PATH." >&2
    echo "  Install it from https://duckdb.org/docs/installation/, or use --container" >&2
    echo "  instead (runs the same query_console.py, inside the stack, no local install needed)." >&2
    exit 1
fi

# Pull credentials/names from .env -- the same single source of truth run.py
# itself reads (see load_env_file() there) -- rather than hardcoding a second
# copy of POLARIS_PRINCIPAL_CLIENT_ID etc. in this script.
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

INIT_SQL="$(mktemp -t dev-iceberg-duckdb-init.XXXXXX)"
trap 'rm -f "$INIT_SQL"' EXIT

# Same ATTACH sequence as print_summary()'s option 2 -- ports are published
# to the host (see docker-compose.yml), so localhost works here exactly like
# it does from inside the containers, just swapping the internal hostnames
# (polaris/minio) for localhost.
cat > "$INIT_SQL" <<SQL
INSTALL iceberg; LOAD iceberg;
INSTALL httpfs; LOAD httpfs;
-- Iceberg manifest lists/manifests (the "snap-....avro" files under
-- metadata/) are Avro-encoded. iceberg doesn't reliably auto-load this as a
-- transitive dependency on every build -- being tested as a fix for a
-- segfault-on-any-real-scan crash (see poc/README.md "Known limitations").
INSTALL avro; LOAD avro;
CREATE OR REPLACE SECRET polaris_secret (
    TYPE iceberg,
    CLIENT_ID '${POLARIS_PRINCIPAL_CLIENT_ID}',
    CLIENT_SECRET '${POLARIS_PRINCIPAL_CLIENT_SECRET}',
    OAUTH2_SERVER_URI 'http://localhost:8181/api/catalog/v1/oauth/tokens'
);
ATTACH '${POLARIS_CATALOG_NAME}' AS tenant (
    TYPE iceberg,
    ENDPOINT 'http://localhost:8181/api/catalog',
    SECRET polaris_secret
);
USE tenant.${TENANT_APP_KEY};
SQL

if [[ -n "$ONE_SHOT_SQL" ]]; then
    if $SHOW_TIME; then
        # Coarser than query_console.py's --time (bash's own wall-clock
        # timer, not query_console.py's monotonic-clock elapsed_ms) -- fine
        # for a quick local check; use --container for the more precise one.
        time duckdb -init "$INIT_SQL" -c "$ONE_SHOT_SQL"
    else
        duckdb -init "$INIT_SQL" -c "$ONE_SHOT_SQL"
    fi
else
    echo "[run_duckdb] attaching to ${POLARIS_CATALOG_NAME} (tenant.${TENANT_APP_KEY}) -- Ctrl-D or .exit to quit"
    duckdb -init "$INIT_SQL"
fi
