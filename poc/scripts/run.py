#!/usr/bin/env python3
"""
Single entry point for the dev-iceberg PoC: brings up the stack, cold-fills
Users/Installations from the real Mongo snapshot, starts the CDC/event
replay at a chosen speed, and submits the Flink ingestion jobs at a chosen
checkpoint interval. Once everything is live it prints a summary and exits
-- it does NOT drop into a DuckDB console itself (see print_summary() for
how to query the stack afterwards, on your own schedule; the stack keeps
running in the background either way).

Runs on the HOST (not in a container) -- it drives `docker compose` itself.
Requires: Docker + Docker Compose v2 on PATH, run from anywhere (the compose
project directory is resolved relative to this file).

Usage:
  python3 run.py                                  # defaults: speed=1.0, checkpoint=60s
  python3 run.py --speed 2.5 --checkpoint-interval 30s
  python3 run.py --speed 0.5 --checkpoint-interval 15s --skip-bootstrap
  python3 run.py --build                          # rebuild all images (after editing any Dockerfile, java-tools/, or scripts/*.py)
  python3 run.py --stop                            # pause ingestion: stop the 3 Flink jobs with a
                                                    # savepoint + gracefully stop both producers
  python3 run.py --resume                          # resume ingestion from --stop's saved state

--stop/--resume pause and resume ingestion WITHOUT redoing the cold-start
bootstrap or replaying the CDC/events streams from scratch -- see
cmd_stop()/render_ingest_sql()'s docstrings for exactly what state is
captured and how it's restored. Polaris now persists its catalog/table
registrations to Postgres (POLARIS_PERSISTENCE_TYPE=relational-jdbc, see
docker-compose.yml's postgres/polaris-bootstrap services) rather than in
memory, so --stop/--resume works across a full `docker compose down`
(without `-v`) too, not just `stop`/`start` -- the one thing that still
resets everything, Polaris included, is `docker compose down -v` (removes
the postgres-data/flink-state/minio-data volumes), which is the documented
"nuke it" command in print_summary()'s output.

What this does NOT do yet: dynamic/accumulation-based checkpointing (a
min/max interval that adapts to backlog, bounded by tenant QoS). Only a
single static --checkpoint-interval is supported today -- see the project's
experiment-plan doc for the dynamic-checkpointing design.
"""
import argparse
import json
import os
import re
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

POC_DIR = Path(__file__).resolve().parent.parent  # poc/
FLINK_SQL_DIR = POC_DIR / "flink-sql"
FLINK_SQL_RENDERED_DIR = POC_DIR / "flink-sql-rendered"
STAGING_DIR = POC_DIR / "staging"  # host side of the ./staging:/staging mount, see docker-compose.yml

# Where each producer writes, and the one Flink source table reading each
# back (flink-sql/03_create_file_sources.sql) -- used by clear_staging() to
# wipe only the directories for producers that are actually about to run.
PRODUCER_STAGING_SUBDIRS = {
    "cdc": [STAGING_DIR / "cdc" / "user", STAGING_DIR / "cdc" / "installation"],
    "events": [STAGING_DIR / "events"],
}

# Tenant QoS bounds this org has agreed to allow for checkpoint interval,
# regardless of static or (future) dynamic mode -- see ARCHITECTURE.md.
CHECKPOINT_MIN_SECONDS = 5
CHECKPOINT_MAX_SECONDS = 600  # 10 min

# Every service in docker-compose.yml with a `build:` key. `docker compose
# up`/`run` both reuse an already-tagged image and silently ignore Dockerfile
# or build-context changes (including scripts/*.py, requirements.txt) unless
# a rebuild is explicitly requested -- see --build below.
BUILDABLE_SERVICES = [
    "flink-jobmanager", "flink-taskmanager",
    "bootstrap", "cdc-producer", "events-producer", "retention", "duckdb-console",
    "ensure-events-table",
    "compact-users", "compact-installations", "compact-events",
    "make-rehearsal-dataset",
]

SPEED_MIN = 0.1
SPEED_MAX = 5.0

# 04-06 each only `USE CATALOG polaris_catalog`, assuming something earlier
# in the *same* Flink SQL Client session already `CREATE`d it -- true when
# everything runs in one file, but ingest_combined.sql is run by its own,
# separate `sql-client.sh -f` invocation (register_catalog_and_tables()
# used a different one to create the catalog+tables, and bootstrap runs as
# a completely different container in between) -- a brand-new session with
# nothing registered. Without re-registering it here, that USE CATALOG
# fails with "A catalog with name [polaris_catalog] does not exist."
# Re-running 01 in this new session is safe: it only errors on a *second*
# CREATE CATALOG in the *same* session (see 01_create_catalog.sql's own
# comment), and CREATE DATABASE IF NOT EXISTS is idempotent by design.
CATALOG_REGISTRATION_FILE = "01_create_catalog.sql"

INGEST_TEMPLATES = [
    "04_cdc_ingest_users.sql",
    "05_cdc_ingest_installations.sql",
    "06_ingest_events.sql",
]

# Maps each ingestion template to (a) the fixed `pipeline.name` baked into
# that template (see the template's own SET comment) and (b) the resume-state
# key used to remember/restore its savepoint. Keeping this as one dict avoids
# three near-identical if/elif blocks in render_ingest_sql().
TEMPLATE_JOB_KEYS = {
    "04_cdc_ingest_users.sql": ("users", "dev-iceberg-users"),
    "05_cdc_ingest_installations.sql": ("installations", "dev-iceberg-installations"),
    "06_ingest_events.sql": ("events", "dev-iceberg-events"),
}

# --- Compaction routes -------------------------------------------------------
# Two independent implementations, selected by --compaction:
#
#   flink  Iceberg 1.11's Flink maintenance framework, attached to the ingestion
#          job's post-commit topology. No new runtime, no new container -- the
#          Flink job you're already running does the compaction. Configured
#          purely through SQL, injected by render_ingest_sql().
#   java   The standalone CompactTable daemons (java-tools/.../CompactTable.java),
#          built on plain iceberg-core. Independent of Flink entirely. Works on
#          an idle table. Picks partitions by fragmentation (worst file count).
#   dirtiest
#          Same daemons and same executor as `java`, but a different SCHEDULING
#          policy: rank partitions by delete pressure (delete rows / data rows)
#          and rewrite only the single worst one per pass, then re-rank. The
#          distinction matters because file count and delete pressure are
#          different problems -- a partition with 40 clean well-sized files is
#          fragmented but cheap to read, while one with 3 files carrying 500k
#          equality-delete rows is what makes queries slow, and file-count
#          ordering services the wrong one first.
#   none   Neither. Small files and delete files accumulate unchecked.
COMPACTION_MODES = ("flink", "java", "dirtiest", "none")

# Which modes run the standalone daemons, and how each configures them.
# (mode -> (COMPACTION_SWEEP_ONLY, COMPACTION_STRATEGY))
COMPACTION_DAEMON_CONFIG = {
    "flink": ("true", "threshold"),    # sweep only; Flink does the rewriting
    "java": ("false", "threshold"),
    "dirtiest": ("false", "dirtiest"),
}
COMPACTION_SERVICES = ["compact-users", "compact-installations", "compact-events"]

# Session-level SETs for the Flink route. These reach FlinkWriteConf /
# FlinkMaintenanceConfig through IcebergTableSink's `.flinkConf(readableConfig)`.
#
# `table.exec.iceberg.use-v2-sink` is the one that silently decides everything:
# it defaults to FALSE, and with the default Flink SQL builds the legacy
# FlinkSink, which has no post-commit topology at all -- so compaction simply
# never happens, with no error. (Iceberg's own flink-maintenance.md documents
# this key as `table.exec.iceberg.use.v2.sink` with dots. That spelling is a
# typo and is itself a silent no-op. The code says dashes.)
#
# Leaving the schedule keys at their defaults would still work -- unlike the
# raw Java builder, the SQL path always applies all four schedule predicates
# (commit-count 10 / data-file-count 1000 / 100GB / 600s, OR'd). They're set
# explicitly here so the cadence is visible rather than implied.
FLINK_COMPACTION_SESSION_SETS = [
    ("table.exec.iceberg.use-v2-sink", "true"),
    ("table.dynamic-table-options.enabled", "true"),
    ("flink-maintenance.rewrite.enabled", "true"),
    ("flink-maintenance.rewrite.schedule.data-file-count", "{schedule_data_file_count}"),
    ("flink-maintenance.rewrite.schedule.interval-second", "{schedule_interval_seconds}"),
    ("flink-maintenance.rewrite.partial-progress.enabled", "true"),
]

# Planner knobs for the Flink route. These must NOT be sent as session SETs.
#
# RewriteDataFilesConfig.properties() filters `writeProperties` only -- it never
# looks at readableConfig (compare LockConfig.properties() at the same tag,
# which merges both; the asymmetry looks like an oversight, but it is what the
# code does). So a `SET 'flink-maintenance.rewrite.target-file-size-bytes'` is
# accepted by the session, forwarded nowhere, and silently ignored. Nothing
# warns you: the prefix-strip in properties() passes any key through to the
# planner, and the planner reads named keys with PropertyUtil defaults and
# never validates. A typo and a wrong-channel key look identical -- i.e. like
# success.
#
# Delivering them as a dynamic-table-options hint on the INSERT puts them in
# writeProps, which is the channel that actually reaches the planner.
FLINK_COMPACTION_TABLE_OPTIONS = [
    ("flink-maintenance.rewrite.target-file-size-bytes", "{target_file_size_bytes}"),
    ("flink-maintenance.rewrite.delete-file-threshold", "{delete_file_threshold}"),
    ("flink-maintenance.rewrite.min-input-files", "{min_input_files}"),
]

FLINK_REST_BASE = "http://localhost:8081"
# Bind-mounted into both flink-jobmanager and flink-taskmanager at
# /opt/flink-state (see docker-compose.yml) -- the host side lets run.py
# read/write its own small resume-state JSON alongside Flink's own
# checkpoint/savepoint files without needing a container exec.
FLINK_STATE_DIR = POC_DIR / "flink-state"
RESUME_STATE_FILE = FLINK_STATE_DIR / "resume_state.json"
SAVEPOINTS_TARGET_DIR = "file:///opt/flink-state/savepoints"  # container-side path Flink writes to


def log(msg):
    print(f"[run.py] {msg}", flush=True)


def parse_checkpoint_interval(value: str) -> str:
    m = re.fullmatch(r"(\d+)(s|ms|m)", value.strip())
    if not m:
        raise argparse.ArgumentTypeError(
            f"'{value}' isn't a Flink duration like '60s', '30s', '15s', '5m'"
        )
    amount, unit = int(m.group(1)), m.group(2)
    seconds = amount / 1000 if unit == "ms" else amount * (60 if unit == "m" else 1)
    if not (CHECKPOINT_MIN_SECONDS <= seconds <= CHECKPOINT_MAX_SECONDS):
        raise argparse.ArgumentTypeError(
            f"'{value}' ({seconds:.0f}s) is outside the allowed tenant QoS "
            f"range [{CHECKPOINT_MIN_SECONDS}s, {CHECKPOINT_MAX_SECONDS}s]"
        )
    return value.strip()


def checkpoint_interval_seconds(value: str) -> float:
    """Numeric seconds for an already-validated --checkpoint-interval string.
    parse_checkpoint_interval() computes the same number to range-check it but
    returns the original string (it's passed through to Flink SQL verbatim);
    this is for the places that need to do arithmetic with it, currently the
    default drain settle period."""
    m = re.fullmatch(r"(\d+)(s|ms|m)", value.strip())
    if not m:
        return 60.0
    amount, unit = int(m.group(1)), m.group(2)
    return amount / 1000 if unit == "ms" else amount * (60 if unit == "m" else 1)


def parse_speed(value: str) -> float:
    f = float(value)
    if not (SPEED_MIN <= f <= SPEED_MAX):
        raise argparse.ArgumentTypeError(f"speed must be between {SPEED_MIN} and {SPEED_MAX}, got {f}")
    return f


def compose(*args, check=True, capture=False, quiet=False):
    # quiet=True suppresses the "$ docker compose ..." echo -- only for calls
    # made in a polling loop (see producer_running()), where echoing every
    # iteration would bury the actual progress log under hours of noise.
    cmd = ["docker", "compose", *args]
    if not quiet:
        log("$ " + " ".join(cmd))
    # DOCKER_CLI_HINTS=false: suppresses Docker Desktop's "What's next: ..."
    # ad/tips block that otherwise prints after most `up`/`build` calls --
    # pure noise for a scripted run, no functional effect.
    env = {**os.environ, "DOCKER_CLI_HINTS": "false"}
    if capture:
        return subprocess.run(cmd, cwd=POC_DIR, check=check, capture_output=True, text=True, env=env)
    return subprocess.run(cmd, cwd=POC_DIR, check=check, env=env)


def run_polaris_bootstrap():
    """Runs the one-off `polaris-bootstrap` service (seeds the root principal
    into Postgres) -- must happen before `polaris` connects to a fresh
    database. docker-compose.yml's own comment claims this is safe to run on
    every invocation because Apache Polaris's admin-tool docs describe
    `bootstrap` as a no-op against an already-bootstrapped realm -- that
    claim turned out to be wrong in practice (confirmed the hard way): the
    actual tool raises `IllegalArgumentException: It appears this metastore
    manager has already been bootstrapped. To continue bootstrapping, please
    first purge the metastore with the 'purge' command` and exits non-zero,
    which made every *second* `run.py` invocation against the same
    Postgres-backed metastore (i.e. anything short of `docker compose down
    -v`) fail here, even though nothing is actually wrong -- the realm is
    correctly bootstrapped already, from the first run.

    So: run it with check=False, and only tolerate a failure whose output
    contains that specific "already been bootstrapped" message -- any other
    failure (bad credentials, Postgres unreachable, a genuinely new error)
    still stops the script loudly, since silently swallowing all bootstrap
    failures would be worse than the bug this works around.
    """
    result = compose("run", "--rm", "polaris-bootstrap", check=False, capture=True)
    if result.returncode == 0:
        log("polaris-bootstrap: realm seeded (first run against this metastore)")
        return
    output = (result.stdout or "") + (result.stderr or "")
    if "already been bootstrapped" in output:
        log("polaris-bootstrap: realm already bootstrapped from an earlier run -- continuing "
            "(see run_polaris_bootstrap()'s docstring for why this is expected, not an error)")
        return
    print(output, file=sys.stderr)
    raise SystemExit(
        f"polaris-bootstrap failed (exit {result.returncode}) with an error that isn't the "
        f"known/expected 'already bootstrapped' one -- see output above, not safe to continue"
    )


def wait_for_tcp(host: str, port: int, timeout_s: int, what: str):
    log(f"waiting for {what} ({host}:{port}) ...")
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                log(f"{what} is up")
                return
        except OSError as e:
            last_err = e
            time.sleep(2)
    raise SystemExit(f"timed out waiting for {what} ({host}:{port}): {last_err}")


def concat_sql_files(paths, out_path):
    """Flink's sql-client.sh silently ignores every `-f` occurrence but the
    first (confirmed against CliOptionsParser.checkUrl(), which does
    urls.get(0) after collecting all -f values) -- so anything meant to run
    in one session/catalog context has to be a single file, not multiple -f
    flags. 02-06 all assume 01's `CREATE CATALOG` is still registered in the
    same session (they only `USE CATALOG`, never re-`CREATE` it), so this is
    not optional stitching -- it's required for them to work at all."""
    parts = []
    for p in paths:
        parts.append(f"-- ==== {p.name} ====\n")
        parts.append(p.read_text())
        parts.append("\n")
    out_path.write_text("".join(parts))


def flink_compaction_sql(env: dict) -> str:
    """The SQL block that turns on Flink's post-commit compaction, injected into
    each ingestion template by render_ingest_sql().

    Values come from .env so both compaction routes are tuned from one place --
    the Flink route and the Java route read the same
    COMPACTION_TARGET_FILE_SIZE_BYTES etc., so switching --compaction doesn't
    silently change the target layout.
    """
    subs = {
        "target_file_size_bytes": env.get("COMPACTION_TARGET_FILE_SIZE_BYTES", "536870912"),
        "delete_file_threshold": env.get("FLINK_COMPACTION_DELETE_FILE_THRESHOLD", "1"),
        "min_input_files": env.get("COMPACTION_MIN_INPUT_FILES", "5"),
        "schedule_data_file_count": env.get("FLINK_COMPACTION_SCHEDULE_DATA_FILE_COUNT", "200"),
        "schedule_interval_seconds": env.get("FLINK_COMPACTION_SCHEDULE_INTERVAL_SECONDS", "600"),
    }
    lines = [
        "",
        "-- === Flink post-commit compaction (injected by run.py --compaction flink) ===",
        "-- Iceberg 1.11 maintenance framework, running inside THIS ingestion job's",
        "-- post-commit topology. No extra container, no Spark. See run.py's",
        "-- FLINK_COMPACTION_SESSION_SETS comment for why use-v2-sink is load-bearing.",
    ]
    for key, value in FLINK_COMPACTION_SESSION_SETS:
        lines.append(f"SET '{key}' = '{value.format(**subs)}';")
    lines.append("")
    return "\n".join(lines)


def flink_compaction_hint(env: dict) -> str:
    """The dynamic-table-options hint appended to `INSERT INTO <table>`.

    Carries the planner knobs that a session SET cannot deliver -- see
    FLINK_COMPACTION_TABLE_OPTIONS' comment. If the hint syntax or the option
    channel were wrong, Flink fails loudly at job submission, which is the
    behaviour we want: the alternative (a SET that goes nowhere) fails silently.
    """
    subs = {
        "target_file_size_bytes": env.get("COMPACTION_TARGET_FILE_SIZE_BYTES", "536870912"),
        "delete_file_threshold": env.get("FLINK_COMPACTION_DELETE_FILE_THRESHOLD", "1"),
        "min_input_files": env.get("COMPACTION_MIN_INPUT_FILES", "5"),
    }
    opts = ", ".join(f"'{k}'='{v.format(**subs)}'" for k, v in FLINK_COMPACTION_TABLE_OPTIONS)
    return f" /*+ OPTIONS({opts}) */"


def slot_partition_count(env: dict) -> int:
    """N for `users`' slot_bucket = slot % N, validated.

    Single source of truth for three consumers that must agree exactly: this
    substitution into 04_cdc_ingest_users.sql, the same substitution into
    02_create_tables.sql (which records it as a table property), and
    BootstrapIceberg, which reads the same env var directly. Disagreement between
    any two of them means a user's rows carry different slot_bucket values, the
    (user_id, slot_bucket) upsert key stops matching, and the table silently
    accumulates duplicates rather than upserting -- invisible in row counts.
    """
    raw = (env or {}).get("USERS_SLOT_PARTITION_COUNT")
    if not raw:
        raise SystemExit(
            "USERS_SLOT_PARTITION_COUNT is not set in .env. `users` is "
            "PARTITIONED BY (slot_bucket) where slot_bucket = slot % N, and refusing to guess N "
            "is deliberate -- guessing wrong silently duplicates rows instead of upserting them."
        )
    if not str(raw).strip().isdigit() or int(raw) <= 0:
        raise SystemExit(f"USERS_SLOT_PARTITION_COUNT must be a positive integer, got {raw!r}")
    return int(raw)


def substitute_slot_partition_count(sql: str, name: str, env: dict) -> str:
    """Replaces __SLOT_PARTITION_COUNT__ if present, logging what was used."""
    if "__SLOT_PARTITION_COUNT__" not in sql:
        return sql
    n = slot_partition_count(env)
    log(f"{name}: users slot_bucket = slot % {n} ({n} partition(s))")
    return sql.replace("__SLOT_PARTITION_COUNT__", str(n))


def render_ingest_sql(checkpoint_interval: str, savepoints=None, compaction_mode="none", env=None):
    """Renders 04-06 into flink-sql-rendered/, substituting the checkpoint
    interval as before. If `savepoints` (job-key -> savepoint location, e.g.
    {"users": "file:///opt/flink-state/savepoints/savepoint-abcd1234-..."})
    has an entry for a given template's job key (see TEMPLATE_JOB_KEYS), an
    extra `SET 'execution.savepoint.path' = '<location>';` line is inserted
    right after that template's checkpoint-interval SET -- this is what makes
    the resubmitted job restore its operator state (including the filesystem
    source's per-file read offsets) from exactly where --stop's savepoint
    left off, instead of starting the Iceberg sink/source pipeline cold.
    Absent or empty `savepoints` (the normal, non-resume run) renders
    templates unchanged, as before.
    """
    savepoints = savepoints or {}
    FLINK_SQL_RENDERED_DIR.mkdir(exist_ok=True)
    for name in INGEST_TEMPLATES:
        src = (FLINK_SQL_DIR / name).read_text()
        if "__CHECKPOINT_INTERVAL__" not in src:
            raise SystemExit(f"{name} has no __CHECKPOINT_INTERVAL__ placeholder -- template drifted?")
        checkpoint_set_line = f"SET 'execution.checkpointing.interval' = '{checkpoint_interval}';"
        rendered = src.replace("__CHECKPOINT_INTERVAL__", checkpoint_interval)

        rendered = substitute_slot_partition_count(rendered, name, env)

        job_key, _pipeline_name = TEMPLATE_JOB_KEYS[name]
        savepoint_path = savepoints.get(job_key)
        if savepoint_path:
            if checkpoint_set_line not in rendered:
                raise SystemExit(
                    f"{name}: expected to find {checkpoint_set_line!r} after substitution "
                    f"to anchor the savepoint-restore SET -- template drifted?"
                )
            rendered = rendered.replace(
                checkpoint_set_line,
                checkpoint_set_line + "\n"
                f"-- Restoring from the savepoint run.py's --stop captured for this job.\n"
                f"SET 'execution.savepoint.path' = '{savepoint_path}';",
                1,
            )
            log(f"{name}: will restore '{job_key}' job from savepoint {savepoint_path}")

        if compaction_mode == "flink":
            # Anchored on the same checkpoint-interval SET the savepoint logic
            # uses -- by that point the template has already run `USE CATALOG` /
            # `USE <db>`, and it is before the INSERT, which is what these
            # session settings have to precede.
            if checkpoint_set_line not in rendered:
                raise SystemExit(
                    f"{name}: expected to find {checkpoint_set_line!r} to anchor the "
                    f"compaction SETs -- template drifted?"
                )
            rendered = rendered.replace(
                checkpoint_set_line,
                checkpoint_set_line + "\n" + flink_compaction_sql(env or {}),
                1,
            )

            # The planner knobs ride on the INSERT as a hint, because a session
            # SET would be silently discarded (see FLINK_COMPACTION_TABLE_OPTIONS).
            insert_stmt = f"INSERT INTO {job_key}"
            if insert_stmt not in rendered:
                raise SystemExit(
                    f"{name}: expected to find {insert_stmt!r} to attach the compaction "
                    f"options hint -- template drifted, or the table name no longer "
                    f"matches TEMPLATE_JOB_KEYS?"
                )
            if rendered.count(insert_stmt) != 1:
                raise SystemExit(
                    f"{name}: found {rendered.count(insert_stmt)} occurrences of "
                    f"{insert_stmt!r}, expected exactly 1 -- refusing to guess which "
                    f"one to attach the compaction hint to"
                )
            rendered = rendered.replace(
                insert_stmt, insert_stmt + flink_compaction_hint(env or {}), 1
            )

        (FLINK_SQL_RENDERED_DIR / name).write_text(rendered)
    log(f"rendered {len(INGEST_TEMPLATES)} ingestion job(s) with checkpoint interval = {checkpoint_interval}"
        + (f", resuming {len(savepoints)} from savepoint(s)" if savepoints else "")
        + (", with Flink post-commit compaction enabled" if compaction_mode == "flink" else ""))
    # Combined into one file for a single -f -- see concat_sql_files() docstring.
    # Prefixed with 01_create_catalog.sql so this brand-new sql-client session
    # has `polaris_catalog` registered before 04-06's `USE CATALOG` lines run
    # -- see CATALOG_REGISTRATION_FILE's comment above. Also prefixed with
    # 03_create_file_sources.sql (the raw_cdc_user/raw_cdc_installation/
    # raw_events source tables) -- those live in Flink's in-memory
    # default_catalog, not polaris_catalog, so they don't survive from the
    # earlier catalog_and_tables_combined.sql session and must be (re)created
    # in this same session, right before 04/05/06 read from them -- see
    # 03_create_file_sources.sql's class doc for the full story.
    concat_sql_files(
        [FLINK_SQL_DIR / CATALOG_REGISTRATION_FILE, FLINK_SQL_DIR / "03_create_file_sources.sql"]
        + [FLINK_SQL_RENDERED_DIR / name for name in INGEST_TEMPLATES],
        FLINK_SQL_RENDERED_DIR / "ingest_combined.sql",
    )


def load_env_file() -> dict:
    """Parse poc/.env as simple KEY=VALUE pairs (no shell expansion, no export
    keyword handling -- matches what docker compose itself reads)."""
    env = {}
    env_path = POC_DIR / ".env"
    for line in env_path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    return env


def polaris_get_token(env: dict) -> str:
    url = "http://localhost:8181/api/catalog/v1/oauth/tokens"
    data = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "client_id": env.get("POLARIS_PRINCIPAL_CLIENT_ID", "root"),
        "client_secret": env.get("POLARIS_PRINCIPAL_CLIENT_SECRET", "changeme"),
        "scope": "PRINCIPAL_ROLE:ALL",
    }).encode()
    req = urllib.request.Request(
        url, data=data, method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    # wait_for_tcp(8181) only proves Polaris's port is accepting TCP
    # connections, not that its Quarkus/JAX-RS layer has finished wiring up
    # routes yet -- observed in practice: the very first real HTTP request
    # right after the port opens can get a bare `ConnectionResetError`
    # (accepted then reset, not even a proper HTTP response), which
    # urllib surfaces as OSError/ConnectionResetError here, not
    # urllib.error.HTTPError (that's only for a real HTTP response with a
    # non-2xx status, which this isn't). A handful of short retries papers
    # over that startup race the same way wait_for_tcp already retries the
    # raw port check -- an HTTPError (a real response, e.g. 401/403 because
    # bootstrap didn't actually seed the root principal) is a different,
    # non-transient problem and still fails immediately, not retried.
    last_error = None
    for attempt in range(1, 6):
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                payload = json.loads(resp.read())
            return payload["access_token"]
        except urllib.error.HTTPError as e:
            raise SystemExit(
                f"failed to get a Polaris OAuth token (root principal not bootstrapped?): "
                f"{e.code} {e.read().decode()}"
            )
        except (ConnectionResetError, urllib.error.URLError, OSError) as e:
            last_error = e
            if attempt < 5:
                log(f"Polaris token request failed ({e}) -- Quarkus may still be finishing startup "
                    f"even though its port is open; retrying ({attempt}/5)...")
                time.sleep(2)
    raise SystemExit(f"could not get a Polaris OAuth token after 5 attempts: {last_error}")


def ensure_polaris_catalog(env: dict):
    """Polaris (unlike some REST catalogs) requires the catalog entity itself
    to be created via its Management API before any client can reference it
    as `warehouse=<name>` -- declaring the name client-side isn't enough.
    Idempotent: does nothing if the catalog already exists."""
    catalog_name = env.get("POLARIS_CATALOG_NAME", "poc_catalog")
    bucket = env.get("MINIO_BUCKET", "iceberg-warehouse")
    token = polaris_get_token(env)
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    catalogs_url = "http://localhost:8181/api/management/v1/catalogs"
    detail_url = f"{catalogs_url}/{catalog_name}"

    req = urllib.request.Request(detail_url, headers=headers)
    try:
        urllib.request.urlopen(req, timeout=10)
        log(f"Polaris catalog '{catalog_name}' already exists -- continuing")
        return
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise SystemExit(f"unexpected error checking Polaris catalog: {e.code} {e.read().decode()}")

    log(f"creating Polaris catalog '{catalog_name}' (storage: MinIO bucket '{bucket}')")
    body = json.dumps({
        "catalog": {
            "name": catalog_name,
            "type": "INTERNAL",
            "properties": {"default-base-location": f"s3://{bucket}/"},
            "storageConfigInfo": {
                "storageType": "S3",
                # Internal hostname: every client (Flink, the java-tools
                # bootstrap/retention jobs, duckdb) runs inside the docker
                # network, not from the host.
                "endpoint": "http://minio:9000",
                "endpointInternal": "http://minio:9000",
                "pathStyleAccess": True,
                "allowedLocations": [f"s3://{bucket}/"],
            },
        }
    }).encode()
    req = urllib.request.Request(catalogs_url, data=body, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            log(f"Polaris catalog '{catalog_name}' created ({resp.status})")
    except urllib.error.HTTPError as e:
        raise SystemExit(f"failed to create Polaris catalog: {e.code} {e.read().decode()}")


def ensure_metrics_grant(env: dict):
    """Silences the recurring REPORT_WRITE_METRICS ForbiddenException at the
    source instead of just suppressing the log line (see flink/Dockerfile).

    Confirmed against Polaris's actual source (not a third-party guess --
    one such suggestion named a "WRITE_TELEMETRY" privilege that doesn't
    exist anywhere in Polaris): RbacOperationSemantics.java registers
    `REPORT_WRITE_METRICS` against the `TABLE_WRITE_DATA` privilege. The
    auto-provisioned `catalog_admin` catalog role (see the "activated grants
    via [service_admin, catalog_admin]" in the error) doesn't hold
    TABLE_WRITE_DATA -- only enough to satisfy TABLE_WRITE_PROPERTIES, which
    is why ordinary commits already succeed while this one call keeps
    failing. Granted at the whole-catalog level via Polaris's real
    Management API grants endpoint (PUT .../catalog-roles/{role}/grants,
    per polaris/spec/polaris-management-service.yml) so it covers every
    table without a separate per-table grant. Idempotent, and non-fatal if
    it can't be applied -- the metrics warning is harmless either way (see
    flink/Dockerfile's suppression), so this never blocks the run.
    """
    catalog_name = env.get("POLARIS_CATALOG_NAME", "poc_catalog")
    catalog_role = "catalog_admin"
    token = polaris_get_token(env)
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    grants_url = (f"http://localhost:8181/api/management/v1/catalogs/"
                  f"{catalog_name}/catalog-roles/{catalog_role}/grants")

    req = urllib.request.Request(grants_url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            existing = json.loads(resp.read())
    except urllib.error.HTTPError as e:
        log(f"could not list grants for catalog role '{catalog_role}' ({e.code}) -- "
            f"skipping the TABLE_WRITE_DATA grant; REPORT_WRITE_METRICS will keep "
            f"warning harmlessly (see flink/Dockerfile)")
        return

    already_granted = any(
        g.get("type") == "catalog" and g.get("privilege") == "TABLE_WRITE_DATA"
        for g in existing.get("grants", [])
    )
    if already_granted:
        log(f"catalog role '{catalog_role}' already has TABLE_WRITE_DATA -- continuing")
        return

    body = json.dumps({"grant": {"type": "catalog", "privilege": "TABLE_WRITE_DATA"}}).encode()
    req = urllib.request.Request(grants_url, data=body, method="PUT", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            log(f"granted TABLE_WRITE_DATA to catalog role '{catalog_role}' ({resp.status})")
    except urllib.error.HTTPError as e:
        log(f"failed to grant TABLE_WRITE_DATA ({e.code} {e.read().decode()}) -- "
            f"REPORT_WRITE_METRICS will keep warning harmlessly, not fatal")


CATALOG_AND_TABLES_FILES = [
    "01_create_catalog.sql",
    "02_create_tables.sql",
]
# 03_create_file_sources.sql is deliberately NOT run here. It now creates its
# 3 tables in Flink's built-in default_catalog (an in-memory, session-scoped
# catalog -- see that file's class doc for why: polaris_catalog's Iceberg-
# backed FlinkCatalog was silently wrapping them into hidden "generic
# tables" and losing their streaming behavior in the process). A definition
# created in default_catalog here would just vanish once this session's
# sql-client process exits -- it needs to be (re)created in the SAME session
# that submits the ingestion INSERTs, so render_ingest_sql() concatenates it
# into ingest_combined.sql instead, immediately before 04/05/06.


def register_catalog_and_tables(env: dict):
    log("registering Polaris catalog + Iceberg tables (idempotent)")
    FLINK_SQL_RENDERED_DIR.mkdir(exist_ok=True)
    combined = FLINK_SQL_RENDERED_DIR / "catalog_and_tables_combined.sql"
    concat_sql_files([FLINK_SQL_DIR / name for name in CATALOG_AND_TABLES_FILES], combined)
    # 02_create_tables.sql records N as a table property so that changing
    # USERS_SLOT_PARTITION_COUNT without a re-bootstrap can be detected --
    # substituted from the same .env value BootstrapIceberg and 04 use.
    combined.write_text(
        substitute_slot_partition_count(combined.read_text(), combined.name, env))
    result = compose(
        "exec", "-T", "flink-jobmanager", "./bin/sql-client.sh",
        "-f", "/opt/flink-sql-rendered/catalog_and_tables_combined.sql",
        check=False, capture=True,
    )
    # sql-client.sh's -f mode echoes every line of the script back (comments
    # included) before/around its output, which is legible in an interactive
    # terminal but is just noise dumped into a scripted run -- only print it
    # when something actually needs debugging.
    if result.returncode != 0:
        print(result.stdout[-4000:])
        print(result.stderr[-4000:], file=sys.stderr)
        log("sql-client exited non-zero -- this can be a benign 'already exists' "
            "on a rerun, or a real failure part-way through the script (which a "
            "substring grep on the output can't reliably tell apart -- see run.py "
            "history). Verifying the actual resulting state against Polaris "
            "directly instead of guessing from the log text.")

    # `events` needs (day, ecode) hidden partitioning, which Flink's Iceberg
    # DDL can't express -- see flink-sql/02_create_tables.sql's comment.
    # Created via Iceberg's Java API instead.
    log("creating events table (hidden-partitioned, via java-tools -- Flink DDL can't do this)")
    compose("run", "--rm", "ensure-events-table")

    verify_tables_exist(env)


def verify_tables_exist(env: dict, tables=("users", "installations", "events")):
    """register_catalog_and_tables()'s sql-client invocation has burned us
    twice with a silent partial failure (multiple -f flags dropping every
    file but the first; before that, a naive 'already exists' substring
    match masking a real error) -- both times the actual symptom only
    surfaced later as a confusing NoSuchTableException deep in bootstrap's
    stack trace. Ask Polaris directly whether the tables exist before
    handing off to bootstrap/ingestion, so a real failure here is caught
    immediately, at the source, instead of two steps downstream."""
    catalog_name = env.get("POLARIS_CATALOG_NAME", "poc_catalog")
    namespace = env.get("TENANT_APP_KEY", "hesabimstb")
    token = polaris_get_token(env)
    headers = {"Authorization": f"Bearer {token}"}
    missing = []
    for table in tables:
        url = (f"http://localhost:8181/api/catalog/v1/{catalog_name}"
               f"/namespaces/{namespace}/tables/{table}")
        req = urllib.request.Request(url, headers=headers)
        try:
            urllib.request.urlopen(req, timeout=10)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                missing.append(table)
            else:
                raise SystemExit(f"unexpected error checking table {namespace}.{table}: "
                                  f"{e.code} {e.read().decode()}")
    if missing:
        raise SystemExit(
            f"catalog_and_tables_combined.sql did not actually create: "
            f"{', '.join(namespace + '.' + t for t in missing)} -- see the "
            f"sql-client output printed above for the real error"
        )
    log(f"verified tables exist: {', '.join(namespace + '.' + t for t in tables)}")
    if "users" in tables:
        verify_users_partitioned(env)


def verify_users_partitioned(env: dict):
    """Asserts `users` actually has the slot_bucket column AND is partitioned by
    it -- i.e. that 02_create_tables.sql's DDL really took effect.

    This check exists because the failure it catches is silent and then
    catastrophic. `CREATE TABLE IF NOT EXISTS users (...)` is a NO-OP against an
    already-existing table: Iceberg/Flink cannot express "add a column, change
    the primary key, add a partition spec" that way, and nothing in this repo
    drops the table. So on a stack that predates the partitioning change, the DDL
    runs, reports success, and leaves the old unpartitioned schema in place.

    What happens next is the bad part. Flink's sink writes happily to the old
    schema, so the partitioning change is simply inert. But BootstrapIceberg's
    cleanUserDoc() does `fields.put("slot_bucket", ...)` then
    `GenericRecord.copy(fields)`, which throws "Cannot set unknown field named:
    slot_bucket" for a schema without that column -- and cleanUserDoc catches
    Exception and quarantines the row. So EVERY one of ~76M rows is quarantined
    into an unbounded in-memory list: users_written=0, and an OOM long before the
    report is written. Diagnosing that from the symptom is miserable; failing
    here with the actual reason is not.
    """
    catalog_name = env.get("POLARIS_CATALOG_NAME", "poc_catalog")
    namespace = env.get("TENANT_APP_KEY", "hesabimstb")
    token = polaris_get_token(env)
    url = (f"http://localhost:8181/api/catalog/v1/{catalog_name}"
           f"/namespaces/{namespace}/tables/users")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        meta = json.loads(resp.read().decode()).get("metadata", {})

    schema_id = meta.get("current-schema-id", 0)
    schemas = {s.get("schema-id", 0): s for s in meta.get("schemas", [])}
    schema = schemas.get(schema_id) or (meta.get("schemas") or [{}])[0]
    field_ids = {f.get("name"): f.get("id") for f in schema.get("fields", [])}

    spec_id = meta.get("default-spec-id", 0)
    specs = {s.get("spec-id", 0): s for s in meta.get("partition-specs", [])}
    spec = specs.get(spec_id, {})
    partition_source_ids = {f.get("source-id") for f in spec.get("fields", [])}

    problems = []
    if "slot_bucket" not in field_ids:
        problems.append("the `slot_bucket` column is missing from the schema")
    elif field_ids["slot_bucket"] not in partition_source_ids:
        problems.append("`slot_bucket` exists but the table is NOT partitioned by it "
                        f"(partition spec: {spec.get('fields')})")

    # The N the table's data was actually bucketed with, versus the N configured
    # now. This is the check for the one operation that would otherwise corrupt
    # the table silently: bumping USERS_SLOT_PARTITION_COUNT without a
    # re-bootstrap. slot % 6 and slot % 7 disagree for almost every user, so
    # existing rows keep their old bucket while updates arrive with a new one --
    # the upsert key stops matching and rows duplicate rather than update.
    recorded = (meta.get("properties") or {}).get("netmera.users.slot-partition-count")
    configured = str(slot_partition_count(env))
    if recorded and recorded != configured:
        raise SystemExit(
            f"{namespace}.users was bucketed with slot % {recorded}, but "
            f"USERS_SLOT_PARTITION_COUNT is now {configured}.\n"
            "\n"
            "Changing N is NOT an env-only change: slot % "
            f"{recorded} and slot % {configured} disagree for almost every user, so existing "
            "rows would keep their old slot_bucket while updates arrive with a new one. The "
            "(user_id, slot_bucket) upsert key would stop matching and the table would silently "
            "accumulate DUPLICATE rows -- invisible in row counts.\n"
            "\n"
            f"Either set USERS_SLOT_PARTITION_COUNT back to {recorded}, or re-bootstrap:\n"
            "    docker compose down -v\n"
            "    rm -rf staging/cdc/user/* staging/cdc/installation/* "
            "staging/events/* staging/.offsets/*\n"
        )

    if problems:
        raise SystemExit(
            f"{namespace}.users has a stale schema: " + "; ".join(problems) + ".\n"
            "\n"
            "02_create_tables.sql now declares `slot_bucket INT`, "
            "`PRIMARY KEY (user_id, slot_bucket)` and `PARTITIONED BY (slot_bucket)`, but "
            "`CREATE TABLE IF NOT EXISTS` is a no-op against a table that already exists -- "
            "so the DDL ran, reported success, and changed nothing.\n"
            "\n"
            "Recreate the table before continuing:\n"
            "    docker compose down -v\n"
            "    rm -rf staging/cdc/user/* staging/cdc/installation/* "
            "staging/events/* staging/.offsets/*\n"
            "then rerun. (Stopping here on purpose: continuing would quarantine every row of "
            "the bootstrap and OOM instead of telling you why.)"
        )
    log(f"verified {namespace}.users is partitioned by slot_bucket")


def run_bootstrap():
    log("cold-start loading Users + Installations from the real Mongo snapshot "
        "(this reads ~14GB of BSON; expect this to take a while on a laptop)")
    compose("run", "--rm", "bootstrap")


def clear_staging(skip_cdc: bool, skip_events: bool):
    """Wipes only the staging subdirectories for producers that are actually
    about to (re)run this invocation -- not the whole ./staging tree, and
    not a skipped producer's subdirectory. A skipped producer's files are
    presumably the ones the caller wants Flink to keep reading (that's the
    entire point of --skip-cdc-producer/--skip-events-producer), so clearing
    them out from under it would defeat the flag rather than complement it.

    Manual by design (--force-clear-staging only, never automatic): see
    start_producers()'s docstring for why a stale ./staging causes double
    processing on a rerun -- but only the person running this knows whether
    a previous replay actually finished, partially finished, or was never
    started, and clearing mid-replay data out from under a still-running
    producer or an in-flight Flink job would be its own footgun.

    The consequence of that design worth stating outright, because it has
    bitten twice: there is NO invocation of this script that clears everything.
    ./staging is a host bind mount (docker-compose.yml `- ./staging:/staging`),
    so `docker compose down -v` leaves it fully intact -- it only removes the
    named volumes. Flink's file sources read whole directories
    (flink-sql/03_create_file_sources.sql: `file:///staging/cdc/user` etc.), so
    a "fresh" run replays every batch file every previous session ever wrote.
    And --skip-cdc-producer/--skip-events-producer do not help: they stop new
    files being written, not Flink reading the ones already there -- so a run
    with both skips and an empty-looking setup can still ingest a full
    multi-session CDC backlog and produce hundreds of thousands of
    equality deletes with no producer running at all.

    For a genuinely clean slate, wipe it outside this script:
        rm -rf staging/cdc/user/* staging/cdc/installation/* \\
               staging/events/* staging/.offsets/*
    """
    targets = []
    if not skip_cdc:
        targets += PRODUCER_STAGING_SUBDIRS["cdc"]
    if not skip_events:
        targets += PRODUCER_STAGING_SUBDIRS["events"]

    for d in targets:
        if not d.exists():
            continue
        removed = 0
        for f in d.iterdir():
            if f.is_file():
                f.unlink()
                removed += 1
        log(f"cleared {removed} file(s) from {d.relative_to(POC_DIR)}")


def start_producers(speed: float, skip_cdc: bool, skip_events: bool, resume: bool = False):
    """Starts the two replay producers, independently skippable.

    Neither producer is safe to blindly rerun on top of a `./staging`
    directory a previous run already fully replayed into: BatchFileWriter
    (file_staging.py) names files by sequence + current epoch millis, so a
    new run's files never collide with or overwrite old ones -- they just
    pile up alongside them. Flink's filesystem source picks up every file
    present (old and new) once the ingestion job actually starts, so a
    rerun means every CDC/event record gets processed twice.

    For cdc-producer (users/installations), that's mostly harmless:
    04/05's INSERTs go through `write.upsert.enabled` against each table's
    PRIMARY KEY (see 02_create_tables.sql), so replaying the same update
    twice just re-applies the same upsert and converges to the same row --
    wasteful (double the replay time, and an extra Iceberg snapshot per
    duplicate commit, feeding right back into the metadata-bloat problem
    BootstrapIceberg.clearExistingData() exists to fix) but not wrong.

    For events-producer, it's a real correctness problem: `events` is
    append-only with no primary key and no upsert (06_ingest_events.sql's
    comment), so replaying user_events.json a second time doubles every
    event row -- there's no dedup to fall back on.

    resume=True passes RESUME=1 through to both producer entrypoints, which
    makes them seek to the byte offset they persisted in
    ./staging/.offsets/{cdc,events}.offset on their last graceful shutdown
    (see cdc_file_producer.py/events_file_producer.py) instead of starting
    from byte 0 -- this is what run.py --resume uses; a plain rerun without
    --resume never passes it, so default behavior (replay from the start,
    guarded by --skip-*-producer/--force-clear-staging as already documented
    above) is unchanged.
    """
    if skip_cdc and skip_events:
        log("skipping both replay producers (--skip-cdc-producer and --skip-events-producer)")
        return
    log(f"starting replay producer(s) at speed={speed}x (detached, writing into ./staging)"
        + (", resuming from last saved offset" if resume else ""))
    resume_env = ["-e", "RESUME=1"] if resume else []
    if skip_cdc:
        log("skipping cdc-producer (--skip-cdc-producer): users/installations CDC replay "
            "not (re)started -- use this if ./staging already has a full replay from an earlier run")
    else:
        compose("run", "-d", "--rm", "-e", f"SPEED={speed}", *resume_env, "cdc-producer")
    if skip_events:
        log("skipping events-producer (--skip-events-producer): SDK events replay "
            "not (re)started -- unlike CDC, a duplicate events replay is NOT idempotent "
            "(no upsert/dedup key), so this matters more on a rerun")
    else:
        compose("run", "-d", "--rm", "-e", f"SPEED={speed}", *resume_env, "events-producer")


def submit_ingestion_jobs():
    log("submitting Flink streaming ingestion jobs (users, installations, events)")
    compose(
        "exec", "-T", "flink-jobmanager", "./bin/sql-client.sh",
        "-f", "/opt/flink-sql-rendered/ingest_combined.sql",
    )


def start_compaction(mode="java"):
    """Starts the 3 long-running compaction daemons (java-tools/.../
    CompactTable.java).

    `mode` is the --compaction value; COMPACTION_DAEMON_CONFIG maps it to the
    two env vars the daemon actually reads.

    mode="flink" is sweep-only. In that mode the daemons
    do NOT rewrite any data -- Flink's own maintenance framework is doing that
    inside the ingestion job -- they only unlink delete files that have become
    dangling. That gap is real: Iceberg's Flink maintenance RewriteDataFiles
    has no equivalent of Spark's `remove-dangling-deletes`, so a Flink-compacted
    table keeps accumulating delete files that apply to nothing. The sweep is
    metadata-only and needs neither Spark nor Flink, so running it alongside
    gives a combination neither framework offers alone.

    These live under docker-compose.yml's `compaction` profile, which is
    NOT enabled here via `--profile` -- naming them explicitly on the `up`
    command line starts them regardless of profile, the same mechanism
    run_bootstrap()/register_catalog_and_tables() already rely on for
    `bootstrap`/`ensure-events-table` under the separate `tools` profile.
    `-d` since these are `restart: unless-stopped` daemons, not one-shot
    `run --rm` jobs like those.
    """
    sweep_only, strategy = COMPACTION_DAEMON_CONFIG[mode]
    if sweep_only == "true":
        log("starting dangling-delete sweep daemons (sweep only -- Flink is doing the "
            "actual compaction inside the ingestion job)")
    else:
        log(f"starting compaction daemons, strategy={strategy} "
            "(compact-users, compact-installations, compact-events)")
    # These are read by CompactTable.main(); passing them through the
    # environment of the `up` call lets compose substitute them into all three
    # service definitions without three separate `-e` flags.
    overrides = {"COMPACTION_SWEEP_ONLY": sweep_only, "COMPACTION_STRATEGY": strategy}
    cmd = ["docker", "compose", "up", "-d", *COMPACTION_SERVICES]
    log("$ " + " ".join(f"{k}={v}" for k, v in overrides.items()) + " " + " ".join(cmd))
    subprocess.run(cmd, cwd=POC_DIR, check=True,
                   env={**os.environ, **overrides, "DOCKER_CLI_HINTS": "false"})


def flink_rest(path: str, method: str = "GET", body: dict = None, timeout: int = 10):
    """Minimal helper for Flink JobManager's REST API (already used elsewhere
    in this file via wait_for_tcp's port 8081 check). Field names below
    (targetDirectory/drain, request-id, status.id/operation.location) are
    confirmed against Flink's actual REST message classes
    (StopWithSavepointRequestBody, TriggerResponse, AsynchronousOperationResult/
    SavepointInfo in flink-runtime's org.apache.flink.runtime.rest.messages*),
    not guessed from third-party blog posts."""
    url = f"{FLINK_REST_BASE}{path}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def list_running_jobs():
    """GET /jobs/overview -> [{"jid": ..., "name": ..., "state": "RUNNING", ...}, ...]
    (Flink's standard job-overview shape)."""
    return flink_rest("/jobs/overview").get("jobs", [])


def stop_jobs_with_savepoint():
    """Stops each of our 3 known ingestion jobs (matched by the fixed
    `pipeline.name` baked into 04-06, see TEMPLATE_JOB_KEYS) with a savepoint,
    and returns {job_key: savepoint_location}. A job that isn't currently
    RUNNING (already stopped, or never started) is skipped with a warning,
    not a hard failure -- --stop is meant to be safe to run in a partially-up
    state.

    Uses Flink's real stop-with-savepoint REST flow: POST /jobs/:id/stop
    (targetDirectory + drain=false) returns a request-id; poll
    GET /jobs/:id/savepoints/:request-id until status.id == COMPLETED, then
    read operation.location for the actual savepoint path -- this is a
    "stop", not a "cancel": the job reaches a clean FINISHED state with a
    guaranteed-consistent savepoint, rather than being killed mid-checkpoint.
    """
    name_to_key = {pipeline_name: job_key for job_key, pipeline_name in TEMPLATE_JOB_KEYS.values()}
    running = {j["name"]: j["jid"] for j in list_running_jobs() if j.get("state") == "RUNNING"}

    savepoints = {}
    for pipeline_name, job_key in name_to_key.items():
        job_id = running.get(pipeline_name)
        if not job_id:
            log(f"no RUNNING job named '{pipeline_name}' -- skipping (already stopped, or never started)")
            continue

        log(f"stopping job '{pipeline_name}' ({job_id}) with a savepoint to {SAVEPOINTS_TARGET_DIR} ...")
        trigger = flink_rest(
            f"/jobs/{job_id}/stop", method="POST",
            body={"targetDirectory": SAVEPOINTS_TARGET_DIR, "drain": False},
        )
        request_id = trigger["request-id"]

        deadline = time.monotonic() + 120
        location = None
        while time.monotonic() < deadline:
            status = flink_rest(f"/jobs/{job_id}/savepoints/{request_id}")
            if status.get("status", {}).get("id") == "COMPLETED":
                op = status.get("operation") or {}
                if op.get("failure-cause"):
                    log(f"savepoint for '{pipeline_name}' FAILED: {op['failure-cause']}")
                else:
                    location = op.get("location")
                break
            time.sleep(2)

        if not location:
            log(f"WARNING: could not confirm a savepoint for '{pipeline_name}' within 120s -- "
                f"not recording it for --resume; check the Flink UI (http://localhost:8081) "
                f"before assuming this job's state is safely captured")
            continue

        log(f"'{pipeline_name}' stopped, savepoint: {location}")
        savepoints[job_key] = location

    return savepoints


def stop_producers():
    """Gracefully stops both producer containers (SIGTERM, default docker
    compose stop grace period) -- see cdc_file_producer.py/
    events_file_producer.py's SIGTERM handlers, which persist their read
    offset before exiting. check=False: a producer that isn't currently
    running (already finished, or was never started this session) is not an
    error here."""
    log("stopping producers (SIGTERM -- each will persist its offset before exiting)")
    compose("stop", "cdc-producer", "events-producer", check=False)


def load_resume_state() -> dict:
    """Returns {job_key: savepoint_location} saved by the last --stop, or {}
    if there isn't one yet (e.g. --resume used before any --stop)."""
    if not RESUME_STATE_FILE.exists():
        return {}
    return json.loads(RESUME_STATE_FILE.read_text())


def persist_savepoints(savepoints: dict):
    """Writes {job_key: savepoint_location} to resume_state.json so --resume can
    find it. Shared by cmd_stop() and cmd_compact_when_idle(), which both stop
    ingestion with savepoints and must leave the stack equally resumable --
    duplicating this was how the two could quietly drift apart."""
    FLINK_STATE_DIR.mkdir(exist_ok=True)
    if savepoints:
        RESUME_STATE_FILE.write_text(json.dumps(savepoints, indent=2))
        log(f"saved resume state for {len(savepoints)}/3 job(s) to "
            f"{RESUME_STATE_FILE.relative_to(POC_DIR)}")
        log("resume later with: python3 run.py --resume")
    else:
        log("no jobs were running to capture a savepoint from -- nothing written to "
            f"{RESUME_STATE_FILE.relative_to(POC_DIR)}; a plain `python3 run.py --resume` "
            "would find no savepoints and just restart the jobs cold")


def producer_running(service: str) -> bool:
    """True if a container for `service` is currently up.

    The producers are started with `docker compose run -d --rm`, so they're
    one-off containers rather than long-lived service containers -- but they
    still carry compose's service label, so addressing them by service name
    works (the same mechanism stop_producers() already relies on). `ps` without
    `-a` lists only running containers, so empty output means that producer's
    replay has finished and its container exited (`--rm` then removed it).

    A producer that was never started this session (--skip-cdc-producer /
    --skip-events-producer, or a standalone --compact-when-idle against a stack
    whose replay finished hours ago) also reads as not-running, which is the
    right answer for drain purposes either way.
    """
    result = compose("ps", "-q", service, check=False, capture=True, quiet=True)
    return bool(result.stdout.strip())


def wait_for_replay_drain(settle_seconds: float, timeout_minutes: float):
    """Blocks until the finite CDC/events replay has finished AND Flink has had
    time to commit what it read.

    Two phases, because "producers exited" is necessary but not sufficient:

    1. Wait for both producer containers to exit. Both replay a fixed ~2h15m
       window (ARCHITECTURE.md §6b) and then stop, so container exit is a real
       end-of-stream signal rather than a heuristic.
    2. Wait `settle_seconds` (default 2x the checkpoint interval) so the
       ingestion jobs can consume the staging files the producers already wrote
       and land a final checkpoint. Skipping this would start compaction while
       Flink is still committing the tail of the replay -- i.e. exactly the
       concurrent-writer situation this whole mode exists to avoid.

    Deliberately NOT implemented by polling the Iceberg table until its snapshot
    id stops changing, which is the more obvious approach and was rejected on
    purpose: whether Flink's Iceberg sink commits an empty snapshot on a
    checkpoint that produced no data files is behavior this PoC doesn't control,
    and if it does, "no new snapshot" never becomes true and this would block
    forever. Container exit plus a fixed settle depends only on the producers'
    own lifecycle, which this repo does control.
    """
    services = ("cdc-producer", "events-producer")
    deadline = time.monotonic() + timeout_minutes * 60
    log(f"waiting for the replay to drain -- polling until both producer containers exit "
        f"(timeout {timeout_minutes:.0f} min)")

    announced = None
    first_poll = True
    while True:
        still_running = [s for s in services if producer_running(s)]
        if not still_running:
            if first_poll:
                # Ambiguous, and worth saying out loud rather than silently
                # proceeding. Legitimately means "replay already finished" (the
                # normal case for a standalone --compact-when-idle, or when both
                # producers were skipped). But it would also be the symptom if
                # `docker compose ps -q` didn't see the `run -d --rm` one-off
                # containers on this Docker/compose version -- in which case
                # compaction would start mid-replay and the measurement would be
                # quietly contaminated rather than obviously broken.
                log("no producer containers are running on the first poll -- treating the "
                    "replay as already complete")
                log("  if you expected one to still be replaying, check with: "
                    "docker compose ps cdc-producer events-producer")
            break
        if still_running != announced:
            # Only log on a change, not every 15s poll.
            log(f"still replaying: {', '.join(still_running)}")
            announced = still_running
        if time.monotonic() > deadline:
            raise SystemExit(
                f"replay still going after {timeout_minutes:.0f} min "
                f"({', '.join(still_running)} running). Either raise "
                f"--drain-timeout-minutes, or stop the producers yourself "
                f"(`docker compose stop cdc-producer events-producer`) and rerun with "
                f"--compact-when-idle."
            )
        first_poll = False
        time.sleep(15)

    log("replay producers have exited -- replay is complete")
    log(f"settling {settle_seconds:.0f}s so Flink can commit the tail of the replay ...")
    time.sleep(settle_seconds)


def cmd_compact_when_idle(settle_seconds: float, timeout_minutes: float):
    """Waits for the replay to drain, stops ingestion cleanly, then starts the
    compaction daemons -- so compaction runs against a table that nothing else
    is writing to.

    The point is measurement. CompactTable logs rows/sec per sub-group and per
    pass, and a conflict count; both are only interpretable with no concurrent
    writer. In particular a conflict count of zero is the signal that
    CompactTable's validateFromSnapshot/dataSequenceNumber commit scoping is
    correct -- if writers are still running you can't tell a real concurrency
    conflict from a deterministic validation bug, which is precisely the
    confusion that made the original ValidationException get misdiagnosed as a
    race (see CompactTable.java's "Commit-conflict risk" doc).

    Stopping the jobs WITH a savepoint rather than cancelling them means this
    isn't destructive: `python3 run.py --resume` restarts ingestion exactly
    where it left off, so a measurement run doesn't cost you a re-bootstrap.

    Compaction is deliberately started *after* the jobs are stopped, not
    before: CompactTable runs a pass against existing fragmentation on the very
    first snapshot it observes (rather than waiting for a next commit that will
    never arrive on an idle table), so it gets straight to work.
    """
    wait_for_replay_drain(settle_seconds, timeout_minutes)

    log("stopping ingestion (with savepoints) so compaction sees no concurrent writer")
    savepoints = stop_jobs_with_savepoint()
    stop_producers()
    persist_savepoints(savepoints)

    start_compaction()

    log("=" * 72)
    log("compaction is running against an idle table. What to look at:")
    log("  docker compose logs -f compact-users")
    log("  docker compose logs compact-users | grep 'rows/sec'   # throughput")
    log("  docker compose logs compact-users | grep -c conflicted  # expect 0")
    log("")
    log("A non-zero conflict count here means something other than concurrency --")
    log("nothing is writing to the table at this point. Sizing knob is")
    log("COMPACTION_SUBGROUP_TARGET_BYTES in .env (see .env.example's comment).")
    log("Restart ingestion when you're done measuring: python3 run.py --resume")
    log("=" * 72)


def cmd_stop():
    """Implements `run.py --stop`: pause ingestion (Flink jobs + producers)
    without touching minio/polaris/the Flink cluster itself. Polaris's
    catalog/table registrations now persist to Postgres regardless (see this
    file's module docstring), so leaving it running isn't strictly required
    for --resume to work anymore -- it's just simpler and avoids an
    unnecessary restart of the whole stack for what's meant to be a quick
    pause/resume of ingestion specifically."""
    log("--stop: pausing ingestion (Flink jobs + producers stay capturable for --resume; "
        "minio/polaris/flink-jobmanager/flink-taskmanager are left running)")
    # compact-users/compact-installations/compact-events (if started via
    # --with-compaction) are NOT stopped here -- they're independent
    # `restart: unless-stopped` daemons, not part of the Flink job/producer
    # lifecycle this command manages. Left running is harmless: no new
    # snapshots arrive while ingestion is paused, so they just idle-poll.
    # Stop them yourself with `docker compose stop compact-users
    # compact-installations compact-events` if you want that too.
    savepoints = stop_jobs_with_savepoint()
    stop_producers()
    persist_savepoints(savepoints)


def print_summary(speed, checkpoint_interval, compaction_mode="none"):
    log("=" * 72)
    log(f"stack is live: speed={speed}x, checkpoint-interval={checkpoint_interval}")
    if compaction_mode == "flink":
        log("compaction:     FLINK post-commit (inside the ingestion jobs themselves)")
        log("                + CompactTable daemons in sweep-only mode for dangling deletes")
        log("                NOTE: only compacts while ingestion is committing. An idle")
        log("                table with no CDC gets nothing -- use --compaction java there.")
    elif compaction_mode == "java":
        log("compaction:     JAVA standalone daemons, strategy=threshold (worst file count first)")
    elif compaction_mode == "dirtiest":
        log("compaction:     JAVA standalone daemons, strategy=dirtiest (highest delete pressure")
        log("                first, one partition per pass, re-ranked after each)")
    else:
        log("compaction:     off (small files will accumulate unchecked -- rerun with "
            "--compaction flink|java, or `docker compose --profile compaction up -d` on a "
            "stack that's already running)")
    log("Flink UI:       http://localhost:8081")
    log("MinIO console:  http://localhost:9001")
    log("Polaris API:    http://localhost:8181")
    log("-" * 72)
    log("Query it with DuckDB -- easiest is ./scripts/run_duckdb.sh, which wraps")
    log("options 1/2 below so you don't have to copy/paste the ATTACH block:")
    log("  ./scripts/run_duckdb.sh                                          # local, interactive (default)")
    log("  ./scripts/run_duckdb.sh --container                              # in-container, interactive")
    log("  ./scripts/run_duckdb.sh --one-shot 'select count(*) from users'   # one query, exit")
    log("Or do it by hand, three ways:")
    log("")
    log("  1) In-container console (query_console.py, pre-wired to this stack):")
    log("       docker compose run --rm duckdb-console")
    log("     or a one-shot query without the REPL:")
    log("       docker compose run --rm duckdb-console python query_console.py \\")
    log("         --sql 'select count(*) from users' --time")
    log("")
    log("  2) Local DuckDB CLI or Python -- every port above is published to")
    log("     the host, so the same ATTACH works outside the containers, just")
    log("     swap the internal hostnames (polaris/minio) for localhost:")
    log("       INSTALL iceberg; LOAD iceberg;")
    log("       INSTALL httpfs; LOAD httpfs;")
    log("       CREATE SECRET polaris_secret (")
    log("           TYPE iceberg,")
    log("           CLIENT_ID 'root',                 -- POLARIS_PRINCIPAL_CLIENT_ID in .env")
    log("           CLIENT_SECRET 'changeme',          -- POLARIS_PRINCIPAL_CLIENT_SECRET in .env")
    log("           OAUTH2_SERVER_URI 'http://localhost:8181/api/catalog/v1/oauth/tokens'")
    log("       );")
    log("       ATTACH 'poc_catalog' AS tenant (       -- POLARIS_CATALOG_NAME in .env")
    log("           TYPE iceberg,")
    log("           ENDPOINT 'http://localhost:8181/api/catalog',")
    log("           SECRET polaris_secret")
    log("       );")
    log("       USE tenant.hesabimstb;")
    log("       SELECT count(*) FROM users;")
    log("     (needs `pip install duckdb` locally, or the `duckdb` CLI binary --")
    log("     see https://duckdb.org/docs/installation/)")
    log("")
    log("  3) Any other Iceberg-REST-aware engine (Spark, Trino, PyIceberg) can")
    log("     point at the same catalog: endpoint http://localhost:8181/api/catalog,")
    log("     oauth2-server-uri http://localhost:8181/api/catalog/v1/oauth/tokens,")
    log("     warehouse poc_catalog, credential root:changeme (from .env) --")
    log("     useful if you want to cross-check DuckDB's results against another engine.")
    log("-" * 72)
    log("Apply the 30-day events TTL with:")
    log("  docker compose run --rm retention")
    log("Pause ingestion (savepoint the Flink jobs, stop producers) with:")
    log("  python3 run.py --stop")
    log("  ...then resume later, from exactly where it left off, with:")
    log("  python3 run.py --resume")
    log("  (--resume now survives a full `docker compose down` too, not just")
    log("  `stop`/`start` -- Polaris's catalog persists in Postgres. Only")
    log("  `down -v` below resets it, by removing the volumes.)")
    log("Tear everything down (including Postgres/MinIO/Flink state) with:")
    log("  docker compose down -v")
    log("  NOTE: that does NOT clear ./staging -- it's a host bind mount, not a")
    log("  volume, so every batch file from every previous run survives it and")
    log("  Flink replays the whole accumulated backlog next time. For a truly")
    log("  clean slate also:")
    log("    rm -rf staging/cdc/user/* staging/cdc/installation/* \\")
    log("           staging/events/* staging/.offsets/*")
    log("=" * 72)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Typical sequence for a single work session:\n"
            "  python3 run.py                     # cold start: bootstrap + replay + ingest\n"
            "  ... work, query via duckdb-console, let it stream ...\n"
            "  python3 run.py --stop               # pause for the day, nothing lost\n"
            "  python3 run.py --resume             # pick up tomorrow exactly where it left off\n"
            "  docker compose down -v              # only when you actually want a clean slate\n"
            "\n"
            "Measuring compaction throughput against an idle table:\n"
            "  python3 run.py --build --then-compact-when-idle   # one command, blocks until drained\n"
            "or, if the stack is already up and replaying:\n"
            "  python3 run.py --compact-when-idle               # attach and wait, second terminal\n"
            "then:\n"
            "  docker compose logs compact-users | grep 'rows/sec'\n"
            "  python3 run.py --resume             # put ingestion back when done measuring\n"
        ),
    )

    ingestion = parser.add_argument_group(
        "ingestion control",
        "Shape a fresh (non --resume) run: replay speed, checkpoint cadence, and which "
        "expensive steps to skip on a rerun.",
    )
    ingestion.add_argument("--speed", type=parse_speed, default=1.0,
                            help=f"replay speed multiplier, {SPEED_MIN}-{SPEED_MAX} (default: 1.0)")
    ingestion.add_argument("--checkpoint-interval", type=parse_checkpoint_interval, default="60s",
                            help="Flink checkpoint interval, e.g. 60s/30s/15s "
                                 f"(allowed range: {CHECKPOINT_MIN_SECONDS}s-{CHECKPOINT_MAX_SECONDS}s)")
    ingestion.add_argument("--skip-bootstrap", action="store_true",
                            help="skip the cold-start Users/Installations load (use on reruns)")
    ingestion.add_argument("--skip-cdc-producer", action="store_true",
                            help="don't (re)start the CDC replay producer (users/installations changes). "
                                 "Use on a rerun if ./staging already has a full replay from an earlier "
                                 "run -- a duplicate CDC replay just re-applies the same upserts (mostly "
                                 "harmless, but wasteful and adds extra Iceberg snapshots)")
    ingestion.add_argument("--skip-events-producer", action="store_true",
                            help="don't (re)start the SDK-events replay producer. Use on a rerun if "
                                 "./staging already has a full replay from an earlier run -- unlike CDC, "
                                 "`events` is append-only with no upsert/dedup key, so a duplicate replay "
                                 "genuinely duplicates every event row")
    ingestion.add_argument("--force-clear-staging", action="store_true",
                           help="delete existing files under ./staging for whichever producer(s) are "
                                "about to (re)run this invocation, before starting them (a skipped "
                                "producer's files, per --skip-cdc-producer/--skip-events-producer, are "
                                "left alone). Never automatic -- only you know whether a previous "
                                "replay actually finished; use this when you know it did and want a "
                                "clean rerun instead of double-processing. NOTE this is the ONLY thing "
                                "that clears ./staging: it is a host bind mount, so `docker compose "
                                "down -v` does not touch it, and Flink replays whatever batch files "
                                "are sitting there from every previous run. Combining this with a "
                                "--skip-*-producer flag clears nothing for that producer by design -- "
                                "for a genuinely clean slate, rm -rf the staging subdirs by hand")

    pause_resume = parser.add_argument_group(
        "pause / resume (mutually exclusive)",
        "Stop ingestion cleanly and pick it back up later without redoing the cold-start "
        "bootstrap or replaying streams from scratch. Survives a full `docker compose down` "
        "(not just `stop`/`start`) now that Polaris persists to Postgres -- only `down -v` "
        "resets state. See cmd_stop()/render_ingest_sql()'s docstrings for exactly what's "
        "captured and how.",
    )
    stop_resume = pause_resume.add_mutually_exclusive_group()
    stop_resume.add_argument("--stop", action="store_true",
                              help="pause ingestion instead of starting it: stop-with-savepoint the 3 "
                                   "Flink ingestion jobs and gracefully stop both producers (persisting "
                                   "their read offsets). Leaves minio/polaris/the Flink cluster running -- "
                                   "see the module docstring for why that matters. Resume later with --resume")
    stop_resume.add_argument("--resume", action="store_true",
                              help="resume ingestion from the state a prior --stop saved, instead of "
                                   "cold-starting: implies --skip-bootstrap, restores each Flink job "
                                   "from its saved savepoint, and restarts producers from their saved "
                                   "byte offsets. Requires minio/polaris/the Flink cluster to still be "
                                   "the same running containers as when --stop ran (see module docstring)")

    maintenance = parser.add_argument_group("maintenance")
    maintenance.add_argument("--build", action="store_true",
                              help="rebuild every image (Flink, the java-tools image used by bootstrap/"
                                   "retention, and the scripts image used by producers/duckdb-console) "
                                   "before starting -- use after editing flink/Dockerfile, "
                                   "java-tools/src/**, or scripts/*.py; `docker compose up`/`run` alone "
                                   "reuse an already-built image and silently ignore such changes otherwise")
    maintenance.add_argument("--compaction", choices=COMPACTION_MODES, default="flink",
                              help="which compaction implementation to use (default: flink). "
                                   "'flink' = Iceberg 1.11's maintenance framework running in the "
                                   "ingestion job's own post-commit topology (no extra runtime, "
                                   "configured entirely via injected SQL) PLUS the CompactTable "
                                   "daemons in sweep-only mode, because Flink has no equivalent of "
                                   "remove-dangling-deletes. 'java' = the standalone CompactTable "
                                   "daemons doing the full rewrite themselves, no Flink involvement, "
                                   "picking partitions by worst file count. 'dirtiest' = the same "
                                   "daemons but ranking partitions by delete pressure (delete rows / "
                                   "data rows) and rewriting only the single worst one per pass, then "
                                   "re-ranking. 'none' = neither. NOTE 'flink' only compacts while "
                                   "the ingestion job is running and committing -- on an idle table "
                                   "with no CDC it does nothing, and you want 'java' or 'dirtiest'")
    maintenance.add_argument("--with-compaction", action="store_true",
                              help="DEPRECATED alias for `--compaction java`, kept so existing "
                                   "invocations don't break. Prefer --compaction")

    measurement = parser.add_argument_group(
        "compaction measurement",
        "Start compaction only once the finite replay has drained and ingestion has been "
        "stopped with savepoints, so CompactTable's rows/sec and conflict counts are "
        "measured against a table nothing else is writing to. Non-destructive: "
        "`--resume` restarts ingestion afterwards. See cmd_compact_when_idle().",
    )
    measurement.add_argument("--compact-when-idle", action="store_true",
                              help="MODE (like --stop): operate on an already-running stack. Wait for "
                                   "both replay producers to exit, stop the 3 ingestion jobs with "
                                   "savepoints, then start the compaction daemons. Does NOT cold-start "
                                   "anything -- use --then-compact-when-idle if you want this after a "
                                   "fresh run in the same invocation")
    measurement.add_argument("--then-compact-when-idle", action="store_true",
                              help="do a normal run first (cold start or --resume, exactly as without "
                                   "this flag), then block and do the same thing --compact-when-idle "
                                   "does once the replay drains. This is the one-command version of "
                                   "`run.py --build` followed by `run.py --compact-when-idle`; note it "
                                   "makes run.py block for the length of the replay, unlike every other "
                                   "invocation")
    measurement.add_argument("--drain-settle-seconds", type=float, default=None,
                              help="how long to wait after the producers exit before declaring the "
                                   "table idle, letting Flink commit the tail of the replay "
                                   "(default: 2x --checkpoint-interval)")
    measurement.add_argument("--drain-timeout-minutes", type=float, default=240.0,
                              help="give up waiting for the replay to finish after this long "
                                   "(default: 240 -- a full-fixture replay at --speed 1 is ~2h15m, so "
                                   "the default has real headroom; lower it if you're using --speed 5 "
                                   "or the rehearsal dataset)")

    args = parser.parse_args()

    if not (POC_DIR / "docker-compose.yml").exists():
        raise SystemExit(f"docker-compose.yml not found under {POC_DIR} -- run this from the repo, not a copy")
    if not (POC_DIR / ".env").exists():
        raise SystemExit(f"{POC_DIR / '.env'} missing -- copy .env.example to .env first")

    # Settle default is derived rather than a fixed constant: the whole point is
    # to outlast one checkpoint, so it has to track --checkpoint-interval. 2x
    # gives one full interval of slack for a checkpoint that was already in
    # flight when the producers exited.
    settle_seconds = (args.drain_settle_seconds if args.drain_settle_seconds is not None
                      else 2 * checkpoint_interval_seconds(args.checkpoint_interval))

    if args.compact_when_idle and args.then_compact_when_idle:
        raise SystemExit(
            "--compact-when-idle and --then-compact-when-idle do the same work and differ "
            "only in whether a run happens first -- pass one or the other, not both"
        )
    if args.compact_when_idle and (args.stop or args.resume):
        raise SystemExit(
            "--compact-when-idle is a mode that operates on an already-running stack, so it "
            "can't be combined with --stop (which stops ingestion itself) or --resume (which "
            "starts it). To resume ingestion and then measure once it drains, use "
            "`--resume --then-compact-when-idle`"
        )
    if args.then_compact_when_idle and args.stop:
        raise SystemExit("--then-compact-when-idle needs a run to happen; --stop doesn't start one")
    # --with-compaction is the old spelling of --compaction java. Resolve it
    # into args.compaction so everything downstream reads exactly one variable.
    if args.with_compaction:
        if "--compaction" in sys.argv:
            raise SystemExit(
                "--with-compaction is a deprecated alias for `--compaction java`; don't pass "
                "both. Use --compaction on its own"
            )
        log("--with-compaction is deprecated -- treating it as `--compaction java`")
        args.compaction = "java"

    if args.compaction != "none" and (args.compact_when_idle or args.then_compact_when_idle):
        raise SystemExit(
            f"--compaction {args.compaction} starts compaction alongside ingestion, which is the "
            "opposite of waiting for an idle table -- pick one. Use --compaction to observe "
            "compaction under live writes, or `--compaction none --then-compact-when-idle` to "
            "measure it without them"
        )

    if args.stop:
        cmd_stop()
        return

    if args.compact_when_idle:
        cmd_compact_when_idle(settle_seconds, args.drain_timeout_minutes)
        return

    if args.resume:
        # flink-jobmanager isn't guaranteed to be up yet at this point in
        # main() (the `compose up` for it happens further down) -- if the
        # REST API isn't reachable, there's nothing to conflict with (it
        # will get started fresh below), so treat that as "no conflicts"
        # rather than crashing this check.
        try:
            already_running = {j["name"] for j in list_running_jobs() if j.get("state") == "RUNNING"}
        except (urllib.error.URLError, OSError) as e:
            log(f"--resume: could not reach Flink REST API yet ({e}) -- assuming no conflicting "
                f"jobs are running; it'll be started fresh below")
            already_running = set()
        conflicts = already_running & {p for _k, p in TEMPLATE_JOB_KEYS.values()}
        if conflicts:
            raise SystemExit(
                f"--resume: {', '.join(sorted(conflicts))} already RUNNING -- run `python3 run.py "
                f"--stop` first (resuming on top of an already-running job would double-submit it)"
            )
        resume_savepoints = load_resume_state()
        if not resume_savepoints:
            log("--resume: no saved savepoints found (resume_state.json missing/empty) -- "
                "jobs will start cold, same as a normal run; producers will still try RESUME=1 "
                "and fall back to byte 0 if they have no saved offset either")

    log(f"starting dev-iceberg PoC: speed={args.speed}x, checkpoint-interval={args.checkpoint_interval}")

    compose("up", "-d", "minio", "mc", "postgres")
    wait_for_tcp("localhost", 5432, 60, "Postgres (Polaris metastore)")

    run_polaris_bootstrap()

    compose("up", "-d", "polaris")
    wait_for_tcp("localhost", 8181, 60, "Polaris")

    if args.build:
        # One explicit build step covering every image, up front -- so
        # every later `up`/`run` call (Flink, bootstrap, producers,
        # retention, duckdb-console) picks up source/Dockerfile changes
        # without needing its own scattered --build flag.
        compose("build", *BUILDABLE_SERVICES)

    compose("up", "-d", "flink-jobmanager", "flink-taskmanager")
    wait_for_tcp("localhost", 8081, 90, "Flink JobManager")

    env = load_env_file()
    ensure_polaris_catalog(env)
    ensure_metrics_grant(env)

    render_ingest_sql(
        args.checkpoint_interval,
        savepoints=resume_savepoints if args.resume else None,
        compaction_mode=args.compaction,
        env=env,
    )
    register_catalog_and_tables(env)

    if args.skip_bootstrap or args.resume:
        log("skipping cold-start bootstrap (" + ("--resume implies it" if args.resume else "--skip-bootstrap") + ")")
    else:
        run_bootstrap()

    if args.force_clear_staging:
        clear_staging(args.skip_cdc_producer, args.skip_events_producer)

    start_producers(args.speed, args.skip_cdc_producer, args.skip_events_producer, resume=args.resume)
    submit_ingestion_jobs()

    if args.compaction in COMPACTION_DAEMON_CONFIG:
        # For flink, the SQL injected above is already doing the rewriting and
        # these daemons only unlink dangling delete files, which Flink cannot do.
        start_compaction(args.compaction)

    if args.then_compact_when_idle:
        # Summary first, then block: the URLs and query hints below are useful
        # *during* the replay wait, not after it, and this is the one invocation
        # that doesn't return promptly.
        print_summary(args.speed, args.checkpoint_interval, args.compaction)
        log("--then-compact-when-idle: staying attached until the replay drains, then "
            "stopping ingestion and starting compaction (Ctrl-C is safe -- it only "
            "abandons the wait; the stack keeps running and you can pick up with "
            "`python3 run.py --compact-when-idle`)")
        cmd_compact_when_idle(settle_seconds, args.drain_timeout_minutes)
        return

    log("run.py is done -- everything above succeeded. The stack keeps running "
        "in the background (containers stay up); this script does not block on it.")
    print_summary(args.speed, args.checkpoint_interval, args.compaction)


if __name__ == "__main__":
    main()
