#!/usr/bin/env python3
"""
Measures DuckDB as a LOCAL REPLICA of the Iceberg tables, instead of as a
merge-on-read reader of them.

The premise being tested
------------------------
Every query in bench_compaction.py pays Iceberg's merge-on-read cost: read data
files from MinIO, read delete files, probe every surviving row against the
equality-delete keys. Measured on `installations`, that was 77.7s for a filtered
scan and 486.2s for count(*) -- and 3.2x the surviving rows cost 6.3x the time,
so delete application scales worse than linearly in rows that survive.

No compaction strategy removes that cost; it only keeps it from growing. This
script tests removing it: materialise the tables into DuckDB's own storage once,
then keep them current by applying only what changed. Queries then read native
DuckDB with no delete files in the picture at all.

What it prints, per iteration, is exactly the breakdown that decides whether
this is viable:

  detect_ms   asking Iceberg whether anything changed  (cheap, always paid)
  fetch_ms    reading the new/changed rows out of MinIO
  apply_ms    merging them into the local tables
  query_ms    the actual targeting query

If detect+fetch+apply stays small and query_ms collapses from minutes to
milliseconds, the replica design wins and compaction goes back to being a
storage-hygiene concern rather than a query-latency one.


How "what changed" is computed
------------------------------
Iceberg assigns each manifest a sequence number that increases with every
commit. We record the highest one seen at cold start, then on each refresh take
every file above that watermark. Data files hold new row versions; equality
delete files hold the keys of rows that were removed or superseded.

Per sequence number, in ascending order: apply the deletes, then the inserts.
That ordering is what makes updates and true deletions both come out right --
an UPDATE arrives as delete+insert so the row returns, a DELETE arrives as a
delete alone so it stays gone. Batching all deletes ahead of all inserts across
several sequence numbers would resurrect rows deleted in a later commit, which
is why the grouping is not an optimisation to skip.


KNOWN LIMITS -- read before trusting a number this prints
---------------------------------------------------------
1. COMPACTION INFLATES REFRESHES. A compaction commit rewrites existing rows
   into new files with a new manifest sequence number. Nothing changed
   logically, but this sees fresh files above the watermark and re-applies rows
   it already has. Upserts make that harmless for correctness and expensive for
   time. Distinguishing a `replace` commit needs the snapshot summary, which
   DuckDB's iceberg extension does not expose -- a production build would read
   it from the Iceberg API. Watch for a refresh with a huge rows_in right after
   the compactor commits; that is this, not real change.

2. POSITION DELETES ARE IGNORED. They address rows by (file, offset) rather
   than by key, so they cannot be applied through a key-based merge. Under Flink
   upsert they mostly deduplicate rows within a single commit, and the merge's
   last-write-wins already collapses those. Mostly is not always.

3. DUPLICATE KEYS WITHIN ONE SEQUENCE NUMBER resolve arbitrarily. There is no
   ordering column to break the tie on.

None of these threaten the timings, which is what this script exists to
produce. All three would need answering before serving traffic from it.
"""

import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone

POLARIS_URI = os.environ.get("POLARIS_URI", "http://polaris:8181/api/catalog")
CATALOG_NAME = os.environ.get("POLARIS_CATALOG_NAME", "poc_catalog")
CLIENT_ID = os.environ.get("POLARIS_PRINCIPAL_CLIENT_ID", "root")
CLIENT_SECRET = os.environ.get("POLARIS_PRINCIPAL_CLIENT_SECRET", "changeme")
NAMESPACE = os.environ.get("TENANT_APP_KEY", "hesabimstb")

S3_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
S3_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
S3_SECRET = os.environ.get("AWS_SECRET_ACCESS_KEY", "miniopassword")

# Primary keys as declared in flink-sql/02_create_tables.sql. These are also the
# equality-delete fields -- Flink forces the partition column into the key under
# write.upsert.enabled -- so a delete file's schema is exactly these columns,
# which is what lets the anti-join below work without reading anything else.
TABLES = {
    "users": ["user_id", "slot_bucket"],
    "installations": ["iid", "plt"],
}

QUERIES = {
    "users": "SELECT count(*) FROM local_users WHERE email LIKE '%@msn.com'",
    "installations": "SELECT count(*) FROM local_installations WHERE carrier LIKE '%Turkcell%'",
}


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(db_path):
    """Same ATTACH as query_console.py, plus an S3 secret.

    The iceberg secret authenticates to Polaris; it does NOT let DuckDB open a
    raw s3:// parquet path. This script does exactly that -- it reads changed
    data files directly rather than going through iceberg_scan, because going
    through iceberg_scan would re-apply the deletes we are trying to escape.
    """
    import duckdb

    con = duckdb.connect(db_path)
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE OR REPLACE SECRET minio_secret (
            TYPE s3,
            KEY_ID '{S3_KEY}',
            SECRET '{S3_SECRET}',
            ENDPOINT '{S3_ENDPOINT}',
            URL_STYLE 'path',
            USE_SSL false
        );
    """)
    con.execute(f"""
        CREATE OR REPLACE SECRET polaris_secret (
            TYPE iceberg,
            CLIENT_ID '{CLIENT_ID}',
            CLIENT_SECRET '{CLIENT_SECRET}',
            OAUTH2_SERVER_URI '{POLARIS_URI}/v1/oauth/tokens'
        );
    """)
    con.execute(f"""
        ATTACH IF NOT EXISTS '{CATALOG_NAME}' AS tenant (
            TYPE iceberg,
            ENDPOINT '{POLARIS_URI}',
            SECRET polaris_secret
        );
    """)
    return con


def qualified(table):
    return f"tenant.{NAMESPACE}.{table}"


def file_list(con, table, above_seq, want_deletes):
    """Files whose manifest sequence number is above the watermark.

    status IN ('ADDED','EXISTING') because a DELETED entry is a file the current
    snapshot has already dropped -- reading one would reinstate rows that are
    gone. (bench_compaction.py has the longer note on why this filter is not
    optional; omitting it once made data_rows read 88.9M against a real 76.2M.)
    """
    predicate = "content LIKE '%EQUALITY_DELETES%'" if want_deletes \
        else "content NOT LIKE '%DELETE%'"
    rows = con.execute(f"""
        SELECT manifest_sequence_number, file_path
        FROM iceberg_metadata('{qualified(table)}')
        WHERE status IN ('ADDED', 'EXISTING')
          AND {predicate}
          AND manifest_sequence_number > {above_seq}
        ORDER BY manifest_sequence_number
    """).fetchall()
    grouped = {}
    for seq, path in rows:
        grouped.setdefault(seq, []).append(path)
    return grouped


def current_seq(con, table):
    row = con.execute(f"""
        SELECT COALESCE(max(manifest_sequence_number), 0)
        FROM iceberg_metadata('{qualified(table)}')
        WHERE status IN ('ADDED', 'EXISTING')
    """).fetchone()
    return row[0] if row else 0


def sql_list(paths):
    escaped = ", ".join("'" + p.replace("'", "''") + "'" for p in paths)
    return f"[{escaped}]"


def cold_start(con, table, keys):
    """Materialise the table once, deletes applied, into DuckDB's own storage.

    This is the only time merge-on-read is paid. It is expected to be slow --
    that is the cost the replica design amortises, and the point of printing it
    is to show how many queries it takes to pay back.
    """
    local = f"local_{table}"
    print(f"[cold] {table}: full merge-on-read scan into {local} ...", flush=True)
    start = time.monotonic()
    con.execute(f"DROP TABLE IF EXISTS {local}")
    con.execute(f"CREATE TABLE {local} AS SELECT * FROM iceberg_scan('{qualified(table)}')")
    elapsed = time.monotonic() - start
    rows = con.execute(f"SELECT count(*) FROM {local}").fetchone()[0]

    # Index the key AFTER the bulk load. Building it up front would make the
    # load maintain it row by row for no benefit.
    idx_start = time.monotonic()
    con.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS {local}_pk ON {local} ({', '.join(keys)})")
    idx_elapsed = time.monotonic() - idx_start

    seq = current_seq(con, table)
    print(f"[cold] {table}: {rows:,} rows in {elapsed:.1f}s, "
          f"index in {idx_elapsed:.1f}s, watermark seq={seq}", flush=True)
    return {"rows": rows, "load_s": elapsed, "index_s": idx_elapsed, "seq": seq}


def refresh(con, table, keys, watermark):
    """Apply everything above the watermark. Returns a timing dict."""
    local = f"local_{table}"
    join = " AND ".join(f"{local}.{k} = b.{k}" for k in keys)

    t0 = time.monotonic()
    latest = current_seq(con, table)
    detect_ms = int((time.monotonic() - t0) * 1000)

    if latest <= watermark:
        return {"detect_ms": detect_ms, "fetch_ms": 0, "apply_ms": 0,
                "rows_in": 0, "rows_deleted": 0, "files": 0,
                "watermark": watermark, "refreshed": False}

    t0 = time.monotonic()
    data = file_list(con, table, watermark, want_deletes=False)
    deletes = file_list(con, table, watermark, want_deletes=True)
    fetch_ms = int((time.monotonic() - t0) * 1000)

    rows_in = rows_deleted = 0
    files = sum(len(v) for v in data.values()) + sum(len(v) for v in deletes.values())

    t0 = time.monotonic()
    # Ascending sequence order, deletes before inserts WITHIN each sequence --
    # see the module docstring for why this grouping is load-bearing.
    for seq in sorted(set(data) | set(deletes)):
        if seq in deletes:
            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE _del AS
                SELECT DISTINCT {', '.join(keys)} FROM read_parquet({sql_list(deletes[seq])})
            """)
            before = con.execute(f"SELECT count(*) FROM {local}").fetchone()[0]
            con.execute(f"DELETE FROM {local} USING _del b WHERE {join}")
            after = con.execute(f"SELECT count(*) FROM {local}").fetchone()[0]
            rows_deleted += before - after

        if seq in data:
            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE _ins AS
                SELECT * FROM read_parquet({sql_list(data[seq])})
                QUALIFY row_number() OVER (PARTITION BY {', '.join(keys)}) = 1
            """)
            # Delete-then-insert rather than ON CONFLICT: the row may already be
            # present from an earlier sequence, and this needs no assumptions
            # about column order matching the index definition.
            con.execute(f"DELETE FROM {local} USING _ins b WHERE {join}")
            n = con.execute(f"SELECT count(*) FROM _ins").fetchone()[0]
            con.execute(f"INSERT INTO {local} SELECT * FROM _ins")
            rows_in += n
    apply_ms = int((time.monotonic() - t0) * 1000)

    return {"detect_ms": detect_ms, "fetch_ms": fetch_ms, "apply_ms": apply_ms,
            "rows_in": rows_in, "rows_deleted": rows_deleted, "files": files,
            "watermark": latest, "refreshed": True}


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tables", default="users",
                   help="comma-separated subset of " + ",".join(TABLES) +
                        " (default: users). installations cold-starts slowly -- its "
                        "merge-on-read count(*) alone measured 486s -- so start with users")
    p.add_argument("--iterations", type=int, default=20,
                   help="query iterations after cold start (default: 20)")
    p.add_argument("--interval", type=float, default=15.0,
                   help="seconds between iterations (default: 15). Time for CDC to "
                        "produce something for the next refresh to find")
    p.add_argument("--db", default="/staging/replica.duckdb",
                   help="on-disk DuckDB file (default: /staging/replica.duckdb, on the "
                        "./staging bind mount so it survives the container). Use :memory: "
                        "to measure without disk in the picture")
    p.add_argument("--out-dir", default="/staging/bench",
                   help="where the CSV goes (default: /staging/bench)")
    p.add_argument("--reuse", action="store_true",
                   help="skip cold start and attach to an existing --db. Only valid if a "
                        "previous run of this script built it")
    args = p.parse_args()

    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = set(tables) - set(TABLES)
    if unknown:
        p.error(f"unknown table(s) {sorted(unknown)}; valid: {sorted(TABLES)}")

    os.makedirs(args.out_dir, exist_ok=True)
    out_path = os.path.join(args.out_dir, "replica.csv")

    if args.db != ":memory:" and not args.reuse and os.path.exists(args.db):
        os.remove(args.db)

    con = connect(args.db)
    print(f"[bench] tables={tables} db={args.db} iterations={args.iterations}")

    watermarks = {}
    with open(out_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["ts", "phase", "table", "detect_ms", "fetch_ms", "apply_ms",
                    "query_ms", "rows_in", "rows_deleted", "files", "result"])

        for table in tables:
            if args.reuse:
                watermarks[table] = current_seq(con, table)
                print(f"[cold] {table}: reusing existing replica, "
                      f"watermark seq={watermarks[table]}", flush=True)
                continue
            info = cold_start(con, table, TABLES[table])
            watermarks[table] = info["seq"]
            w.writerow([now_iso(), "cold_start", table, 0, int(info["load_s"] * 1000),
                        int(info["index_s"] * 1000), 0, info["rows"], 0, 0, info["rows"]])
            fh.flush()

        for i in range(1, args.iterations + 1):
            print(f"[bench] iteration {i}/{args.iterations}", flush=True)
            for table in tables:
                r = refresh(con, table, TABLES[table], watermarks[table])
                watermarks[table] = r["watermark"]

                t0 = time.monotonic()
                result = con.execute(QUERIES[table]).fetchone()[0]
                query_ms = int((time.monotonic() - t0) * 1000)

                w.writerow([now_iso(), "iteration", table, r["detect_ms"], r["fetch_ms"],
                            r["apply_ms"], query_ms, r["rows_in"], r["rows_deleted"],
                            r["files"], result])
                fh.flush()

                if r["refreshed"]:
                    note = (f"refresh {r['files']:3d} file(s) "
                            f"+{r['rows_in']:,} -{r['rows_deleted']:,}  "
                            f"detect {r['detect_ms']:5d}ms  fetch {r['fetch_ms']:5d}ms  "
                            f"apply {r['apply_ms']:6d}ms")
                else:
                    note = f"no refresh                          detect {r['detect_ms']:5d}ms"
                print(f"  {table:14s} {note}   QUERY {query_ms:6d}ms -> {result:,}",
                      flush=True)
            time.sleep(args.interval)

    print(f"[bench] done -- {out_path}")
    print("[bench] compare query_ms here against bench_compaction.py's "
          "full_scan_filter for the same table; that is the whole comparison.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[bench] interrupted -- CSV holds every row written so far", file=sys.stderr)
        sys.exit(130)
