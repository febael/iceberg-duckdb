#!/usr/bin/env python3
"""
Ad hoc DuckDB query console over the Iceberg tables Flink is (or isn't yet)
writing to, via the Polaris REST catalog -- no separate serving engine, per
ARCHITECTURE.md §4 (this is the "isolated tenant, targeting-time filtering"
path, not the dashboard-serving path).

Usage:
  python query_console.py                              # interactive REPL
  python query_console.py --sql "select count(*) from users"
  python query_console.py --sql "..." --time            # print elapsed ms
"""
import argparse
import os
import sys
import time

import duckdb

POLARIS_URI = "http://polaris:8181/api/catalog"
CATALOG_NAME = os.environ.get("POLARIS_CATALOG_NAME", "poc_catalog")
CLIENT_ID = os.environ.get("POLARIS_PRINCIPAL_CLIENT_ID", "root")
CLIENT_SECRET = os.environ.get("POLARIS_PRINCIPAL_CLIENT_SECRET", "changeme")


def connect():
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE SECRET polaris_secret (
            TYPE iceberg,
            CLIENT_ID '{CLIENT_ID}',
            CLIENT_SECRET '{CLIENT_SECRET}',
            OAUTH2_SERVER_URI '{POLARIS_URI}/v1/oauth/tokens'
        );
    """)
    con.execute(f"""
        ATTACH '{CATALOG_NAME}' AS tenant (
            TYPE iceberg,
            ENDPOINT '{POLARIS_URI}',
            SECRET polaris_secret
        );
    """)
    con.execute("USE tenant.hesabimstb;")
    return con


def run_one(con, sql, show_time):
    start = time.monotonic()
    result = con.execute(sql).fetchdf()
    elapsed_ms = (time.monotonic() - start) * 1000
    print(result.to_string(index=False))
    if show_time:
        print(f"\n-- {elapsed_ms:.1f} ms ({len(result)} rows)", file=sys.stderr)


def repl(con):
    print("Connected. Tables: users, installations. Type SQL, or `.quit`.")
    while True:
        try:
            line = input("duckdb> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not line or line in (".quit", ".exit"):
            break
        try:
            run_one(con, line, show_time=True)
        except Exception as e:  # noqa: BLE001 - PoC console, surface the error and keep going
            print(f"error: {e}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sql", help="run one query and exit instead of starting the REPL")
    parser.add_argument("--time", action="store_true", help="print elapsed time to stderr")
    args = parser.parse_args()

    con = connect()
    if args.sql:
        run_one(con, args.sql, show_time=args.time)
    else:
        repl(con)


if __name__ == "__main__":
    main()
