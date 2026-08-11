#!/usr/bin/env python3
"""
Samples query latency and Iceberg table shape, so the three compaction
strategies (--compaction flink | java | dirtiest) can be compared on
measurements rather than impressions.

The two series run on INDEPENDENT clocks and independent connections -- see
WHY_TWO_SAMPLERS below. Query latency is sampled as fast as the queries allow;
table shape is sampled every --metadata-interval regardless, because it reads
only manifests and costs milliseconds. Coupling them made a "15 second" sample
take 9m24s and produced one data point per 15-minute window.

Runs inside the `duckdb-console` container, which already has duckdb 1.5.5 and
the working Polaris ATTACH incantation (reused verbatim from query_console.py).
Writes two CSVs per run, both append-only and flushed every row so a run that
is interrupted still yields usable data:

  queries.csv     ts, strategy, table, query, duration_ms, result
  partitions.csv  ts, strategy, table, partition, data_files, delete_files,
                  data_rows, delete_rows, dirtiness_pct

Two shapes rather than one wide table because the natural grain differs: one row
per (sample, table) for timings, one per (sample, table, partition) for shape.
Long format plots directly without reshaping.


ON "SELECT *"
-------------
The request was for `SELECT *` every 15 seconds. Taken literally that returns
~77M rows to the client, which measures Python/Arrow transfer rather than query
latency -- minutes per sample, dominated by a cost no compaction strategy
affects. Worse, it would perturb the thing being measured by saturating the same
MinIO the compactor is reading.

So each table gets two queries that between them capture what `SELECT *` was
meant to reveal:

  full_scan_filter   a representative targeting query -- full table scan, reads a
                     real column, returns a handful of rows. This is the number
                     that matters: it is the shape of the actual workload, and it
                     is the one that went from seconds to 2 minutes as equality
                     deletes accumulated.
  count_star         count(*), which on a merge-on-read table cannot be answered
                     from metadata while delete files exist -- so it still forces
                     delete application, just without the filter's column read.
                     Second data point that isolates delete cost.

"Cheap" was wrong about count_star, and instructively so. Measured on
`installations`: the filtered scan returned 23.8M rows in 77.7s; count(*)
returned 77.0M in 486.2s. 3.2x the surviving rows cost 6.3x the time, because
delete application scales worse than linearly in rows that SURVIVE the filter --
the filter helps precisely by shrinking the set the deletes must be probed
against. So count_star is the MORE expensive of the two, not the cheaper one.
That makes it a good worst-case measurement and a bad thing to run every cycle;
--exclude-query installations.count_star when you need a denser series.

DuckDB's optimizer prunes unreferenced columns, so `SELECT count(*) FROM (SELECT
* FROM t)` would NOT read all columns and is not a wider scan than count_star --
which is why the filter query is the honest stand-in and not a projection trick.
"""
import argparse
import csv
import os
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

# duckdb is imported lazily inside connect(), not here: this script runs in the
# duckdb-console container where it's installed, but `--help` should still work
# on the host, where it isn't.

POLARIS_URI = "http://polaris:8181/api/catalog"
CATALOG_NAME = os.environ.get("POLARIS_CATALOG_NAME", "poc_catalog")
CLIENT_ID = os.environ.get("POLARIS_PRINCIPAL_CLIENT_ID", "root")
CLIENT_SECRET = os.environ.get("POLARIS_PRINCIPAL_CLIENT_SECRET", "changeme")
NAMESPACE = os.environ.get("TENANT_APP_KEY", "hesabimstb")

# Representative targeting queries -- full scan, real column, small result.
# `users`' is the exact query that took 2 minutes when delete pressure was high,
# so it is directly comparable to that observation.
QUERIES = {
    "users": {
        "full_scan_filter": "SELECT count(*) FROM users WHERE email LIKE '%@msn.com'",
        "count_star": "SELECT count(*) FROM users",
    },
    "installations": {
        "full_scan_filter": "SELECT count(*) FROM installations WHERE carrier LIKE '%Turkcell%'",
        "count_star": "SELECT count(*) FROM installations",
    },
}

# Per-partition table shape. Mirrors scripts/dirtiness.sql -- see that file for
# why it matches on '%DELETE%' rather than exact enum values (DuckDB reports data
# files as 'EXISTING' and deletes as 'POSITION_DELETES'/'EQUALITY_DELETES', so
# the obvious `content IN ('DATA', 'POSITION DELETES')` matches nothing).
PARTITION_SQL = """
SELECT
    COALESCE(regexp_extract(file_path, '/([^/=]+=[^/]+)/', 1), '<unpartitioned>') AS partition,
    COUNT(*) FILTER (WHERE content NOT LIKE '%DELETE%')                          AS data_files,
    COUNT(*) FILTER (WHERE content LIKE '%DELETE%')                              AS delete_files,
    COALESCE(SUM(record_count) FILTER (WHERE content NOT LIKE '%DELETE%'), 0)    AS data_rows,
    COALESCE(SUM(record_count) FILTER (WHERE content LIKE '%DELETE%'), 0)        AS delete_rows
FROM iceberg_metadata('tenant.{ns}.{table}')
WHERE status IN ('ADDED', 'EXISTING')   -- see WHY_STATUS_FILTER below
GROUP BY partition
ORDER BY partition
"""

# WHY_STATUS_FILTER -- do not remove this predicate.
#
# iceberg_metadata() returns one row per manifest ENTRY, and an entry's status is
# ADDED, EXISTING or DELETED. A DELETED entry is a file the current snapshot has
# superseded -- exactly what compaction produces every time it rewrites
# something. Counting those as live inflates every figure here, and inflates them
# in proportion to how much compaction has done, which would bias a
# strategy comparison toward whichever strategy worked least.
#
# Caught by arithmetic that didn't add up: a sample reported
# data_rows=88,934,112 and delete_rows=31,023 for `users` while
# SELECT count(*) returned 76,203,621. 88.9M - 31k is not 76.2M; the 12.7M gap
# was superseded files being counted as live.


def connect():
    """Same ATTACH as query_console.py -- deliberately duplicated rather than
    imported, so this harness keeps working if that script's CLI changes."""
    import duckdb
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
    con.execute(f"USE tenant.{NAMESPACE};")
    return con


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# DuckDB's iceberg extension can raise INTERNAL errors on this stack (equality
# delete application against a non-string key column). That doesn't just fail
# one query -- it invalidates the whole database handle, so every subsequent
# query returns "database has been invalidated because of a previous fatal
# error". Without reconnecting, one bad query at sample 1 turns a 15-minute run
# into 60 samples of identical noise and zero measurements.
FATAL_MARKERS = ("has been invalidated", "FatalException", "INTERNAL Error")


def one_line(text, limit=160):
    """Errors here carry multi-line stack traces. Collapse them: they're going
    into a CSV cell and a progress line, and the first line is the diagnosis."""
    return " ".join(str(text).split())[:limit]


class Session:
    """A DuckDB connection that can rebuild itself, and that will not let one
    query stall the run.

    The timeout exists because it happened: `SELECT count(*) FROM installations`
    ran for over five minutes with no output while the same table's filtered
    scan had completed in 77 seconds. Without a bound, one pathological query
    hangs a 15-minute measurement indefinitely and produces nothing -- strictly
    worse than recording it as a timeout and carrying on, because a timeout is
    itself a result worth plotting.
    """

    def __init__(self, timeout_s=120.0):
        self.con = connect()
        self.timeout_s = timeout_s
        self.reconnects = 0
        self.timeouts = 0

    def _reconnect(self, why):
        try:
            self.con.close()
        except Exception:
            pass
        self.con = connect()
        self.reconnects += 1
        print(f"    (reconnected after {why} -- {self.reconnects} so far)",
              file=sys.stderr, flush=True)

    def query(self, sql):
        """Returns (rows, error_string). Never blocks longer than timeout_s."""
        box = {}

        def run():
            try:
                box["rows"] = self.con.execute(sql).fetchall()
            except Exception as exc:            # noqa: BLE001 - reported, not swallowed
                box["exc"] = exc

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        worker.join(self.timeout_s)

        if worker.is_alive():
            # DuckDB can cancel an in-flight query on another thread. Do that
            # rather than abandoning it, or it keeps burning CPU and I/O for the
            # rest of the run and poisons every subsequent measurement.
            try:
                self.con.interrupt()
            except Exception:
                pass
            worker.join(10)
            self.timeouts += 1
            # Rebuild regardless: an interrupted handle isn't worth trusting for
            # a measurement, and the cost is one reconnect per timeout.
            try:
                self._reconnect(f"timeout after {self.timeout_s:.0f}s")
            except Exception as reconnect_failed:
                return None, one_line(f"TIMEOUT after {self.timeout_s:.0f}s | "
                                      f"RECONNECT FAILED: {reconnect_failed}")
            return None, f"TIMEOUT after {self.timeout_s:.0f}s (cancelled)"

        if "exc" in box:
            exc = box["exc"]
            message = one_line(f"{type(exc).__name__}: {exc}")
            if any(marker in str(exc) for marker in FATAL_MARKERS):
                try:
                    self._reconnect("fatal error")
                except Exception as reconnect_failed:
                    return None, one_line(f"{message} | RECONNECT FAILED: {reconnect_failed}")
            return None, message

        return box.get("rows"), None


def sample_queries(session, strategy, writer, fh, lock, excluded):
    for table, queries in QUERIES.items():
        for name, sql in queries.items():
            if f"{table}.{name}" in excluded:
                continue
            ts = now_iso()
            start = time.monotonic()
            rows, error = session.query(sql)
            duration_ms = int((time.monotonic() - start) * 1000)
            if error:
                # A failed query is data, not a reason to abandon the run. The
                # duration is still recorded but plot_bench.py drops ERROR rows
                # from the latency lines and counts them separately -- charting
                # a failure as a fast query would be a lie.
                result = f"ERROR: {error}"
            else:
                result = rows[0][0] if rows and rows[0] else ""
            with lock:
                writer.writerow([ts, strategy, table, name, duration_ms, result])
                # Flush per ROW, not per sample: a Ctrl-C or a hang partway
                # through a sample would otherwise discard measurements
                # already taken.
                fh.flush()
            print(f"  [{ts}] {table:14s} {name:18s} {duration_ms:7d}ms  -> {result}", flush=True)


def sample_partitions(session, strategy, writer, fh, lock):
    for table in QUERIES:
        ts = now_iso()
        rows, error = session.query(PARTITION_SQL.format(ns=NAMESPACE, table=table))
        if error:
            print(f"  [{ts}] {table:14s} metadata FAILED -> {error}", flush=True)
            continue
        with lock:
            for partition, data_files, delete_files, data_rows, delete_rows in rows:
                dirtiness = round(100.0 * delete_rows / data_rows, 3) if data_rows else None
                writer.writerow([ts, strategy, table, partition, data_files, delete_files,
                                 data_rows, delete_rows, dirtiness])
            fh.flush()
        totals = (sum(r[1] for r in rows), sum(r[2] for r in rows),
                  sum(r[3] for r in rows), sum(r[4] for r in rows))
        print(f"  [{ts}] {table:14s} {len(rows):2d} partition(s)  "
              f"data_files={totals[0]:<5d} delete_files={totals[1]:<5d} "
              f"data_rows={totals[2]:<12d} delete_rows={totals[3]}", flush=True)


# WHY_TWO_SAMPLERS -- metadata and queries run on independent clocks.
#
# They used to share one loop, which made the cheap measurement hostage to the
# expensive one. Observed: users' two queries took 395ms and 18ms, installations'
# took 77.7s and 486.2s, so a "15 second" sample actually took 9m24s and a
# 15-minute window produced ONE data point. A single point per strategy cannot
# show a trend, and showing compaction driving delete files down over time is the
# entire purpose of the exercise.
#
# The metadata query is pure manifest arithmetic -- it reads no data files and
# costs milliseconds regardless of how dirty the table is -- so it can and should
# run on a tight interval no matter what the query sampler is doing. It gets its
# own connection: sharing one would serialise it behind the in-flight query and
# reintroduce exactly the coupling this removes.
def metadata_sampler(strategy, writer, fh, lock, interval, deadline, stop, timeout_s):
    session = Session(timeout_s=timeout_s)
    try:
        while not stop.is_set() and time.monotonic() < deadline:
            started = time.monotonic()
            try:
                sample_partitions(session, strategy, writer, fh, lock)
            except Exception:
                traceback.print_exc()
            elapsed = time.monotonic() - started
            stop.wait(max(0.0, min(interval - elapsed, deadline - time.monotonic())))
    finally:
        try:
            session.con.close()
        except Exception:
            pass


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--strategy", required=True,
                   help="label recorded in every row, e.g. flink|java|dirtiest|none. "
                        "This is only a LABEL -- it does not configure anything; start the "
                        "matching compaction mode yourself before running this")
    p.add_argument("--minutes", type=float, default=15.0, help="how long to sample (default: 15)")
    p.add_argument("--interval", type=float, default=15.0,
                   help="seconds between QUERY cycles (default: 15). A cycle takes as long as "
                        "its queries do -- if they exceed the interval, cycles run back-to-back "
                        "rather than overlapping. Table shape is sampled independently, see "
                        "--metadata-interval")
    p.add_argument("--metadata-interval", type=float, default=15.0,
                   help="seconds between table-shape samples (default: 15). Runs on its own "
                        "connection and its own clock, so it keeps a steady cadence no matter "
                        "how slow the queries get -- this is the series that shows compaction "
                        "working, and it costs milliseconds because it reads only manifests")
    p.add_argument("--exclude-query", action="append", default=[], metavar="TABLE.NAME",
                   help="skip a query, e.g. --exclude-query installations.count_star. "
                        "Repeatable. Use when one query is so slow it starves the rest of the "
                        "series: at 486s, installations.count_star yields ~1 point per "
                        "15-minute window while contributing little the filtered scan doesn't")
    p.add_argument("--query-timeout", type=float, default=120.0,
                   help="cancel any single query that runs longer than this, in seconds "
                        "(default: 120). Recorded as a TIMEOUT result rather than a latency. "
                        "Exists because one query hanging indefinitely otherwise stalls the "
                        "whole run and yields nothing")
    p.add_argument("--out-dir", default="/staging/bench",
                   help="where the CSVs go (default: /staging/bench, which is the ./staging "
                        "bind mount, so results survive the container)")
    args = p.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    q_path = os.path.join(args.out_dir, f"queries_{args.strategy}.csv")
    p_path = os.path.join(args.out_dir, f"partitions_{args.strategy}.csv")

    print(f"[bench] strategy={args.strategy} minutes={args.minutes} interval={args.interval}s")
    print(f"[bench] writing {q_path}")
    print(f"[bench] writing {p_path}")
    print("[bench] NOTE this only MEASURES -- it assumes you already started the compaction "
          "mode you're labelling.")

    excluded = set(args.exclude_query)
    unknown = excluded - {f"{t}.{n}" for t, qs in QUERIES.items() for n in qs}
    if unknown:
        # Fail loudly. A typo'd --exclude-query that silently excludes nothing
        # would produce a run that looks fine and takes hours longer than asked.
        p.error(f"--exclude-query: unknown {sorted(unknown)}. Valid: "
                f"{sorted(f'{t}.{n}' for t, qs in QUERIES.items() for n in qs)}")
    if excluded:
        print(f"[bench] excluding {sorted(excluded)}")

    session = Session(timeout_s=args.query_timeout)
    deadline = time.monotonic() + args.minutes * 60
    lock = threading.Lock()
    stop = threading.Event()
    cycle = 0

    with open(q_path, "w", newline="") as qf, open(p_path, "w", newline="") as pf:
        qw = csv.writer(qf)
        pw = csv.writer(pf)
        qw.writerow(["ts", "strategy", "table", "query", "duration_ms", "result"])
        pw.writerow(["ts", "strategy", "table", "partition", "data_files", "delete_files",
                     "data_rows", "delete_rows", "dirtiness_pct"])
        qf.flush()
        pf.flush()

        shape = threading.Thread(
            target=metadata_sampler,
            args=(args.strategy, pw, pf, lock, args.metadata_interval, deadline, stop,
                  args.query_timeout),
            daemon=True,
        )
        shape.start()

        try:
            while time.monotonic() < deadline:
                cycle += 1
                started = time.monotonic()
                print(f"[bench] query cycle {cycle} "
                      f"({int(deadline - started)}s remaining)", flush=True)
                try:
                    sample_queries(session, args.strategy, qw, qf, lock, excluded)
                except Exception:
                    # Never let one bad cycle end the run.
                    traceback.print_exc()
                # Sleep the remainder of the interval, not the whole interval, so
                # cadence stays ~constant even as query latency grows -- which it
                # will, and unevenly, which is the whole point of measuring.
                elapsed = time.monotonic() - started
                if elapsed < args.interval:
                    time.sleep(min(args.interval - elapsed,
                                   max(0.0, deadline - time.monotonic())))
        finally:
            # Let the shape thread finish its in-flight write before the `with`
            # closes the file underneath it.
            stop.set()
            shape.join(timeout=30)

    print(f"[bench] done -- {cycle} query cycle(s) written for strategy={args.strategy}")
    if session.timeouts:
        print(f"[bench] WARNING: {session.timeouts} query timeout(s) at "
              f"{args.query_timeout:.0f}s. Recorded as TIMEOUT rows, not latencies -- a "
              f"strategy that times out is not 'slow', it is unusable at this cadence.")
    if session.reconnects:
        print(f"[bench] WARNING: {session.reconnects} reconnect(s) (fatal errors + timeouts). "
              f"Check queries_{args.strategy}.csv before trusting any comparison.")


if __name__ == "__main__":
    main()
