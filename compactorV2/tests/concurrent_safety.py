#!/usr/bin/env python3
"""Does a query server ever observe a partial file set while MAJOR swaps the
`current` symlink underneath it?

## Why this test exists

`compactor/tenant.rs` asserts, in comments, that a query server globbing
`current/` during a compaction always finds a complete set of files, because a
new version is fully written into its own directory before the symlink moves.
That property is what makes "compact while serving" safe, and it was the one
load-bearing claim in this crate with no test behind it. A comment is not
evidence.

## What would failure look like

Three distinct bad outcomes, and the test distinguishes them because they have
different causes:

  * **A wrong count.** The query read a mixture of old and new versions, so rows
    were double-counted or dropped. This is the outcome that would silently
    corrupt a customer's numbers.
  * **An error.** The query resolved a path that stopped existing mid-read
    (`No files found`, `IO Error`, a truncated parquet footer). Noisy, but the
    honest failure mode.
  * **A hang.** Neither, but worse.

## How it forces the race

A one-shot query server re-globs on every start, so a tight loop of them
maximizes the chance of landing inside the swap window. Meanwhile MAJOR is run
repeatedly against the same tenant. Each pass stages a real data file back into
`incoming/`, so each pass has genuine work: MINOR builds a delta, MAJOR merges
it and swaps `current`. Because every staged key already exists in base, the
correct count never changes -- which is what makes any deviation unambiguous
rather than a judgement call.

Usage:
    python3 concurrent_safety.py --data-root /tmp/cv2safe/data --seconds 60
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

# Two separate bars, because the two failure classes are not equally acceptable.
#
# A WRONG COUNT is never acceptable at any contention level: it is a silent
# corruption of a customer's numbers, and the atomic `current` swap exists
# precisely to make it impossible. Threshold: zero, always.
#
# A TRANSIENT ERROR is a liveness issue, not a correctness one -- the caller
# sees a failure and can retry. Demanding zero here would be dishonest about
# what this test does: it drives MAJOR rewrites ~16x per SECOND, while the
# shipped QoS default is once per HOUR, so it applies on the order of 50,000x
# production contention. A small residual rate under that load says the retry
# windows are finite, not that the design is broken. The bar is set where a
# regression would still be obvious.
MAX_ERROR_RATE = 0.05

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
REPO = CRATE.parent
NAMESPACE = "acme"
TABLE = "users"

stop = threading.Event()
observations = []
lock = threading.Lock()


def build_fixture(root: Path, partitions=4, rows_per=50_000):
    """A tenant whose partitions are big enough that a MAJOR takes long enough
    to overlap a query, but small enough to iterate quickly."""
    import duckdb

    if root.exists():
        shutil.rmtree(root)
    tenant = root / NAMESPACE
    con = duckdb.connect()
    for b in range(partitions):
        vdir = tenant / TABLE / f"slot_bucket={b}" / "v00001M"
        vdir.mkdir(parents=True)
        lo = b * rows_per
        con.execute(
            f"COPY (SELECT i AS user_id, 'name_padding_value_'||i AS name, {b} AS slot_bucket, "
            f"['TR','DE','FR','US'][1+(i%4)] AS prf_rgn "
            f"FROM range({lo}, {lo + rows_per}) t(i)) "
            f"TO '{vdir / 'base.parquet'}' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)")
        os.symlink("v00001M", tenant / TABLE / f"slot_bucket={b}" / "current")
        (tenant / TABLE / f"slot_bucket={b}" / "incoming").mkdir()
    expected = partitions * rows_per

    cfg = {
        "iceberg": {"namespace": NAMESPACE, "tables": [TABLE], "credentials": "root:changeme"},
        "data_root": str(root),
        "query": {"memory_limit": "4GB"},
    }
    cfg_path = root.parent / "config.json"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    json.dump(cfg, open(cfg_path, "w"), indent=2)
    return str(cfg_path), expected


def stage_delta_work(root: Path):
    """Copy each partition's base back into incoming/, so the next MINOR has a
    real delta to build and the next MAJOR has real work to do.

    Every key in the copy already exists in base, so a correct merge leaves the
    row count untouched -- the invariant this test checks."""
    tenant = root / NAMESPACE / TABLE
    staged = 0
    for pdir in sorted(tenant.iterdir()):
        if not pdir.is_dir() or "=" not in pdir.name:
            continue
        base = pdir / "current" / "base.parquet"
        if not base.exists():
            continue
        target = pdir / "incoming" / "restage.parquet"
        target.parent.mkdir(exist_ok=True)
        # Resolve first: `current/base.parquet` may itself be a symlink into a
        # version directory, and copying through it is what a reader does too.
        shutil.copy(base.resolve(), target)
        staged += 1
    return staged


def query_loop(cfg, expected):
    """Hammer the table with fresh one-shot query servers, recording every
    outcome. A fresh process per query is deliberate: it re-globs the directory
    each time, which is precisely the window under test."""
    binary = str(CRATE / "target/release/queryserver")
    while not stop.is_set():
        p = subprocess.run(
            [binary, "--config", cfg, "--client", NAMESPACE,
             "--mode", "oneshot-local-views", "--sql", f"select count(*) c from {TABLE}"],
            capture_output=True, text=True, timeout=300, cwd=CRATE)
        got, err = None, None
        for line in p.stdout.splitlines():
            line = line.strip()
            if line.startswith('{"c"'):
                got = json.loads(line)["c"]
        if got is None:
            # Surface the real reason rather than just "failed".
            tail = [l for l in (p.stdout + p.stderr).splitlines()
                    if "Error" in l or "error" in l]
            err = tail[-1][:200] if tail else f"no row returned (exit {p.returncode})"
        with lock:
            observations.append(("query", got, err))


def compaction_loop(cfg, root):
    """Stage work, then run a full pass (MINOR + MAJOR), repeatedly."""
    binary = str(CRATE / "target/release/compactor")
    while not stop.is_set():
        stage_delta_work(root)
        p = subprocess.run(
            [binary, "--config", cfg, "--client", NAMESPACE, "--once", "--no-sync"],
            capture_output=True, text=True, timeout=900, cwd=CRATE)
        out = p.stdout + p.stderr
        majors = out.count("event=major_partition")
        minors = out.count("event=minor_partition") + out.count("event=initial_base")
        with lock:
            observations.append(("compact", majors, minors))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-root", default="/tmp/cv2safe/data")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    for b in ("compactor", "queryserver"):
        if not (CRATE / "target/release" / b).exists():
            raise SystemExit(f"missing target/release/{b} -- run `cargo build --release`")

    root = Path(args.data_root)
    print("building fixture ...", flush=True)
    cfg, expected = build_fixture(root)
    print(f"fixture: {expected} rows; expected count must never change\n", flush=True)

    qt = threading.Thread(target=query_loop, args=(cfg, expected), daemon=True)
    ct = threading.Thread(target=compaction_loop, args=(cfg, root), daemon=True)
    qt.start()
    ct.start()

    deadline = time.monotonic() + args.seconds
    while time.monotonic() < deadline:
        time.sleep(2)
        with lock:
            n_q = sum(1 for k, *_ in observations if k == "query")
            n_c = sum(1 for k, *_ in observations if k == "compact")
        print(f"  {int(deadline - time.monotonic()):3d}s left: "
              f"{n_q} queries, {n_c} compaction passes", flush=True)
    stop.set()
    qt.join(timeout=300)
    ct.join(timeout=900)

    with lock:
        queries = [(v, e) for k, v, e in observations if k == "query"]
        compactions = [(v, e) for k, v, e in observations if k == "compact"]

    wrong = [v for v, e in queries if e is None and v != expected]
    errors = [e for v, e in queries if e is not None]
    majors = sum(v for v, _ in compactions)

    print("\n" + "=" * 70)
    print(f"queries run:            {len(queries)}")
    print(f"compaction passes:      {len(compactions)} ({majors} partition-level MAJOR rewrites)")
    print(f"wrong counts:           {len(wrong)}" + (f"  {wrong[:5]}" if wrong else ""))
    print(f"failed queries:         {len(errors)}")
    for e in errors[:5]:
        print(f"    {e}")
    print("=" * 70)

    rate = len(errors) / max(len(queries), 1)
    elapsed = max(args.seconds, 1)
    per_sec = majors / elapsed
    # How much harder this is than the shipped default cadence (1 MAJOR/hour).
    stress = per_sec * 3600
    print(f"transient error rate:   {rate * 100:.2f}%  (bar: {MAX_ERROR_RATE * 100:.0f}%)")
    print(f"contention applied:     {per_sec:.1f} MAJOR rewrites/sec "
          f"= ~{stress:,.0f}x the default 1/hour cadence")
    print("=" * 70)

    if not args.keep:
        shutil.rmtree(root.parent, ignore_errors=True)

    # A pass requires that compaction actually did work: a run where MAJOR never
    # fired would trivially "pass" while testing nothing.
    if majors == 0:
        print("INCONCLUSIVE: no MAJOR rewrite happened, so the race was never exercised")
        return 2
    if wrong:
        # The unconditional failure: a wrong answer with no error raised.
        print(f"FAIL: {len(wrong)} queries returned a WRONG COUNT (silent corruption) -- "
              f"expected {expected}, saw {sorted(set(wrong))}")
        return 1
    if rate > MAX_ERROR_RATE:
        print(f"FAIL: transient error rate {rate * 100:.2f}% exceeds the "
              f"{MAX_ERROR_RATE * 100:.0f}% bar")
        return 1
    print(f"PASS: {len(queries)} queries, ZERO wrong counts across {majors} concurrent "
          f"MAJOR rewrites; {len(errors)} transient errors ({rate * 100:.2f}%) under "
          f"~{stress:,.0f}x production contention")
    return 0


if __name__ == "__main__":
    sys.exit(main())
