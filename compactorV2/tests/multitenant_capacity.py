#!/usr/bin/env python3
"""Does the single-server memory measurement actually predict multi-tenant capacity?

## The claim under test

The whole point of the per-query memory profiling (the user's stated reason for
asking for it) is to answer "how many tenants fit on this box". The query server
reports that as arithmetic: `(budget - baseline) / worst_observed_spike`. That is
a *prediction* derived from one process running one query at a time.

Predictions of this shape are routinely wrong, in either direction:

  * **Optimistic** if per-server overhead is not really shared -- N servers each
    pay their own DuckDB buffer manager, page cache pressure, allocator
    fragmentation. Then measured aggregate > N x predicted, and a box sized on
    the estimate gets OOM-killed.
  * **Pessimistic** if the OS shares more than assumed -- the same parquet files
    are in the page cache once, not N times, and RSS counts shared pages per
    process. Then measured aggregate < N x predicted, and the estimate leaves
    money on the table.

Either way the number in the README is unusable until someone checks. This does.

## Method

Start N query servers for N distinct tenants, each over its own copy of the same
data (distinct directories, so no accidental sharing of *local* state), then fire
the same heavy query at all of them simultaneously and sample total RSS across
the whole process group while they run.

Then compare:

    predicted_aggregate = N x (single-server spike measured by the server itself)
    measured_aggregate  = peak(sum of RSS over all N servers) - baseline(sum idle)

and report the ratio. A ratio near 1.0 means the estimate is trustworthy; far
from 1.0 means the README's capacity numbers need the correction factor stated.

Reported, not asserted: this is a measurement script. It fails only if it cannot
obtain the numbers at all.

Usage:
    python3 multitenant_capacity.py --tenants 4 --rows 400000
"""
import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent

BASE_HTTP = 19400


def build_tenants(root: Path, n: int, rows: int, partitions: int = 4):
    """One directory tree per tenant, each holding the same shape of data.

    Separate copies rather than a shared directory: tenants are isolated by
    directory in this design (SPEC §4), and sharing one would measure a
    configuration nobody deploys.
    """
    import duckdb

    if root.exists():
        shutil.rmtree(root)
    con = duckdb.connect()
    per = rows // partitions
    names = []
    for t in range(n):
        client = f"tenant{t}"
        names.append(client)
        for b in range(partitions):
            vdir = root / client / "users" / f"slot_bucket={b}" / "v00001M"
            vdir.mkdir(parents=True)
            lo = b * per
            con.execute(
                f"COPY (SELECT i AS user_id, 'name_padding_value_'||i AS name, "
                f"{b} AS slot_bucket, ['TR','DE','FR','US'][1+(i%4)] AS prf_rgn "
                f"FROM range({lo}, {lo + per}) t(i)) "
                f"TO '{vdir / 'base.parquet'}' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)")
            os.symlink("v00001M", root / client / "users" / f"slot_bucket={b}" / "current")
            (root / client / "users" / f"slot_bucket={b}" / "incoming").mkdir()
    return names, per * partitions


def rss_of(pid: int) -> int:
    """RSS of one process in bytes, via ps (portable across macOS/Linux)."""
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)],
                             capture_output=True, text=True, timeout=10)
        kb = out.stdout.strip().splitlines()
        return int(kb[0]) * 1024 if kb and kb[0].strip() else 0
    except Exception:
        return 0


def total_rss(pids) -> int:
    return sum(rss_of(p) for p in pids)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tenants", type=int, default=4)
    ap.add_argument("--rows", type=int, default=400_000)
    ap.add_argument("--memory-limit", default="20GB")
    ap.add_argument("--data-root", default="/tmp/cv2mt/data")
    ap.add_argument("--mode", default="local-views")
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    qs = CRATE / "target/release/queryserver"
    if not qs.exists():
        raise SystemExit("missing target/release/queryserver -- cargo build --release")

    root = Path(args.data_root)
    print(f"building {args.tenants} tenants x {args.rows} rows ...", flush=True)
    clients, expected = build_tenants(root, args.tenants, args.rows)
    print(f"each tenant holds {expected} rows\n", flush=True)

    cfg_path = root.parent / "config.json"
    json.dump({
        "iceberg": {"namespace": "x", "tables": ["users"], "credentials": "root:changeme"},
        "data_root": str(root),
        "query": {"memory_limit": args.memory_limit, "max_concurrent_queries": 4},
    }, open(cfg_path, "w"), indent=2)

    procs, ports = [], []
    logs = []
    try:
        for i, client in enumerate(clients):
            port = BASE_HTTP + i
            log = open(f"/tmp/cv2mt-{client}.log", "w")
            logs.append(log)
            p = subprocess.Popen(
                [str(qs), "--config", str(cfg_path), "--client", client,
                 "--mode", args.mode, "--port", str(port),
                 "--memory-limit", args.memory_limit, "--no-flight"],
                stdout=log, stderr=subprocess.STDOUT, cwd=CRATE)
            procs.append(p)
            ports.append(port)

        # Wait for all of them to listen.
        deadline = time.monotonic() + 600
        for port in ports:
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("localhost", port), timeout=2):
                        break
                except OSError:
                    time.sleep(0.5)
            else:
                raise SystemExit(f"server on {port} never came up")

        pids = [p.pid for p in procs]
        time.sleep(3)  # let startup allocations settle
        baseline = total_rss(pids)
        print(f"idle aggregate RSS across {len(pids)} servers: "
              f"{baseline / 2**30:.3f} GB", flush=True)

        # Sample total RSS while all N run the same heavy query at once.
        peak = {"v": baseline}
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                peak["v"] = max(peak["v"], total_rss(pids))
                time.sleep(0.02)

        st = threading.Thread(target=sampler, daemon=True)
        st.start()

        heavy = ("select prf_rgn, count(*) n, count(distinct name) u "
                 "from users group by 1 order by n desc")
        results = {}

        def fire(port):
            body = json.dumps({"sql": heavy, "stats": True}).encode()
            req = urllib.request.Request(
                f"http://localhost:{port}/query", data=body,
                headers={"Content-Type": "application/json"})
            t0 = time.monotonic()
            try:
                with urllib.request.urlopen(req, timeout=1800) as r:
                    text = r.read().decode()
                elapsed = (time.monotonic() - t0) * 1000
                spike = None
                rows = 0
                for line in text.splitlines():
                    if not line.strip():
                        continue
                    obj = json.loads(line)
                    if "_stats" in obj:
                        spike = obj["_stats"]["memory"]["rss_spike_bytes"]
                    elif "_meta" not in obj:
                        rows += 1
                results[port] = (rows, elapsed, spike, None)
            except Exception as e:  # noqa: BLE001
                results[port] = (0, 0, None, str(e)[:200])

        print("firing the same heavy query at all tenants simultaneously ...", flush=True)
        threads = [threading.Thread(target=fire, args=(p,)) for p in ports]
        t0 = time.monotonic()
        [t.start() for t in threads]
        [t.join() for t in threads]
        wall = (time.monotonic() - t0) * 1000
        stop.set()
        st.join(timeout=5)

        measured_peak = peak["v"]
        measured_spike = max(measured_peak - baseline, 0)

        per_server_spikes = [v[2] for v in results.values() if v[2]]
        errors = {k: v[3] for k, v in results.items() if v[3]}

        print("\n" + "=" * 74)
        print(f"tenants:                     {len(ports)}")
        print(f"rows per tenant:             {expected}")
        print(f"concurrent wall time:        {wall:.0f} ms")
        for port in ports:
            rows, el, spike, err = results[port]
            s = f"{spike / 2**20:.0f} MB" if spike else "n/a"
            print(f"  :{port}  rows={rows} time={el:.0f}ms self-reported spike={s}"
                  + (f"  ERROR: {err}" if err else ""))
        print("-" * 74)
        if per_server_spikes:
            single = max(per_server_spikes)
            predicted = single * len(ports)
            print(f"worst single-server spike:   {single / 2**20:.0f} MB "
                  f"(each server's own measurement)")
            print(f"PREDICTED aggregate (N x):   {predicted / 2**30:.3f} GB")
            print(f"MEASURED aggregate:          {measured_spike / 2**30:.3f} GB "
                  f"(peak total RSS {measured_peak / 2**30:.3f} GB - idle "
                  f"{baseline / 2**30:.3f} GB)")
            if predicted:
                ratio = measured_spike / predicted
                print(f"RATIO measured/predicted:    {ratio:.2f}x")
                if ratio <= 1.15:
                    print("  -> the per-server estimate is NOT optimistic; multiplying it by "
                          "the tenant count is safe (and may be conservative)")
                else:
                    print(f"  -> the per-server estimate is OPTIMISTIC by {ratio:.2f}x; "
                          "capacity claims must apply this correction factor")
        else:
            print("no per-server spike was reported; cannot compare")
        if errors:
            print(f"errors: {errors}")
        print("=" * 74)
        return 0 if per_server_spikes and not errors else 1

    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()
        for log in logs:
            log.close()
        if not args.keep:
            shutil.rmtree(root.parent, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
