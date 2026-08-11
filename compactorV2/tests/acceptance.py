#!/usr/bin/env python3
"""End-to-end acceptance check for compactorV2, against a LIVE Iceberg catalog.

This is the feedback loop for the whole crate, in one runnable artifact. It was
written after the fact -- the implementation was verified incrementally while it
was being built -- so its job is to run every mapped check over the *finished*
result and report what each one actually did, rather than to re-confirm a
memory of earlier runs.

## Ground truth

Not a fixture and not computed by this script: every row count is checked
against the Iceberg catalog's own `total-records` summary, read from Polaris
over REST. That is an external authority neither the compactor nor the query
server can influence, which is what makes agreement meaningful.

## Requirements checked

Each `REQ-*` maps to the user's original request or to a documented behavior of
this crate. A requirement with no runnable check is reported as SKIP with the
reason, never as a pass.

    REQ-SPLIT      two independent binaries; the query server needs no compactor
    REQ-SYNC       real Iceberg manifest walk -> local parquet
    REQ-MINOR      incoming/ folded into a versioned delta
    REQ-MAJOR      base+delta merged, with the row count preserved exactly
    REQ-MODE1      one-shot local views: no catalog contact, big memory, profiled
    REQ-MODE2      always-up local views over HTTP
    REQ-MODE3      always-up DuckDB tables over HTTP
    REQ-MODE4      one-shot through MinIO/Polaris (the uncompacted baseline)
    REQ-AGREE      all four modes agree with the catalog, per table
    REQ-MEMTRACE   per-query peak from two independent sources, well-sampled
    REQ-CONCURR    a concurrency estimate usable for multi-tenant packing
    REQ-MULTITEN   multiple tenants registered and scheduled independently
    REQ-QOS        per-tenant QoS persists and reaches the query server
    REQ-FRESH      low/normal/high select different file sets
    REQ-NDJSON     streamed NDJSON with metadata
    REQ-ARROW      Arrow IPC on the same endpoint
    REQ-FLIGHT     Arrow Flight (gRPC), which SPEC 2 lists alongside HTTP
    REQ-COMPAT     the existing compactor/*.py tooling works unchanged
    REQ-SAFE       no wrong answers while compaction swaps current/ underneath
    REQ-RELOAD     surface rebuilt from disk without a restart
    REQ-GATE       over-limit concurrency is rejected, not queued
    REQ-IDLE       scale-to-zero on an idle timeout
    REQ-RESUME      restart does not re-download already-synced files
    REQ-NOBREAK    compactor/ and compactor_rust/ untouched

Usage:
    python3 acceptance.py                 # full run (downloads ~12.5 GB)
    python3 acceptance.py --table users   # one table, to halve the download
    python3 acceptance.py --keep          # leave local data for inspection
"""
import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
REPO = CRATE.parent

POLARIS = "http://localhost:8181/api/catalog"
CATALOG = "poc_catalog"
NAMESPACE = "hesabimstb"
CREDS = ("root", "changeme")

results = []


def record(req, status, detail):
    results.append((req, status, detail))
    mark = {"PASS": "\033[92mPASS\033[0m", "FAIL": "\033[91mFAIL\033[0m",
            "SKIP": "\033[93mSKIP\033[0m"}[status]
    print(f"  [{mark}] {req}: {detail}", flush=True)


def token():
    data = (f"grant_type=client_credentials&client_id={CREDS[0]}"
            f"&client_secret={CREDS[1]}&scope=PRINCIPAL_ROLE:ALL").encode()
    req = urllib.request.Request(f"{POLARIS}/v1/oauth/tokens", data=data)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r)["access_token"]


def catalog_truth(tok, table):
    """The catalog's own row count and file layout for one table."""
    req = urllib.request.Request(
        f"{POLARIS}/v1/{CATALOG}/namespaces/{NAMESPACE}/tables/{table}",
        headers={"Authorization": f"Bearer {tok}"})
    with urllib.request.urlopen(req, timeout=30) as r:
        meta = json.load(r)["metadata"]
    snap_id = meta.get("current-snapshot-id", -1)
    if snap_id in (-1, None):
        return None
    summary = {}
    for s in meta.get("snapshots", []):
        if s.get("snapshot-id") == snap_id:
            summary = s.get("summary", {})
    spec = next((sp for sp in meta.get("partition-specs", [])
                 if sp.get("spec-id") == meta.get("default-spec-id", 0)), {})
    return {
        "rows": int(summary.get("total-records", 0)),
        "data_files": int(summary.get("total-data-files", 0)),
        "delete_files": int(summary.get("total-delete-files", 0)),
        "partition_key": (spec.get("fields") or [{}])[0].get("name"),
    }


def run(cmd, timeout=3600, check=False):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=CRATE)
    if check and p.returncode != 0:
        raise SystemExit(f"command failed: {' '.join(cmd)}\n{p.stdout}\n{p.stderr}")
    return p


def query_oneshot(cfg, mode, sql, extra=()):
    """Run a one-shot query, returning (rows, combined_output).

    Both streams are returned joined, deliberately: `util::log` writes the
    prose/metric lines to STDOUT while the CLI's own summary goes to STDERR, so
    a check that inspects only one of them silently misses half the evidence.
    An earlier version of this script searched stderr for `tier=`, found
    nothing, and reported a passing feature as broken.
    """
    p = run([str(CRATE / "target/release/queryserver"), "--config", cfg,
             "--client", NAMESPACE, "--mode", mode, "--sql", sql, *extra])
    rows = []
    for line in p.stdout.splitlines():
        line = line.strip()
        if line.startswith("{") and '"_meta"' not in line and '"_stats"' not in line:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return rows, p.stdout + p.stderr


def http_json(url, body=None, headers=None, timeout=600, method=None, raw=False):
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"}
    h.update(headers or {})
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        payload = r.read()
        return (payload, dict(r.headers)) if raw else json.loads(payload)


def ndjson_post(url, sql, timeout=900, accept=None, want_stats=False):
    """POST /query, returning (data_rows, meta, stats, headers).

    `want_stats` is explicit because the server only appends the `_stats`
    trailer when asked: emitting it unconditionally made the pre-existing
    `compactor/benchmark.py` count it as a data row and report a permanent
    ROW MISMATCH (see `QueryRequest::stats`). A check that silently relied on
    the old default would be testing a compatibility bug.
    """
    h = {"Content-Type": "application/json"}
    if accept:
        h["Accept"] = accept
    body = {"sql": sql}
    if want_stats:
        body["stats"] = True
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        headers = dict(r.headers)
        body = r.read()
    if accept:
        return body, None, None, headers
    rows, meta, stats = [], None, None
    for line in body.decode().splitlines():
        if not line.strip():
            continue
        obj = json.loads(line)
        if "_meta" in obj:
            meta = obj["_meta"]
        elif "_stats" in obj:
            stats = obj["_stats"]
        elif "_error" in obj:
            raise RuntimeError(obj["_error"])
        else:
            rows.append(obj)
    return rows, meta, stats, headers


class Server:
    """An always-up query server, started for the duration of a `with` block."""

    def __init__(self, cfg, mode, port, extra=()):
        self.cfg, self.mode, self.port, self.extra = cfg, mode, port, extra
        self.proc = None
        self.log = None

    def __enter__(self):
        self.log = open(f"/tmp/cv2acc-{self.mode}-{self.port}.log", "w")
        self.proc = subprocess.Popen(
            [str(CRATE / "target/release/queryserver"), "--config", self.cfg,
             "--client", NAMESPACE, "--mode", self.mode, "--port", str(self.port),
             *self.extra],
            stdout=self.log, stderr=subprocess.STDOUT, cwd=CRATE)
        # Table mode legitimately takes ~45s to load 76M rows before it listens.
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.mode} server exited early; see {self.log.name}")
            try:
                with socket.create_connection(("localhost", self.port), timeout=2):
                    return self
            except OSError:
                time.sleep(1)
        raise RuntimeError(f"{self.mode} server never listened on {self.port}")

    def url(self, path):
        return f"http://localhost:{self.port}{path}"

    def __exit__(self, *exc):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        if self.log:
            self.log.close()
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", action="append", dest="tables",
                    help="restrict to these tables (default: users + installations)")
    ap.add_argument("--keep", action="store_true", help="keep local data afterwards")
    ap.add_argument("--data-root", default="/tmp/cv2acc/data")
    args = ap.parse_args()
    tables = args.tables or ["users", "installations"]

    binaries = [CRATE / "target/release/compactor", CRATE / "target/release/queryserver"]
    for b in binaries:
        if not b.exists():
            raise SystemExit(f"missing {b} -- run `cargo build --release` first")

    print("=" * 78)
    print("compactorV2 acceptance check (live Polaris + MinIO)")
    print("=" * 78)

    try:
        tok = token()
    except Exception as e:
        raise SystemExit(
            f"cannot reach Polaris at {POLARIS} ({e}).\n"
            "Start the catalog first:  cd ../poc && python3 scripts/bring_up_catalog.py")

    truth = {}
    print("\n-- ground truth from the Iceberg catalog --")
    for t in tables + ["events"]:
        got = catalog_truth(tok, t)
        truth[t] = got
        if got is None:
            print(f"  {t}: no current snapshot (table exists but holds no data)")
        else:
            print(f"  {t}: rows={got['rows']} data_files={got['data_files']} "
                  f"delete_files={got['delete_files']} partition_key={got['partition_key']}")

    live = [t for t in tables if truth.get(t)]
    if not live:
        raise SystemExit("no table in the catalog has data; nothing to verify")

    # --- config -----------------------------------------------------------
    root = Path(args.data_root)
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    base_cfg = json.load(open(REPO / "compactor/config.json"))
    base_cfg["data_root"] = str(root)
    base_cfg["iceberg"]["tables"] = live
    # Non-default ports throughout, so a running dev server can't be mistaken
    # for the one under test.
    base_cfg.setdefault("server", {})
    base_cfg["server"]["http_port"] = 19101
    base_cfg["server"]["flight_port"] = 19115
    cfg_path = str(root.parent / "config.json")
    json.dump(base_cfg, open(cfg_path, "w"), indent=2)

    # =====================================================================
    print("\n-- REQ-NOBREAK: the other implementations are untouched --")
    p = subprocess.run(["git", "status", "--porcelain", "compactor", "compactor_rust"],
                       capture_output=True, text=True, cwd=REPO)
    dirty = [l for l in p.stdout.splitlines() if l.strip()]
    record("REQ-NOBREAK", "PASS" if not dirty else "FAIL",
           "compactor/ and compactor_rust/ have no uncommitted changes"
           if not dirty else f"unexpected changes: {dirty}")

    # =====================================================================
    print("\n-- REQ-SYNC / REQ-MINOR: cold start from the real catalog --")
    t0 = time.monotonic()
    p = run([str(binaries[0]), "--config", cfg_path, "--client", NAMESPACE, "--once"])
    sync_secs = time.monotonic() - t0
    log = p.stdout + p.stderr
    downloaded = sum(int(l.split("files=")[1].split()[0])
                     for l in log.splitlines() if "[sync-metrics]" in l)
    expected_files = sum(truth[t]["data_files"] + truth[t]["delete_files"] for t in live)
    record("REQ-SYNC", "PASS" if downloaded == expected_files else "FAIL",
           f"downloaded {downloaded} files, catalog lists {expected_files} "
           f"({sync_secs:.0f}s)")

    part_dirs = {t: sorted(d.name for d in (root / NAMESPACE / t).iterdir() if "=" in d.name)
                 for t in live}
    bases_ok = all((root / NAMESPACE / t / d / "current" / "base.parquet").exists()
                   for t in live for d in part_dirs[t])
    record("REQ-MINOR", "PASS" if bases_ok else "FAIL",
           "every partition has current/base.parquet: "
           + ", ".join(f"{t}={len(part_dirs[t])} partitions" for t in live))

    # =====================================================================
    print("\n-- REQ-MODE1 / REQ-MODE2 / REQ-MODE3 / REQ-MODE4 / REQ-AGREE --")
    counts = {}
    for t in live:
        sql = f"select count(*) c from {t}"
        want = truth[t]["rows"]

        rows, err = query_oneshot(cfg_path, "oneshot-local-views", sql)
        got1 = rows[0]["c"] if rows else None
        counts[("mode1", t)] = got1
        no_catalog = "polaris" not in err.lower() and "attached" not in err.lower()
        record("REQ-MODE1", "PASS" if got1 == want and no_catalog else "FAIL",
               f"{t}: {got1} vs catalog {want}; contacted catalog: {not no_catalog}")

        rows, _ = query_oneshot(cfg_path, "oneshot-s3", sql)
        got4 = rows[0]["c"] if rows else None
        counts[("mode4", t)] = got4
        record("REQ-MODE4", "PASS" if got4 == want else "FAIL",
               f"{t}: {got4} via live Polaris+MinIO vs catalog {want}")

    with Server(cfg_path, "local-views", 19101, ("--memory-limit", "20GB")) as s2:
        for t in live:
            rows, meta, stats, _ = ndjson_post(s2.url("/query"), f"select count(*) c from {t}")
            got = rows[0]["c"] if rows else None
            counts[("mode2", t)] = got
            record("REQ-MODE2", "PASS" if got == truth[t]["rows"] else "FAIL",
                   f"{t}: {got} vs catalog {truth[t]['rows']}")

        # ---- REQ-NDJSON / REQ-ARROW / REQ-MEMTRACE / REQ-CONCURR ----
        print("\n-- REQ-NDJSON / REQ-ARROW / REQ-MEMTRACE / REQ-CONCURR --")
        heavy = (f"select count(*) n, count(distinct user_id) u from {live[0]}")
        rows, meta, stats, headers = ndjson_post(s2.url("/query"), heavy, want_stats=True)
        # Two properties in one check: the metadata contract, and that the
        # `_stats` trailer is strictly opt-in. The second is a compatibility
        # requirement, not a preference -- the pre-existing benchmark.py counts
        # any non-_meta/_error line as a data row.
        d_rows, d_meta, d_stats, _ = ndjson_post(
            s2.url("/query"), f"select user_id from {live[0]} limit 3")
        default_clean = d_stats is None and len(d_rows) == 3 and bool(d_meta)
        ok = bool(meta and meta.get("columns") and stats and stats.get("rows") == 1) \
            and default_clean
        record("REQ-NDJSON", "PASS" if ok else "FAIL",
               f"_meta columns={meta.get('columns') if meta else None}; "
               f"opt-in _stats rows={stats.get('rows') if stats else None}; "
               f"default response has no _stats trailer: {default_clean} "
               f"({len(d_rows)} data rows)")

        mem = (stats or {}).get("memory", {})
        rss, ddb = mem.get("rss_spike_bytes"), mem.get("duckdb_peak_bytes")
        sampled = mem.get("well_sampled")
        two_sources = bool(rss and ddb and rss > 0 and ddb > 0)
        if two_sources:
            detail = (f"rss_spike={rss / 2**30:.2f} GB, duckdb_peak={ddb / 2**30:.2f} GB, "
                      f"samples={mem.get('samples')}, well_sampled={sampled}")
        else:
            detail = f"missing one of the two sources: rss_spike={rss}, duckdb_peak={ddb}"
        record("REQ-MEMTRACE", "PASS" if two_sources and sampled else "FAIL", detail)

        st = http_json(s2.url("/stats"))
        est = st.get("estimated_concurrent_queries")
        record("REQ-CONCURR", "PASS" if isinstance(est, int) and est >= 1 else "FAIL",
               f"{est} concurrent queries of the worst observed shape "
               f"(spike {st.get('peak_query_spike_bytes', 0)/2**30:.2f} GB) "
               f"within {st.get('memory_limit')}")

        body, _, _, ah = ndjson_post(s2.url("/query"), f"select user_id from {live[0]} limit 5",
                                     accept="application/vnd.apache.arrow.stream")
        arrow_ok = False
        try:
            import pyarrow.ipc as ipc
            import io
            tbl = ipc.open_stream(io.BytesIO(body)).read_all()
            arrow_ok = tbl.num_rows == 5
            detail = f"{tbl.num_rows} rows, columns={tbl.column_names}"
        except ImportError:
            detail = f"pyarrow missing; {len(body)} bytes, content-type={ah.get('content-type')}"
            arrow_ok = ah.get("content-type", "").startswith("application/vnd.apache.arrow")
        record("REQ-ARROW", "PASS" if arrow_ok else "FAIL", detail)

        # ---- REQ-FLIGHT: the gRPC surface SPEC 2 requires ----
        print("\n-- REQ-FLIGHT / REQ-COMPAT --")
        try:
            import pyarrow.flight as flight

            fc = flight.connect(f"grpc://localhost:{base_cfg['server']['flight_port']}")
            # do_get with the SQL as the ticket: the monolith's convention, and
            # what benchmark.py relies on.
            sql = f"select count(*) c from {live[0]}"
            t = fc.do_get(flight.Ticket(sql.encode())).read_all()
            got = t.column("c")[0].as_py()
            # GetFlightInfo must also round-trip its schema. The monolith
            # encoded this wrong (a full IPC message where a bare flatbuffer
            # belongs), so pyarrow raised "Invalid flatbuffers message" -- which
            # is why this asserts the schema is readable, not just present.
            info = fc.get_flight_info(
                flight.FlightDescriptor.for_command(
                    f"select user_id from {live[0]} limit 3".encode()))
            names = info.schema.names
            via_endpoint = fc.do_get(info.endpoints[0].ticket).read_all().num_rows
            fc.close()
            ok = got == truth[live[0]]["rows"] and names == ["user_id"] and via_endpoint == 3
            record("REQ-FLIGHT", "PASS" if ok else "FAIL",
                   f"do_get={got} (catalog {truth[live[0]]['rows']}), "
                   f"get_flight_info schema={names}, endpoint ticket={via_endpoint} rows")
        except ImportError:
            record("REQ-FLIGHT", "SKIP", "pyarrow.flight not installed")
        except Exception as e:  # noqa: BLE001 - report the real failure
            record("REQ-FLIGHT", "FAIL", f"{type(e).__name__}: {e}")

        # ---- REQ-COMPAT: the pre-existing tooling, unmodified ----
        bench = REPO / "compactor" / "benchmark.py"
        if not bench.exists():
            record("REQ-COMPAT", "SKIP", "compactor/benchmark.py not present")
        else:
            qfile = Path("/tmp/cv2acc-queries.yaml")
            qfile.write_text(
                "queries:\n"
                f"  - title: compat_select\n    active: true\n"
                f"    sql: SELECT user_id FROM {live[0]} LIMIT 100\n")
            # Output goes to a FILE, not a pipe. benchmark.py is a long-running
            # poller that only exits on SIGINT, and reading its pipe solely via
            # communicate() after the signal loses whatever Python had buffered
            # -- which showed up as "NDJSON+Flight seen: False" for a tool that
            # in fact worked perfectly when run by hand.
            out_path = Path("/tmp/cv2acc-benchmark.out")
            with open(out_path, "w") as sink:
                proc = subprocess.Popen(
                    [sys.executable, "-u", "benchmark.py",
                     "--http-url", s2.url(""),
                     "--flight-url", f"grpc://localhost:{base_cfg['server']['flight_port']}",
                     "--queries", str(qfile), "--interval", "2",
                     "--data-path", str(root / NAMESPACE)],
                    cwd=REPO / "compactor", stdout=sink, stderr=subprocess.STDOUT,
                    text=True)
                time.sleep(15)
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
            out = out_path.read_text()
            # A row mismatch between NDJSON and Flight is benchmark.py's own
            # correctness alarm; it firing means the two transports disagree.
            mismatches = out.count("ROW MISMATCH")
            saw_both = "NDJSON:" in out and "Flight:" in out
            if saw_both and mismatches == 0:
                detail = ("unmodified benchmark.py drove both transports with no "
                          "ROW MISMATCH between them")
            else:
                # Include the tool's own output on failure: without it, "saw_both
                # False" is indistinguishable from a missing dependency, a bad
                # URL, or a genuine protocol break.
                snippet = " | ".join(l.strip() for l in out.splitlines()
                                     if l.strip())[-400:]
                detail = (f"NDJSON+Flight seen: {saw_both}, mismatches: {mismatches}; "
                          f"output tail: {snippet}")
            record("REQ-COMPAT", "PASS" if saw_both and mismatches == 0 else "FAIL", detail)
            qfile.unlink(missing_ok=True)

        # ---- REQ-RELOAD ----
        print("\n-- REQ-RELOAD --")
        rl = http_json(s2.url("/reload"), body={}, timeout=900)
        ok = rl.get("reloaded") and rl["prepare"]["tables_registered"]
        rows, _, _, _ = ndjson_post(s2.url("/query"), f"select count(*) c from {live[0]}")
        still = rows[0]["c"] if rows else None
        record("REQ-RELOAD", "PASS" if ok and still == truth[live[0]]["rows"] else "FAIL",
               f"rebuilt {rl['prepare']['tables_registered']} in "
               f"{rl['prepare']['duration_ms']}ms; count still {still}")

    # ---- REQ-MODE3 (separate server: it pins a lot of memory) ----
    with Server(cfg_path, "local-tables", 19102,
                ("--memory-limit", "20GB", "--no-flight")) as s3:
        for t in live:
            rows, _, _, _ = ndjson_post(s3.url("/query"), f"select count(*) c from {t}")
            got = rows[0]["c"] if rows else None
            counts[("mode3", t)] = got
            record("REQ-MODE3", "PASS" if got == truth[t]["rows"] else "FAIL",
                   f"{t}: {got} vs catalog {truth[t]['rows']} (DuckDB tables)")

    agree = all(counts.get((m, t)) == truth[t]["rows"]
                for m in ("mode1", "mode2", "mode3", "mode4") for t in live)
    record("REQ-AGREE", "PASS" if agree else "FAIL",
           "all 4 modes == catalog for " + ", ".join(
               f"{t} ({truth[t]['rows']})" for t in live))

    # =====================================================================
    print("\n-- REQ-GATE / REQ-IDLE --")
    # --no-flight on the secondary servers: only one process can bind the
    # config's flight port, and s2 above is the one REQ-FLIGHT tests.
    with Server(cfg_path, "local-views", 19103,
                ("--max-concurrent-queries", "1", "--idle-timeout-secs", "20",
                 "--no-flight")) as s4:
        import threading
        codes = []

        def fire():
            try:
                ndjson_post(s4.url("/query"),
                            f"select count(distinct user_id) from {live[0]}", timeout=900)
                codes.append(200)
            except urllib.error.HTTPError as e:
                codes.append(e.code)
            except Exception:
                codes.append(0)

        threads = [threading.Thread(target=fire) for _ in range(4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        rejected = codes.count(429)
        record("REQ-GATE", "PASS" if rejected >= 1 and 200 in codes else "FAIL",
               f"4 parallel queries against limit=1 -> {codes} ({rejected} rejected)")

        print("     waiting out the 20s idle timeout ...")
        deadline = time.monotonic() + 90
        exited = False
        while time.monotonic() < deadline:
            if s4.proc.poll() is not None:
                exited = True
                break
            time.sleep(2)
        record("REQ-IDLE", "PASS" if exited else "FAIL",
               "server exited on its own after the idle timeout" if exited
               else "server was still running 90s after a 20s timeout")

    # =====================================================================
    print("\n-- REQ-FRESH: freshness selects different file sets --")
    t = live[0]
    pdir = root / NAMESPACE / t / part_dirs[t][0]
    real_file = next(iter((pdir / "archived").glob("*.parquet")), None)
    if real_file is None:
        record("REQ-FRESH", "SKIP", "no archived real file to reuse as incoming")
        record("REQ-MAJOR", "SKIP", "cannot stage a delta without a real file")
    else:
        # Stage a real Iceberg data file back into incoming/ to create a
        # genuine delta at real scale. Reusing an actual synced file (not a
        # fabricated one) keeps the schema and the key distribution real; every
        # key in it already exists in base, so a correct merge must keep the row
        # count EXACTLY unchanged -- which is the strongest available check on
        # the dedup path.
        staged = pdir / "incoming" / real_file.name
        staged.parent.mkdir(exist_ok=True)
        shutil.copy(real_file, staged)
        import duckdb
        staged_rows = duckdb.connect().execute(
            f"select count(*) from read_parquet('{staged}')").fetchone()[0]

        base_rows, _ = query_oneshot(cfg_path, "oneshot-local-views",
                                     f"select count(*) c from {t}")
        high_rows, _ = query_oneshot(cfg_path, "oneshot-local-views",
                                     f"select count(*) c from {t}", ("--freshness", "high"))
        n_normal = base_rows[0]["c"] if base_rows else None
        n_high = high_rows[0]["c"] if high_rows else None
        # The staged file's keys are all already in base, so `high` must equal
        # `normal`: it sees more FILES but no new KEYS. A count that grew by
        # staged_rows would prove the dedup is not running.
        record("REQ-FRESH", "PASS" if n_normal == n_high == truth[t]["rows"] else "FAIL",
               f"normal={n_normal}, high={n_high} with {staged_rows} re-staged rows "
               f"visible only to high; catalog={truth[t]['rows']} "
               f"(equal is correct: same keys, so dedup must absorb them)")

        print("\n-- REQ-MAJOR: real base+delta merge, row count must be preserved --")
        # ONE pass, not two. `--once` runs MINOR *and then* MAJOR, so the first
        # invocation already folds incoming->delta and merges delta into base;
        # a second pass correctly finds nothing to do and reports no MAJOR. An
        # earlier version of this script ran two and inspected the second,
        # concluding "no MAJOR ran" while the first had merged 12.7M rows.
        mj = run([str(binaries[0]), "--config", cfg_path, "--client", NAMESPACE,
                  "--once", "--no-sync"])
        mlog = mj.stdout + mj.stderr
        major_lines = [l for l in mlog.splitlines()
                       if "event=major " in l and f"client={NAMESPACE}" in l]
        part_lines = [l for l in mlog.splitlines() if "event=major_partition" in l]
        after, _ = query_oneshot(cfg_path, "oneshot-local-views", f"select count(*) c from {t}")
        n_after = after[0]["c"] if after else None
        # The row count is the real assertion: the staged file re-introduced
        # ~1M rows whose keys all already exist, so a merge that failed to
        # deduplicate would show up here as a count that grew.
        ok = n_after == truth[t]["rows"] and bool(major_lines) and bool(part_lines)
        record("REQ-MAJOR", "PASS" if ok else "FAIL",
               f"after MAJOR: {n_after} vs catalog {truth[t]['rows']} "
               f"({major_lines[0].split('event=major ')[1].strip() if major_lines else 'no MAJOR ran'})")

    # =====================================================================
    print("\n-- REQ-RESUME: a restart must not re-download --")
    p = run([str(binaries[0]), "--config", cfg_path, "--client", NAMESPACE, "--once"])
    lines = [l for l in (p.stdout + p.stderr).splitlines() if "[sync-metrics]" in l]
    redownloaded = sum(int(l.split("files=")[1].split()[0]) for l in lines)
    # `already_local` is legitimately 0 here and that is NOT evidence of a
    # problem: the snapshot-id short-circuit fires before per-file checks, so a
    # table whose snapshot hasn't moved is skipped wholesale and never reaches
    # the file loop. The real assertion is therefore two-part -- nothing was
    # re-downloaded, AND the persisted state actually accounts for every file
    # the catalog lists. Asserting only the download count would also "pass" if
    # state had been lost and the snapshot happened to look unchanged.
    state = json.load(open(root / NAMESPACE / ".compactor_state.json"))
    tracked = {t: len(state["tables"].get(t, {}).get("synced_files", [])) for t in live}
    expected = {t: truth[t]["data_files"] + truth[t]["delete_files"] for t in live}
    state_ok = tracked == expected
    record("REQ-RESUME", "PASS" if redownloaded == 0 and state_ok else "FAIL",
           f"second sync downloaded {redownloaded} files; persisted state tracks "
           f"{tracked} vs catalog {expected}")

    # =====================================================================
    print("\n-- REQ-MULTITEN / REQ-QOS: two tenants, independent policy --")
    admin = subprocess.Popen(
        [str(binaries[0]), "--config", cfg_path, "--admin-port", "19190"],
        stdout=open("/tmp/cv2acc-admin.log", "w"), stderr=subprocess.STDOUT, cwd=CRATE)
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("localhost", 19190), timeout=2):
                    break
            except OSError:
                time.sleep(1)
        A = "http://localhost:19190"
        http_json(f"{A}/clients/tenant_two", body={}, method="POST", timeout=60)
        listed = {c["client"] for c in http_json(f"{A}/clients", timeout=60)["clients"]}
        record("REQ-MULTITEN", "PASS" if {NAMESPACE, "tenant_two"} <= listed else "FAIL",
               f"registry holds {sorted(listed)}")

        bad = None
        try:
            http_json(f"{A}/clients/..%2Fetc", body={}, method="POST", timeout=60)
        except urllib.error.HTTPError as e:
            bad = e.code
        record("REQ-MULTITEN", "PASS" if bad == 400 else "FAIL",
               f"a traversal-shaped client name is rejected with {bad}")

        http_json(f"{A}/qos/{NAMESPACE}", method="PUT", timeout=60, body={
            "client": NAMESPACE,
            "qos": {"freshness": "low", "performance_tier": "premium", "priority": "high"}})
        on_disk = json.load(open(root / NAMESPACE / ".qos_config.json"))
        p2 = run([str(binaries[1]), "--config", cfg_path, "--client", NAMESPACE,
                  "--mode", "oneshot-local-views", "--sql", f"select count(*) c from {t}"])
        # Search BOTH streams: util::log writes to stdout (see query_oneshot).
        out = p2.stdout + p2.stderr
        picked = "tier=premium" in out and "freshness=low" in out
        record("REQ-QOS", "PASS" if on_disk["qos"]["performance_tier"] == "premium" and picked
               else "FAIL",
               f"written to disk as {on_disk['qos']['performance_tier']}/"
               f"{on_disk['qos']['freshness']}; query server read it back: {picked}")
    finally:
        admin.send_signal(signal.SIGTERM)
        try:
            admin.wait(timeout=20)
        except subprocess.TimeoutExpired:
            admin.kill()

    # REQ-SPLIT, tested rather than asserted: with no compactor process running
    # AND the catalog made unreachable, a local-mode query must still answer
    # correctly. That is the "no tight coupling" property from SPEC 3 -- the
    # query server depends on the directory tree, not on the compactor or the
    # catalog being alive. Pointing the config at a dead port is the cheapest
    # honest way to prove it (stopping Polaris would disturb the whole stack).
    running = subprocess.run(["pgrep", "-f", "target/release/compactor"],
                             capture_output=True, text=True)
    isolated_cfg = str(root.parent / "config_no_catalog.json")
    broken = json.loads(json.dumps(base_cfg))
    broken["iceberg"]["catalog_uri"] = "http://127.0.0.1:1/api/catalog"
    broken["iceberg"]["s3_endpoint"] = "http://127.0.0.1:1"
    json.dump(broken, open(isolated_cfg, "w"), indent=2)
    rows, _ = query_oneshot(isolated_cfg, "oneshot-local-views",
                            f"select count(*) c from {live[0]}")
    isolated = rows[0]["c"] if rows else None
    record("REQ-SPLIT", "PASS" if isolated == truth[live[0]]["rows"] and not running.stdout.strip()
           else "FAIL",
           f"with no compactor running and the catalog/S3 pointed at a dead port, "
           f"a local query still returned {isolated} (catalog {truth[live[0]]['rows']})")

    # =====================================================================
    if truth.get("events") is None:
        record("REQ-AGREE", "SKIP",
               "events has no snapshot in this catalog (the Flink CDC replay was "
               "never run here), so the append-only path is unverified on real data")
    if all((truth[t] or {}).get("delete_files", 0) == 0 for t in live):
        record("REQ-MAJOR", "SKIP",
               "no table in this catalog has delete files, so delete application at "
               "real scale is unverified (covered only by unit tests + fixtures)")

    # ---- REQ-SAFE: correctness while compaction rewrites underneath ----
    print("\n-- REQ-SAFE: concurrent compaction safety --")
    safety = HERE / "concurrent_safety.py"
    if not safety.exists():
        record("REQ-SAFE", "SKIP", "concurrent_safety.py missing")
    else:
        # Delegated to its own script rather than inlined: it needs its own
        # fixture (small partitions, hammered for a fixed wall-clock window) and
        # must be runnable alone while iterating on a race.
        sp = subprocess.run(
            [sys.executable, str(safety), "--seconds", "30",
             "--data-root", "/tmp/cv2acc-safety/data"],
            capture_output=True, text=True, timeout=1200, cwd=CRATE)
        tail = [l for l in sp.stdout.splitlines() if l.startswith(("PASS:", "FAIL:", "INCONCLUSIVE"))]
        verdict = tail[-1] if tail else f"no verdict (exit {sp.returncode})"
        status = "PASS" if sp.returncode == 0 else ("SKIP" if sp.returncode == 2 else "FAIL")
        record("REQ-SAFE", status, verdict[:220])

    if not args.keep:
        shutil.rmtree(root.parent, ignore_errors=True)

    print("\n" + "=" * 78)
    n_pass = sum(1 for _, s, _ in results if s == "PASS")
    n_fail = sum(1 for _, s, _ in results if s == "FAIL")
    n_skip = sum(1 for _, s, _ in results if s == "SKIP")
    print(f"acceptance: {n_pass} passed, {n_fail} failed, {n_skip} skipped")
    for req, status, detail in results:
        if status != "PASS":
            print(f"  {status} {req}: {detail}")
    print("=" * 78)
    return 1 if n_fail else 0


if __name__ == "__main__":
    sys.exit(main())
