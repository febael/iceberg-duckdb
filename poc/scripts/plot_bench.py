#!/usr/bin/env python3
"""
Turns bench_compaction.py's CSVs into one self-contained HTML report comparing
the compaction strategies.

  python3 scripts/plot_bench.py staging/bench/<stamp>-<suffix>

Writes report.html into that directory. Open it in a browser.

No matplotlib, no pandas, no pip install: this reads the CSVs with the stdlib and
emits HTML that pulls Chart.js from a CDN. The reason is that the numbers being
compared were produced inside containers on someone else's machine, and a report
that needs a working Python plotting stack to open is a report that doesn't get
opened. The only runtime requirement is a browser with network access for the CDN
script tag; everything else, including the data, is inlined.

Four charts, chosen because each answers a question the others can't:

  1. Query latency over time, per strategy. THE headline: does the strategy keep
     targeting queries fast? Log scale, because the spread between a converged
     table and a delete-saturated one was two orders of magnitude.
  2. Delete rows over time, per strategy. The mechanism behind chart 1 -- query
     latency tracks delete pressure, so this is the leading indicator.
  3. Data file count over time, per strategy. Distinguishes "compacting" from
     "converged": a strategy whose file count falls and then goes FLAT has
     finished, one that oscillates is treading water.
  4. Final per-partition shape, grouped bars. Reveals skew a total would hide --
     6 partitions averaging 500MB is a different table from 5 tiny ones plus a
     3GB monster, and only this chart tells them apart.
"""
import csv
import json
import os
import sys
from collections import defaultdict


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


def discover(out_dir):
    """Finds every strategy that actually produced data, rather than assuming the
    canonical three -- an interrupted matrix should still plot what it got."""
    strategies = []
    for name in sorted(os.listdir(out_dir)):
        if name.startswith("queries_") and name.endswith(".csv"):
            strategies.append(name[len("queries_"):-len(".csv")])
    return strategies


def elapsed_minutes(rows):
    """Seconds since that strategy's first sample, so runs that started at
    different wall-clock times overlay on a common x-axis. Comparing them on
    absolute timestamps would just show three non-overlapping lines."""
    if not rows:
        return {}
    base = min(r["ts"] for r in rows)
    out = {}
    for r in rows:
        # ISO-8601 to seconds without dateutil: compare lexicographically for the
        # base, then diff via time tuple. Cheap and dependency-free.
        out[r["ts"]] = _iso_delta_minutes(base, r["ts"])
    return out


def _iso_delta_minutes(a, b):
    from datetime import datetime
    fa = datetime.fromisoformat(a)
    fb = datetime.fromisoformat(b)
    return round((fb - fa).total_seconds() / 60.0, 2)


def series_latency(queries, table, query_name):
    """{strategy: [[minutes, ms], ...]} for one (table, query)."""
    out = defaultdict(list)
    by_strategy = defaultdict(list)
    for r in queries:
        if r["table"] == table and r["query"] == query_name:
            by_strategy[r["strategy"]].append(r)
    for strategy, rows in by_strategy.items():
        mins = elapsed_minutes(rows)
        for r in sorted(rows, key=lambda x: x["ts"]):
            # Failed queries recorded a duration but an ERROR result; plotting
            # them as latency would be a lie, so they're dropped from the line
            # and surfaced in the summary table instead.
            if str(r["result"]).startswith("ERROR"):
                continue
            out[strategy].append([mins[r["ts"]], int(r["duration_ms"])])
    return {k: sorted(v) for k, v in out.items()}


def series_totals(partitions, table, column):
    """{strategy: [[minutes, total], ...]} summing `column` across partitions."""
    by_strategy_ts = defaultdict(lambda: defaultdict(int))
    for r in partitions:
        if r["table"] == table:
            by_strategy_ts[r["strategy"]][r["ts"]] += int(r[column] or 0)
    out = {}
    for strategy, per_ts in by_strategy_ts.items():
        rows = [{"ts": ts} for ts in per_ts]
        mins = elapsed_minutes(rows)
        out[strategy] = sorted([[mins[ts], total] for ts, total in per_ts.items()])
    return out


def final_partition_shape(partitions, table):
    """Last sample per strategy: {strategy: {partition: rows}}."""
    latest = {}
    for r in partitions:
        if r["table"] != table:
            continue
        s = r["strategy"]
        if s not in latest or r["ts"] > latest[s]:
            latest[s] = r["ts"]
    out = defaultdict(dict)
    for r in partitions:
        if r["table"] == table and r["ts"] == latest.get(r["strategy"]):
            out[r["strategy"]][r["partition"]] = int(r["data_rows"] or 0)
    return out


def summarise(queries, partitions, strategies):
    """Per-strategy headline numbers. Median rather than mean for latency: one
    cold-cache first sample or one 2-minute outlier would drag a mean somewhere
    unrepresentative, and the question is what a typical query costs."""
    rows = []
    for s in strategies:
        qs = [r for r in queries if r["strategy"] == s and r["table"] == "users"
              and r["query"] == "full_scan_filter" and not str(r["result"]).startswith("ERROR")]
        durations = sorted(int(r["duration_ms"]) for r in qs)
        errors = len([r for r in queries if r["strategy"] == s
                      and str(r["result"]).startswith("ERROR")])
        ps = [r for r in partitions if r["strategy"] == s and r["table"] == "users"]
        first_ts = min((r["ts"] for r in ps), default=None)
        last_ts = max((r["ts"] for r in ps), default=None)
        def total(ts, col):
            return sum(int(r[col] or 0) for r in ps if r["ts"] == ts) if ts else 0
        rows.append({
            "strategy": s,
            "samples": len(durations),
            "median_ms": durations[len(durations) // 2] if durations else None,
            "min_ms": durations[0] if durations else None,
            "max_ms": durations[-1] if durations else None,
            "errors": errors,
            "delete_rows_start": total(first_ts, "delete_rows"),
            "delete_rows_end": total(last_ts, "delete_rows"),
            "data_files_start": total(first_ts, "data_files"),
            "data_files_end": total(last_ts, "data_files"),
        })
    return rows


HTML = """<!doctype html>
<meta charset="utf-8">
<title>Compaction strategy comparison</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
  body {{ font: 14px/1.5 -apple-system, system-ui, sans-serif; margin: 2rem auto; max-width: 1100px;
         color: #1a1a1a; }}
  h1 {{ font-size: 1.5rem; }} h2 {{ font-size: 1.1rem; margin-top: 2.5rem; }}
  .chart {{ height: 340px; margin: 1rem 0 2rem; }}
  table {{ border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; }}
  th, td {{ border-bottom: 1px solid #e5e5e5; padding: .45rem .6rem; text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; font-weight: 600; }}
  thead th {{ border-bottom: 2px solid #333; }}
  .note {{ background: #f6f8fa; border-left: 3px solid #999; padding: .8rem 1rem; margin: 1rem 0;
           font-size: 13px; }}
  .warn {{ border-left-color: #c0392b; background: #fdf3f2; }}
  code {{ background: #f0f0f0; padding: .1rem .3rem; border-radius: 3px; }}
</style>
<h1>Compaction strategy comparison</h1>
<p><code>{out_dir}</code></p>
{confound_warning}
<div class="note">
<strong>How to read this.</strong> Chart 1 is the outcome that matters: whether
targeting queries stay fast. Chart 2 is the mechanism — query latency tracks
delete-row count, because DuckDB applies equality deletes with nested comparisons
rather than a hash probe, so cost scales with <em>data rows &times; delete rows</em>.
Chart 3 separates "still working" from "converged": a file count that falls and
then goes flat means the strategy finished; one that oscillates is treading water.
Chart 4 checks for skew that the totals hide.
<br><br>
<strong>Caveat on <code>SELECT *</code>.</strong> A literal <code>SELECT *</code> would
measure row transfer, not query latency, so <code>full_scan_filter</code> is used
instead: a full table scan reading a real column and returning a handful of rows.
That is the shape of the actual targeting workload, and it is the query that went
from seconds to ~2 minutes as delete files accumulated.
</div>

<h2>Summary</h2>
<table>
<thead><tr><th>strategy</th><th>samples</th><th>median</th><th>min</th><th>max</th>
<th>errors</th><th>delete rows start &rarr; end</th><th>data files start &rarr; end</th></tr></thead>
<tbody>{summary_rows}</tbody>
</table>

<h2>1. users — targeting query latency (log scale)</h2>
<div class="chart"><canvas id="c1"></canvas></div>
<h2>2. users — delete rows outstanding</h2>
<div class="chart"><canvas id="c2"></canvas></div>
<h2>3. users — data file count</h2>
<div class="chart"><canvas id="c3"></canvas></div>
<h2>4. users — rows per partition, final sample</h2>
<div class="chart"><canvas id="c4"></canvas></div>
<h2>5. installations — targeting query latency (log scale)</h2>
<div class="chart"><canvas id="c5"></canvas></div>

<script>
const PALETTE = ['#2563eb', '#dc2626', '#059669', '#d97706', '#7c3aed'];
function lineChart(id, series, yLabel, logScale) {{
  const datasets = Object.entries(series).map(([name, points], i) => ({{
    label: name, data: points.map(p => ({{x: p[0], y: p[1]}})),
    borderColor: PALETTE[i % PALETTE.length], backgroundColor: PALETTE[i % PALETTE.length],
    tension: 0.2, pointRadius: 2, borderWidth: 2,
  }}));
  new Chart(document.getElementById(id), {{
    type: 'line',
    data: {{ datasets }},
    options: {{ responsive: true, maintainAspectRatio: false, parsing: false,
      scales: {{ x: {{ type: 'linear', title: {{ display: true, text: 'minutes into run' }} }},
                y: {{ type: logScale ? 'logarithmic' : 'linear', title: {{ display: true, text: yLabel }} }} }},
      plugins: {{ legend: {{ position: 'bottom' }} }} }}
  }});
}}
function barChart(id, shape, yLabel) {{
  const partitions = [...new Set(Object.values(shape).flatMap(o => Object.keys(o)))].sort();
  const datasets = Object.entries(shape).map(([name, byPartition], i) => ({{
    label: name, data: partitions.map(p => byPartition[p] || 0),
    backgroundColor: PALETTE[i % PALETTE.length],
  }}));
  new Chart(document.getElementById(id), {{
    type: 'bar', data: {{ labels: partitions, datasets }},
    options: {{ responsive: true, maintainAspectRatio: false,
      scales: {{ y: {{ title: {{ display: true, text: yLabel }} }} }},
      plugins: {{ legend: {{ position: 'bottom' }} }} }}
  }});
}}
lineChart('c1', {users_latency}, 'ms', true);
lineChart('c2', {users_delete_rows}, 'delete rows', false);
lineChart('c3', {users_data_files}, 'data files', false);
barChart('c4', {users_shape}, 'rows');
lineChart('c5', {inst_latency}, 'ms', true);
</script>
"""


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    out_dir = sys.argv[1].rstrip("/")
    if not os.path.isdir(out_dir):
        sys.exit(f"not a directory: {out_dir}")

    strategies = discover(out_dir)
    if not strategies:
        sys.exit(f"no queries_*.csv found in {out_dir} -- has a bench run finished?")
    print(f"[plot] strategies found: {', '.join(strategies)}")

    queries, partitions = [], []
    for s in strategies:
        queries += read_csv(os.path.join(out_dir, f"queries_{s}.csv"))
        partitions += read_csv(os.path.join(out_dir, f"partitions_{s}.csv"))
    print(f"[plot] {len(queries)} query sample(s), {len(partitions)} partition sample(s)")

    confound = ""
    if "CONFOUNDED" in out_dir:
        confound = ('<div class="note warn"><strong>These results are order-confounded.</strong> '
                    'This matrix was run with <code>--no-reset</code>, so each strategy started '
                    'from the table state the previous one left behind. Later strategies inherit '
                    'earlier cleanup, so differences here reflect run order as much as strategy. '
                    'Useful as a smoke test that all three modes work; not a comparison.</div>')

    summary_rows = ""
    for r in summarise(queries, partitions, strategies):
        def fmt(v):
            return "&mdash;" if v is None else f"{v:,}"
        summary_rows += (
            f"<tr><td>{r['strategy']}</td><td>{r['samples']}</td>"
            f"<td>{fmt(r['median_ms'])} ms</td><td>{fmt(r['min_ms'])} ms</td>"
            f"<td>{fmt(r['max_ms'])} ms</td><td>{r['errors']}</td>"
            f"<td>{fmt(r['delete_rows_start'])} &rarr; {fmt(r['delete_rows_end'])}</td>"
            f"<td>{fmt(r['data_files_start'])} &rarr; {fmt(r['data_files_end'])}</td></tr>")

    html = HTML.format(
        out_dir=out_dir,
        confound_warning=confound,
        summary_rows=summary_rows,
        users_latency=json.dumps(series_latency(queries, "users", "full_scan_filter")),
        users_delete_rows=json.dumps(series_totals(partitions, "users", "delete_rows")),
        users_data_files=json.dumps(series_totals(partitions, "users", "data_files")),
        users_shape=json.dumps(final_partition_shape(partitions, "users")),
        inst_latency=json.dumps(series_latency(queries, "installations", "full_scan_filter")),
    )
    report = os.path.join(out_dir, "report.html")
    with open(report, "w") as fh:
        fh.write(html)
    print(f"[plot] wrote {report}")
    print(f"[plot] open it:  open {report}")


if __name__ == "__main__":
    main()
