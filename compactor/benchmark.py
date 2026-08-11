#!/usr/bin/env python3
"""
Query benchmark and compaction monitor for Iceberg Compactor.

Usage:
    python3 benchmark.py [--http-url URL] [--flight-url URL] [--interval SECS] [--queries FILE]
"""

import argparse
import time
import json
import statistics
from collections import deque
from datetime import datetime
from pathlib import Path

import yaml

# Try Flight first, fall back to HTTP
try:
    import pyarrow.flight as flight
    HAS_FLIGHT = True
except ImportError:
    HAS_FLIGHT = False

try:
    import requests
    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False


def load_queries(path: str) -> list:
    """Load queries from YAML file"""
    with open(path) as f:
        data = yaml.safe_load(f)
    return data.get("queries", [])


class QueryBenchmark:
    def __init__(self, http_url="http://localhost:8888", flight_url="grpc://localhost:8815"):
        self.http_url = http_url
        self.flight_url = flight_url
        self.flight_client = None
        self.session = requests.Session() if HAS_REQUESTS else None
        
        if HAS_FLIGHT:
            try:
                self.flight_client = flight.connect(flight_url)
                print(f"Connected to Flight server: {flight_url}")
            except Exception as e:
                print(f"Flight connection failed: {e}")

    def close(self):
        """Release the HTTP session and Flight client. Call this when the
        benchmark is done to avoid leaking sockets/connections."""
        if self.session is not None:
            try:
                self.session.close()
            except Exception:
                pass
            self.session = None

        if self.flight_client is not None:
            try:
                self.flight_client.close()
            except Exception:
                pass
            self.flight_client = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
    
    def run_query_http(self, sql, source="local", collect_results=False):
        """Run query via HTTP and return (rows, time_ms, ttfb_ms, error, data)"""
        if not HAS_REQUESTS:
            return None, None, None, "requests not installed", None
        
        start = time.perf_counter()
        try:
            resp = self.session.post(
                f"{self.http_url}/query",
                json={"sql": sql, "source": source},
                headers={"Content-Type": "application/json"},
                stream=True,
                timeout=60
            )
        except Exception as e:
            return None, None, None, f"Connection error: {e}", None
        
        rows = 0
        first_byte_time = None
        error = None
        skipped_lines = 0
        collected = [] if collect_results else None
        
        try:
            for line in resp.iter_lines():
                if first_byte_time is None:
                    first_byte_time = time.perf_counter()
                if line:
                    try:
                        data = json.loads(line)
                        if "_error" in data:
                            error = data["_error"]
                        elif "_meta" not in data:
                            rows += 1
                            if collect_results:
                                collected.append(data)
                    except json.JSONDecodeError as e:
                        skipped_lines += 1
                        if skipped_lines <= 3:
                            print(f"  [WARN] JSON decode error on line {rows + skipped_lines}: {e}")
        finally:
            # Fully consuming iter_lines() normally releases the connection
            # back to the pool, but an exception mid-stream (or an early
            # return) would otherwise leak the socket - close explicitly.
            resp.close()
        
        if skipped_lines > 0:
            print(f"  [WARN] Total skipped lines: {skipped_lines}")
        
        total_time = (time.perf_counter() - start) * 1000
        ttfb = (first_byte_time - start) * 1000 if first_byte_time else total_time
        
        return rows, total_time, ttfb, error, collected
    
    def run_query_flight(self, sql, collect_results=False):
        """Run query via Flight and return (rows, time_ms, ttfb_ms, data)"""
        if not self.flight_client:
            return None, None, None, None
        
        start = time.perf_counter()
        
        # Skip get_flight_info - call do_get directly with SQL in ticket
        ticket = flight.Ticket(sql.encode('utf-8'))
        reader = self.flight_client.do_get(ticket)
        
        first_batch_time = None
        rows = 0
        collected = [] if collect_results else None
        
        try:
            for chunk in reader:
                if first_batch_time is None:
                    first_batch_time = time.perf_counter()
                rows += chunk.data.num_rows
                if collect_results:
                    # Convert Arrow batch to list of dicts
                    collected.extend(chunk.data.to_pylist())
        finally:
            close_fn = getattr(reader, "close", None)
            if callable(close_fn):
                close_fn()
        
        total_time = (time.perf_counter() - start) * 1000
        ttfb = (first_batch_time - start) * 1000 if first_batch_time else total_time
        
        return rows, total_time, ttfb, collected
    
    def benchmark_query(self, sql, title="query", dump_result=False):
        """Benchmark a query using NDJSON and Flight"""
        result = {
            "timestamp": datetime.now().isoformat(),
            "title": title,
        }
        
        # NDJSON (HTTP local source)
        ndjson_rows, ndjson_total, ndjson_ttfb, ndjson_error, ndjson_data = self.run_query_http(sql, source="local", collect_results=dump_result)
        if ndjson_error:
            result["ndjson"] = {"error": ndjson_error}
        else:
            result["ndjson"] = {
                "rows": ndjson_rows,
                "total_ms": round(ndjson_total, 2),
                "ttfb_ms": round(ndjson_ttfb, 2)
            }
        
        # Flight
        flight_data = None
        try:
            flight_rows, flight_total, flight_ttfb, flight_data = self.run_query_flight(sql, collect_results=dump_result)
            if flight_rows is not None:
                result["flight"] = {
                    "rows": flight_rows,
                    "total_ms": round(flight_total, 2),
                    "ttfb_ms": round(flight_ttfb, 2)
                }
            else:
                result["flight"] = {"error": "not available"}
        except Exception as e:
            result["flight"] = {"error": str(e)[:100]}
        
        # Dump results if requested
        if dump_result:
            self._dump_results(title, ndjson_data, flight_data)
        
        # Check row mismatch
        if ndjson_rows is not None and flight_rows is not None and ndjson_rows != flight_rows:
            result["row_mismatch"] = {
                "ndjson": ndjson_rows,
                "flight": flight_rows,
                "diff": ndjson_rows - flight_rows
            }
        
        return result
    
    def _dump_results(self, title, ndjson_data, flight_data):
        """Dump results to files for comparison"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        def clean_row(row):
            """Remove null values and format with double quotes"""
            cleaned = {k: v for k, v in row.items() if v is not None}
            return json.dumps(cleaned)
        
        if ndjson_data:
            filename = f"{title}_ndjson_{timestamp}.result"
            with open(filename, "w") as f:
                f.write(f"# NDJSON results for {title}\n")
                f.write(f"# Rows: {len(ndjson_data)}\n")
                f.write(f"# Timestamp: {timestamp}\n\n")
                for i, row in enumerate(ndjson_data):
                    f.write(f"{i+1:>5}: {clean_row(row)}\n")
            print(f"  Dumped NDJSON results to {filename}")
        
        if flight_data:
            filename = f"{title}_flight_{timestamp}.result"
            with open(filename, "w") as f:
                f.write(f"# Flight results for {title}\n")
                f.write(f"# Rows: {len(flight_data)}\n")
                f.write(f"# Timestamp: {timestamp}\n\n")
                for i, row in enumerate(flight_data):
                    f.write(f"{i+1:>5}: {clean_row(row)}\n")
            print(f"  Dumped Flight results to {filename}")


class DeleteFileMonitor:
    def __init__(self, data_path="./data"):
        self.data_path = Path(data_path)
        self.last_stats = {}
    
    def scan_delete_files(self):
        """Scan for delete files and classify them"""
        stats = {
            "equality_deletes": [],
            "positional_deletes": [],
            "total_equality": 0,
            "total_positional": 0
        }
        
        # Look for delete files in data directory
        for parquet_file in self.data_path.rglob("*.parquet"):
            name = parquet_file.name.lower()
            # Only match actual delete files, not "delta" files
            if "delete" in name or (name.startswith("del") and not name.startswith("delta")):
                # Try to determine type by reading metadata
                file_info = {
                    "path": str(parquet_file),
                    "size_kb": parquet_file.stat().st_size / 1024
                }
                
                # Heuristic: equality deletes usually have column names in schema
                # positional deletes have (file_path, pos) schema
                try:
                    import pyarrow.parquet as pq
                    meta = pq.read_metadata(parquet_file)
                    schema = pq.read_schema(parquet_file)
                    columns = [f.name for f in schema]
                    
                    file_info["columns"] = columns
                    file_info["num_rows"] = meta.num_rows
                    
                    if "file_path" in columns and "pos" in columns:
                        stats["positional_deletes"].append(file_info)
                        stats["total_positional"] += meta.num_rows
                    else:
                        stats["equality_deletes"].append(file_info)
                        stats["total_equality"] += meta.num_rows
                except:
                    pass
        
        return stats
    
    def print_diff(self, current):
        """Print differences from last scan"""
        if not self.last_stats:
            print(f"\n[Delete Files] Initial scan:")
            print(f"  Equality deletes: {len(current['equality_deletes'])} files, {current['total_equality']} rows")
            print(f"  Positional deletes: {len(current['positional_deletes'])} files, {current['total_positional']} rows")
        else:
            eq_diff = current['total_equality'] - self.last_stats.get('total_equality', 0)
            pos_diff = current['total_positional'] - self.last_stats.get('total_positional', 0)
            
            if eq_diff != 0 or pos_diff != 0:
                print(f"\n[Delete Files] Changes:")
                if eq_diff != 0:
                    print(f"  Equality deletes: {eq_diff:+d} rows (total: {current['total_equality']})")
                if pos_diff != 0:
                    print(f"  Positional deletes: {pos_diff:+d} rows (total: {current['total_positional']})")
                
                # Check for conversions
                if eq_diff < 0 and pos_diff > 0:
                    print(f"  [CONVERSION] Equality -> Positional detected!")
                
                # Check for merges (fewer files, same or fewer rows)
                eq_files_diff = len(current['equality_deletes']) - len(self.last_stats.get('equality_deletes', []))
                pos_files_diff = len(current['positional_deletes']) - len(self.last_stats.get('positional_deletes', []))
                
                if pos_files_diff < 0 and pos_diff <= 0:
                    print(f"  [MERGE] Positional delete files merged! ({-pos_files_diff} files reduced)")
        
        self.last_stats = current


def main():
    parser = argparse.ArgumentParser(description="Query benchmark and delete file monitor")
    parser.add_argument("--http-url", default="http://localhost:8888", help="HTTP API URL")
    parser.add_argument("--flight-url", default="grpc://localhost:8815", help="Flight server URL")
    parser.add_argument("--interval", type=int, default=10, help="Query interval in seconds")
    parser.add_argument("--data-path", default="./data/hesabimstb", help="Data directory path")
    parser.add_argument("--queries", default="benchmark_queries.yaml", help="Path to queries YAML file")
    args = parser.parse_args()
    
    print("=" * 70)
    print("Iceberg Compactor Benchmark")
    print("=" * 70)
    print(f"HTTP URL:    {args.http_url}")
    print(f"Flight URL:  {args.flight_url}")
    print(f"Queries:     {args.queries}")
    print(f"Interval:    {args.interval}s")
    print("=" * 70)
    
    # Load queries
    queries = load_queries(args.queries)
    print(f"Loaded {len(queries)} queries:")
    for q in queries:
        print(f"  - {q['title']}: {q.get('description', '')[:50]}")
    print("=" * 70)
    
    benchmark = QueryBenchmark(args.http_url, args.flight_url)
    monitor = DeleteFileMonitor(args.data_path)
    
    iteration = 0
    # Bounded history: an unbounded list here would grow forever across a
    # long-running polling loop, which was part of the reported memory
    # growth. Only the last MAX_SAMPLES are kept for the rolling stats.
    MAX_SAMPLES = 1000
    ndjson_times = deque(maxlen=MAX_SAMPLES)
    flight_times = deque(maxlen=MAX_SAMPLES)
    
    try:
        while True:
            iteration += 1
            print(f"\n{'='*70}")
            print(f"Iteration {iteration} - {datetime.now().strftime('%H:%M:%S')}")
            print("=" * 70)
            
            for q in queries:
                if not q.get("active", True):
                    continue
                title = q["title"]
                sql = q["sql"].strip()
                dump_result = q.get("dump_result", False)
                
                result = benchmark.benchmark_query(sql, title, dump_result=dump_result)
                
                ndjson = result.get("ndjson", {})
                fl = result.get("flight", {})
                
                # Format output
                if "error" in ndjson:
                    ndjson_str = f"ERROR: {ndjson['error']}"
                else:
                    ndjson_str = f"{ndjson['total_ms']:>7.1f}ms  ttfb:{ndjson['ttfb_ms']:>6.1f}ms  rows:{ndjson['rows']}"
                
                if "error" in fl:
                    flight_str = f"ERROR: {fl['error']}"
                else:
                    flight_str = f"{fl['total_ms']:>7.1f}ms  ttfb:{fl['ttfb_ms']:>6.1f}ms  rows:{fl['rows']}"
                
                print(f"\n[{title}]")
                print(f"  NDJSON:  {ndjson_str}")
                print(f"  Flight:  {flight_str}")
                
                if "row_mismatch" in result:
                    m = result["row_mismatch"]
                    print(f"  ⚠️  ROW MISMATCH: ndjson={m['ndjson']} flight={m['flight']} diff={m['diff']}")
                
                if "total_ms" in ndjson:
                    ndjson_times.append(ndjson["total_ms"])
                if "total_ms" in fl:
                    flight_times.append(fl["total_ms"])
            
            # Monitor delete files
            delete_stats = monitor.scan_delete_files()
            monitor.print_diff(delete_stats)
            
            # Print summary stats every 5 iterations
            if iteration % 5 == 0 and ndjson_times:
                print(f"\n[Stats after {iteration} iterations]")
                print(f"  NDJSON avg: {statistics.mean(ndjson_times):.1f}ms, p50: {statistics.median(ndjson_times):.1f}ms")
                if flight_times:
                    print(f"  Flight avg: {statistics.mean(flight_times):.1f}ms, p50: {statistics.median(flight_times):.1f}ms")
            
            time.sleep(args.interval)
            
    except KeyboardInterrupt:
        print("\n\nBenchmark stopped.")
        
        if ndjson_times:
            print(f"\nFinal NDJSON stats ({len(ndjson_times)} samples):")
            print(f"  avg: {statistics.mean(ndjson_times):.1f}ms")
            print(f"  p50: {statistics.median(ndjson_times):.1f}ms")
            print(f"  min: {min(ndjson_times):.1f}ms")
            print(f"  max: {max(ndjson_times):.1f}ms")
        
        if flight_times:
            print(f"\nFinal Flight stats ({len(flight_times)} samples):")
            print(f"  avg: {statistics.mean(flight_times):.1f}ms")
            print(f"  p50: {statistics.median(flight_times):.1f}ms")
            print(f"  min: {min(flight_times):.1f}ms")
            print(f"  max: {max(flight_times):.1f}ms")

    finally:
        # Always release the HTTP session and Flight client, even on
        # KeyboardInterrupt or an unexpected exception, so repeated
        # invocations don't leak sockets/connections.
        benchmark.close()


if __name__ == "__main__":
    main()
