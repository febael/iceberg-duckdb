#!/usr/bin/env python3
"""Simple REPL for querying the compactor API via Arrow Flight or HTTP."""

import argparse
import warnings
warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL")

import time
import sys
import os
import threading
from prompt_toolkit import PromptSession
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.keys import Keys
from prompt_toolkit.formatted_text import HTML
from prompt_toolkit.history import FileHistory

try:
    import pyarrow as pa
    import pyarrow.flight as flight
    HAS_FLIGHT = True
except ImportError:
    HAS_FLIGHT = False

import requests
import json

FLIGHT_URL = "grpc://localhost:8815"
HTTP_URL = "http://localhost:8888/query"
PAGE_SIZE = 10
HISTORY_FILE = os.path.expanduser("~/.compactor_repl_history")
HISTORY_LIMIT = 1000

USE_FLIGHT = False  # Set by args

# Shared, long-lived connections. Previously each query opened a brand new
# Flight gRPC client (FlightQuery._stream_all) or plain requests.post() call
# with no session reuse, and neither was ever closed - over a long REPL
# session this leaked one socket/connection per query. Now there's exactly
# one Flight client and one HTTP session for the whole process, released by
# `cleanup()` on exit.
_flight_client = None
_flight_client_lock = threading.Lock()
_http_session = None

def get_flight_client():
    global _flight_client
    with _flight_client_lock:
        if _flight_client is None:
            _flight_client = flight.connect(FLIGHT_URL)
        return _flight_client

def get_http_session():
    global _http_session
    if _http_session is None:
        _http_session = requests.Session()
    return _http_session

def cleanup():
    """Release the shared Flight client and HTTP session. Call once on
    REPL exit."""
    global _flight_client, _http_session
    if _flight_client is not None:
        try:
            _flight_client.close()
        except Exception:
            pass
        _flight_client = None
    if _http_session is not None:
        try:
            _http_session.close()
        except Exception:
            pass
        _http_session = None

class FilteredHistory(FileHistory):
    """FileHistory that ignores certain commands."""
    IGNORE = {'n', 'q', 'quit', 'exit'}
    
    def store_string(self, string: str) -> None:
        if string.strip().lower() not in self.IGNORE:
            super().store_string(string)

def trim_history_file():
    if not os.path.exists(HISTORY_FILE):
        return
    try:
        with open(HISTORY_FILE, 'r') as f:
            lines = f.readlines()
        entries = [i for i, l in enumerate(lines) if l.startswith('+')]
        if len(entries) > HISTORY_LIMIT:
            start_idx = entries[-HISTORY_LIMIT]
            with open(HISTORY_FILE, 'w') as f:
                f.writelines(lines[start_idx:])
    except:
        pass

bindings = KeyBindings()

@bindings.add(Keys.Escape, 'b')
def _(event):
    buff = event.current_buffer
    pos = buff.document.find_previous_word_beginning()
    if pos:
        buff.cursor_position += pos

@bindings.add(Keys.Escape, 'f')
def _(event):
    buff = event.current_buffer
    pos = buff.document.find_next_word_ending()
    if pos:
        buff.cursor_position += pos

@bindings.add(Keys.Enter)
def _(event):
    event.current_buffer.validate_and_handle()

@bindings.add(Keys.Escape, Keys.Enter)
def _(event):
    event.current_buffer.insert_text('\n')

class FlightQuery:
    """Query via Arrow Flight - streams batches directly."""
    
    def __init__(self, sql: str, raw: bool = False):
        self.sql = sql
        self.raw = raw
        self.rows = []
        self.ttfb = None
        self.start_time = None
        self.stream_done = False
        self.error = None
        self.lock = threading.Lock()
        self.thread = None
        self.client = None
    
    def start(self):
        self.start_time = time.perf_counter()
        self.thread = threading.Thread(target=self._stream_all, daemon=True)
        self.thread.start()
        # Wait for first batch or completion
        while not self.stream_done and not self.rows and not self.error:
            time.sleep(0.01)
    
    def _stream_all(self):
        reader = None
        try:
            self.client = get_flight_client()
            # Skip get_flight_info - call do_get directly with SQL in ticket
            ticket = flight.Ticket(self.sql.encode('utf-8'))
            reader = self.client.do_get(ticket)
            for batch in reader:
                if self.ttfb is None:
                    self.ttfb = (time.perf_counter() - self.start_time) * 1000
                table = pa.Table.from_batches([batch.data])
                rows = table.to_pylist()
                with self.lock:
                    self.rows.extend(rows)
        except Exception as e:
            self.error = str(e)
        finally:
            close_fn = getattr(reader, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception:
                    pass
            self.stream_done = True
    
    def get_page(self, start: int, size: int) -> list:
        with self.lock:
            return self.rows[start:start + size]
    
    def get_buffer_size(self) -> int:
        with self.lock:
            return len(self.rows)
    
    def is_done(self) -> bool:
        return self.stream_done

class HTTPQuery:
    """Fallback: Query via HTTP streaming JSON."""
    
    def __init__(self, sql: str, raw: bool = False):
        self.sql = sql
        self.raw = raw
        self.rows = []
        self.ttfb = None
        self.start_time = None
        self.stream_done = False
        self.error = None
        self.lock = threading.Lock()
        self.thread = None
    
    def start(self):
        self.start_time = time.perf_counter()
        self.thread = threading.Thread(target=self._stream_all, daemon=True)
        self.thread.start()
        while not self.stream_done and not self.rows and not self.error:
            time.sleep(0.01)
    
    def _stream_all(self):
        response = None
        try:
            response = get_http_session().post(HTTP_URL, json={"sql": self.sql}, stream=True, timeout=300)
            for line in response.iter_lines():
                if self.ttfb is None:
                    self.ttfb = (time.perf_counter() - self.start_time) * 1000
                if line:
                    row = json.loads(line)
                    if "error" in row:
                        self.error = row['error']
                        break
                    if "_meta" in row or row.get("_meta"):
                        continue
                    with self.lock:
                        self.rows.append(row)
        except requests.exceptions.ConnectionError:
            self.error = "Connection failed - is the server running?"
        except Exception as e:
            self.error = str(e)
        finally:
            if response is not None:
                try:
                    response.close()
                except Exception:
                    pass
            self.stream_done = True
    
    def get_page(self, start: int, size: int) -> list:
        with self.lock:
            return self.rows[start:start + size]
    
    def get_buffer_size(self) -> int:
        with self.lock:
            return len(self.rows)
    
    def is_done(self) -> bool:
        return self.stream_done

def create_query(sql: str, raw: bool = False):
    """Create appropriate query handler."""
    if USE_FLIGHT and HAS_FLIGHT:
        return FlightQuery(sql, raw)
    return HTTPQuery(sql, raw)

def print_rows(rows: list, offset: int, wide: bool = False):
    if not rows:
        print("\033[90m(no results)\033[0m")
        return
    
    cols = list(rows[0].keys())
    
    if wide:
        for i, row in enumerate(rows):
            for c in cols:
                val = str(row.get(c, ''))
                print(f"\033[1m{c}:\033[0m {val}")
            if i < len(rows) - 1:
                print("---")
        return
    
    widths = {c: min(40, max(len(c), max(len(str(r.get(c, ''))[:40]) for r in rows))) for c in cols}
    
    header = " | ".join(c.ljust(widths[c])[:widths[c]] for c in cols)
    print(f"\033[1m{header}\033[0m")
    print("-" * len(header))
    
    for i, row in enumerate(rows):
        values = " | ".join(str(row.get(c, ''))[:widths[c]].ljust(widths[c]) for c in cols)
        print(f"\033[90m{offset+i+1:3}.\033[0m {values}")

def print_summary(shown: int, total: int, ttfb: float, is_done: bool):
    if is_done:
        print(f"\033[90m[showing {shown} of {total} | TTFB: {ttfb:.1f}ms]\033[0m")
    else:
        print(f"\033[90m[showing {shown} of {total}+ | TTFB: {ttfb:.1f}ms | more arriving...]\033[0m")

def main():
    global USE_FLIGHT
    
    parser = argparse.ArgumentParser(description='Compactor REPL')
    parser.add_argument('--flight', action='store_true', help='Use Arrow Flight (default: HTTP)')
    parser.add_argument('--http', action='store_true', help='Use HTTP (default)')
    args = parser.parse_args()
    
    USE_FLIGHT = args.flight and HAS_FLIGHT
    if args.flight and not HAS_FLIGHT:
        print("Warning: pyarrow not installed, using HTTP")
    
    trim_history_file()
    history = FilteredHistory(HISTORY_FILE)
    session = PromptSession(key_bindings=bindings, history=history)
    
    mode = "Flight" if USE_FLIGHT else "HTTP"
    print(f"\033[1mCompactor REPL\033[0m ({mode})")
    print("  Enter: execute | Alt+Enter: newline | Ctrl+D: exit")
    print("  ↑/↓: history | Ctrl+R: search history | 'n': next page")
    print()
    
    current_query = None
    current_offset = 0
    
    try:
        while True:
            try:
                text = session.prompt(
                    HTML('<b>sql></b> '),
                    prompt_continuation='.... '
                ).strip()

                if not text:
                    continue

                if text.lower() == 'n':
                    if not current_query:
                        print("\033[90m(no active query)\033[0m")
                        continue

                    total = current_query.get_buffer_size()
                    if current_offset >= total and current_query.is_done():
                        print("\033[90m(no more rows)\033[0m")
                        continue

                    while current_offset >= total and not current_query.is_done():
                        time.sleep(0.05)
                        total = current_query.get_buffer_size()

                    page = current_query.get_page(current_offset, PAGE_SIZE)
                    if page:
                        print_rows(page, current_offset, wide=current_query.raw)
                        current_offset += len(page)

                    total = current_query.get_buffer_size()
                    ttfb = current_query.ttfb or 0
                    print_summary(current_offset, total, ttfb, current_query.is_done())

                    if current_offset < total or not current_query.is_done():
                        print("\033[90m(type 'n' for next page)\033[0m")
                    continue

                if text.lower() in ('q', 'quit', 'exit'):
                    break

                is_raw = text.upper().lstrip().startswith(('EXPLAIN', 'PRAGMA', 'DESCRIBE', 'SHOW'))

                current_query = create_query(text, raw=is_raw)
                current_query.start()
                current_offset = 0

                if current_query.error:
                    print(f"\033[91mError: {current_query.error}\033[0m")
                    continue

                page = current_query.get_page(0, PAGE_SIZE)
                if page:
                    print_rows(page, 0, wide=is_raw)
                    current_offset = len(page)

                total = current_query.get_buffer_size()
                ttfb = current_query.ttfb or 0
                print_summary(current_offset, total, ttfb, current_query.is_done())

                if current_offset < total or not current_query.is_done():
                    print("\033[90m(type 'n' for next page)\033[0m")

            except KeyboardInterrupt:
                print()
                continue
            except EOFError:
                print("\nBye!")
                break
    finally:
        # Always release the shared Flight client / HTTP session on exit,
        # including Ctrl+D (EOFError) and unexpected exceptions.
        cleanup()

if __name__ == "__main__":
    main()
