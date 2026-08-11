#!/usr/bin/env python3
"""
Replays ../../mongo-dump/hesabimstb/mongo-stream.jsonl by pacing events
according to their real `capturedAt` deltas (scaled by SPEED) and writing
them as batched, newline-delimited JSON files into a directory Flink's
`filesystem` table connector watches in streaming mode -- see
flink-sql/03_create_file_sources.sql and ARCHITECTURE.md §2 for why this
replaced a Kafka hop that added a real subsystem (broker + connector jar)
for something that was, in this PoC, just relaying paced bytes.

Real capture window (see ARCHITECTURE.md §6): 2026-07-21T07:47:09Z to
2026-07-21T10:02:44Z (~2h15m, 907,089 events: 740,213 update / 157,894
insert, 568,875 user / 329,232 installation). At SPEED=5 that's ~27 minutes
wall clock; at SPEED=1 it's real-time.

Usage:
  SPEED=5 python cdc_file_producer.py
  RESUME=1 SPEED=5 python cdc_file_producer.py   # resume from the last graceful-shutdown offset

Graceful shutdown / resume (see run.py's --stop/--resume):
  On SIGTERM (docker compose stop's default signal), this finishes the
  current line, flushes the writers, and persists the exact byte offset it
  had reached in STREAM_PATH to OFFSET_FILE -- instead of dying mid-batch
  and losing that position. With RESUME=1, startup seeks to that saved
  offset before replaying, instead of starting from byte 0 again.
"""
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime

from file_staging import BatchFileWriter

logging.basicConfig(
    level=logging.INFO,
    # %(msecs)03d explicit rather than relying on logging's undocumented
    # default (it silently appends ",%03d" msecs to %(asctime)s only when
    # datefmt is left unset) -- spelled out here so ms precision is visible
    # in the code, not an implicit side effect of NOT setting datefmt.
    format="%(asctime)s.%(msecs)03d %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("cdc-producer")

STREAM_PATH = os.environ.get("MONGO_STREAM_PATH", "/data/mongo-dump/hesabimstb/mongo-stream.jsonl")
SPEED = float(os.environ.get("SPEED", "1"))
STAGING_DIR = os.environ.get("STAGING_DIR", "/staging")
RESUME = os.environ.get("RESUME", "0") == "1"
# Lives alongside (not inside) the two WRITERS' output dirs below, so it's
# never mistaken for a data file by Flink's directory-watching source.
OFFSET_FILE = os.environ.get("OFFSET_FILE", f"{STAGING_DIR}/.offsets/cdc.offset")

WRITERS = {
    "user": BatchFileWriter(f"{STAGING_DIR}/cdc/user", prefix="user"),
    "installation": BatchFileWriter(f"{STAGING_DIR}/cdc/installation", prefix="installation"),
}

_shutdown_requested = False


def _handle_sigterm(signum, frame):
    # Deliberately just a flag, not doing the flush/save here -- signal
    # handlers should stay tiny; the main loop checks this every line and
    # does the actual (non-signal-safe) file I/O once it's safely between
    # iterations.
    global _shutdown_requested
    _shutdown_requested = True


signal.signal(signal.SIGTERM, _handle_sigterm)


def parse_captured_at(s):
    # e.g. "2026-07-21T07:47:09.243Z"
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ")


MINUTE_LOG_INTERVAL_S = 60.0


def main():
    prev_ts = None
    emitted, skipped = 0, 0
    started_at = time.monotonic()
    last_minute_log = started_at
    minute_counts = {"user": 0, "installation": 0}
    interrupted = False

    offset = 0
    if RESUME and os.path.exists(OFFSET_FILE):
        with open(OFFSET_FILE) as f:
            offset = int(f.read().strip() or 0)
        log.info("RESUME=1: resuming %s from saved byte offset %d", STREAM_PATH, offset)
    elif RESUME:
        log.info("RESUME=1 but no offset file at %s yet -- starting from the beginning", OFFSET_FILE)

    with open(STREAM_PATH, "r") as f:
        if offset:
            f.seek(offset)
        while True:
            if _shutdown_requested:
                log.info("SIGTERM received -- stopping after the current position, "
                         "not mid-batch (offset %d saved below)", offset)
                interrupted = True
                break

            # readline() (not `for line in f`) is required for f.tell() to
            # be trustworthy afterwards -- Python's docs note that mixing
            # iteration with tell()/seek() on a text-mode file is unreliable
            # because of internal read-ahead buffering; readline() in an
            # explicit loop is the documented-safe pattern.
            raw_line = f.readline()
            if raw_line == "":
                break  # real EOF, not a blank line (which is just "\n")
            offset = f.tell()

            line = raw_line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                skipped += 1
                continue

            coll = event.get("coll")
            writer = WRITERS.get(coll)
            if writer is None:
                # top-level `op` here is the CDC envelope op (insert/update/delete),
                # NOT fullDocument.op (carrier name) -- see ARCHITECTURE.md §6.
                skipped += 1
                continue

            ts = parse_captured_at(event["capturedAt"])
            if prev_ts is not None and SPEED > 0:
                real_gap = (ts - prev_ts).total_seconds()
                sleep_for = max(0.0, real_gap / SPEED)
                if sleep_for > 0:
                    time.sleep(min(sleep_for, 5.0))  # cap pathological gaps
            prev_ts = ts

            writer.add({
                "capturedAt": event["capturedAt"],
                "op": event.get("op"),
                "coll": coll,
                "id": event.get("id"),
                "fullDocument": json.dumps(event.get("fullDocument")) if event.get("fullDocument") else None,
            })
            emitted += 1
            minute_counts[coll] += 1
            if emitted % 50_000 == 0:
                log.info("emitted %d events (skipped %d) -- elapsed %.1fs wall clock",
                          emitted, skipped, time.monotonic() - started_at)

            now = time.monotonic()
            if now - last_minute_log >= MINUTE_LOG_INTERVAL_S:
                log.info("last %.0fs: user=%d installation=%d (%d total)",
                          now - last_minute_log, minute_counts["user"], minute_counts["installation"],
                          minute_counts["user"] + minute_counts["installation"])
                minute_counts = {"user": 0, "installation": 0}
                last_minute_log = now

    for name, writer in WRITERS.items():
        writer.flush()
        log.info("%s: %d files, %d records", name, writer.files_written, writer.records_written)

    os.makedirs(os.path.dirname(OFFSET_FILE), exist_ok=True)
    with open(OFFSET_FILE, "w") as f:
        f.write(str(offset))
    log.info("saved offset %d to %s (%s)", offset, OFFSET_FILE,
              "graceful shutdown" if interrupted else "reached end of stream")

    log.info("done: emitted %d, skipped %d, wall clock %.1fs (speed=%sx)%s",
              emitted, skipped, time.monotonic() - started_at, SPEED,
              " -- stopped early via SIGTERM" if interrupted else "")


if __name__ == "__main__":
    sys.exit(main())
