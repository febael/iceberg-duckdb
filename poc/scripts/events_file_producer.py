#!/usr/bin/env python3
"""
Replays ../../mongo-dump/hesabimstb/user_events.json by pacing events
according to their real `ts` deltas (scaled by SPEED) and writing them as
batched, newline-delimited JSON files into a directory Flink's `filesystem`
table connector watches in streaming mode -- see
flink-sql/03_create_file_sources.sql and ARCHITECTURE.md §2. Same replay
approach as cdc_file_producer.py, run as a separate process/container so
the two streams interleave naturally when started at roughly the same
wall-clock moment (see ARCHITECTURE.md §6b: this file covers the same
tenant and the same ~2h15m window as the CDC stream, captured
independently).

Usage:
  SPEED=5 python events_file_producer.py
  RESUME=1 SPEED=5 python events_file_producer.py   # resume from the last graceful-shutdown offset

Graceful shutdown / resume (see run.py's --stop/--resume): same mechanism as
cdc_file_producer.py -- see that file's module docstring for the details.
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
log = logging.getLogger("events-producer")

EVENTS_PATH = os.environ.get("EVENTS_STREAM_PATH", "/data/mongo-dump/hesabimstb/user_events.json")
SPEED = float(os.environ.get("SPEED", "1"))
STAGING_DIR = os.environ.get("STAGING_DIR", "/staging")
RESUME = os.environ.get("RESUME", "0") == "1"
OFFSET_FILE = os.environ.get("OFFSET_FILE", f"{STAGING_DIR}/.offsets/events.offset")

WRITER = BatchFileWriter(f"{STAGING_DIR}/events", prefix="events")

_shutdown_requested = False


def _handle_sigterm(signum, frame):
    global _shutdown_requested
    _shutdown_requested = True


signal.signal(signal.SIGTERM, _handle_sigterm)


def parse_ts(s):
    # e.g. "2026-07-21T07:47:09.000Z"
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ")


MINUTE_LOG_INTERVAL_S = 60.0


def main():
    prev_ts = None
    emitted, skipped = 0, 0
    started_at = time.monotonic()
    last_minute_log = started_at
    minute_count = 0
    interrupted = False

    offset = 0
    if RESUME and os.path.exists(OFFSET_FILE):
        with open(OFFSET_FILE) as f:
            offset = int(f.read().strip() or 0)
        log.info("RESUME=1: resuming %s from saved byte offset %d", EVENTS_PATH, offset)
    elif RESUME:
        log.info("RESUME=1 but no offset file at %s yet -- starting from the beginning", OFFSET_FILE)

    with open(EVENTS_PATH, "r") as f:
        if offset:
            f.seek(offset)
        while True:
            if _shutdown_requested:
                log.info("SIGTERM received -- stopping after the current position, "
                         "not mid-batch (offset %d saved below)", offset)
                interrupted = True
                break

            # readline(), not `for line in f` -- see cdc_file_producer.py's
            # main() for why this is required for f.tell() to stay accurate.
            line = f.readline()
            if line == "":
                break  # real EOF, not a blank line (which is just "\n")
            offset = f.tell()

            raw_line = line.strip()
            if not raw_line:
                continue
            try:
                event = json.loads(raw_line)
            except json.JSONDecodeError:
                skipped += 1
                continue

            if event.get("appkey") != "hesabimstb" or "ts" not in event:
                skipped += 1
                continue

            ts = parse_ts(event["ts"])
            if prev_ts is not None and SPEED > 0:
                real_gap = (ts - prev_ts).total_seconds()
                sleep_for = max(0.0, real_gap / SPEED)
                if sleep_for > 0:
                    time.sleep(min(sleep_for, 5.0))  # cap pathological gaps
            prev_ts = ts

            WRITER.add({
                "appkey": event.get("appkey"),
                "ecode": event.get("ecode"),
                "userid": event.get("userid"),
                "iid": event.get("iid"),
                "exid": event.get("exid"),
                "did": event.get("did"),
                "sid": event.get("sid"),
                "platform": event.get("platform"),
                "appVersion": event.get("appVersion"),
                "revenue": event.get("revenue"),
                "ts": event.get("ts"),
                "raw": raw_line,
            })
            emitted += 1
            minute_count += 1
            if emitted % 50_000 == 0:
                log.info("emitted %d events (skipped %d) -- elapsed %.1fs wall clock",
                          emitted, skipped, time.monotonic() - started_at)

            now = time.monotonic()
            if now - last_minute_log >= MINUTE_LOG_INTERVAL_S:
                log.info("last %.0fs: %d events sent", now - last_minute_log, minute_count)
                minute_count = 0
                last_minute_log = now

    WRITER.flush()

    os.makedirs(os.path.dirname(OFFSET_FILE), exist_ok=True)
    with open(OFFSET_FILE, "w") as f:
        f.write(str(offset))
    log.info("saved offset %d to %s (%s)", offset, OFFSET_FILE,
              "graceful shutdown" if interrupted else "reached end of stream")

    log.info("done: emitted %d, skipped %d, files=%d, wall clock %.1fs (speed=%sx)%s",
              emitted, skipped, WRITER.files_written, time.monotonic() - started_at, SPEED,
              " -- stopped early via SIGTERM" if interrupted else "")


if __name__ == "__main__":
    sys.exit(main())
