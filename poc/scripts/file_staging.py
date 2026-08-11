"""
Shared helper for the file-based replay producers (cdc_file_producer.py,
events_file_producer.py). Buffers paced records and flushes them as
newline-delimited JSON files that Flink's `filesystem` table connector
picks up in streaming mode (source.monitor-interval) -- replacing the
Kafka hop this PoC used previously (see ARCHITECTURE.md §2).

Flushing writes to a temp file then os.rename()'s it into place. Flink's
filesystem source only sees a file once it exists at its final path, so
this avoids it ever reading a partially-written file -- os.rename is atomic
as long as source and destination are on the same filesystem, which they
are here (both under the same bind-mounted directory).
"""
import json
import os
import time
from pathlib import Path


class BatchFileWriter:
    def __init__(self, directory, batch_size=500, flush_interval_s=2.0, prefix="part"):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.prefix = prefix
        self.buffer = []
        self.last_flush = time.monotonic()
        self.seq = 0
        self.files_written = 0
        self.records_written = 0

    def add(self, record: dict):
        self.buffer.append(record)
        if len(self.buffer) >= self.batch_size or (time.monotonic() - self.last_flush) >= self.flush_interval_s:
            self.flush()

    def flush(self):
        self.last_flush = time.monotonic()
        if not self.buffer:
            return
        self.seq += 1
        name = f"{self.prefix}-{self.seq:08d}-{int(time.time() * 1000)}.json"
        tmp_path = self.directory / f".tmp-{name}"
        final_path = self.directory / name
        with open(tmp_path, "w") as f:
            for rec in self.buffer:
                f.write(json.dumps(rec))
                f.write("\n")
        os.rename(tmp_path, final_path)  # atomic same-filesystem rename
        self.files_written += 1
        self.records_written += len(self.buffer)
        self.buffer = []
