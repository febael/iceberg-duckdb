FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# COPY *.py, not an explicit list. The list was file_staging.py,
# cdc_file_producer.py, events_file_producer.py, query_console.py -- and adding
# bench_compaction.py without remembering to extend it produced
# `python: can't open file '/app/bench_compaction.py'` at the END of a 45-minute
# bootstrap, because that is when the container is first run. An explicit list
# buys nothing here (every file in scripts/ is small and Python-only) and its
# failure mode is a missing file discovered as late as possible.
#
# Host-only scripts (run.py, plot_bench.py) get copied too. Harmless: they're a
# few KB and are simply never executed in the container.
COPY *.py ./

# Default command is overridden per-service in docker-compose.yml
CMD ["python", "query_console.py"]
