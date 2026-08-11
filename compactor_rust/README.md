# compactor_rust

Rust port of the Iceberg compactor (`compactor/`), keeping only the **V3.2**
and **V4** freshness strategies. V2, V3.1/V3.3, the bloom filter, the
unimplemented RECON stub, and other dead code from the C++ project were
dropped. Shared logic between V3.2 and V4 (version-directory management,
Iceberg manifest sync, file download) lives once in `src/partition.rs`
instead of being duplicated per-strategy like it was in C++.

## Prerequisites

The compactor needs an Iceberg REST catalog (Polaris) and S3-compatible
storage (MinIO) reachable, same as the C++ version. From this repo's
`poc/` setup:

```bash
cd ../../poc   # or wherever poc/docker-compose.yml lives
docker compose --profile tools up -d minio polaris   # or your normal run.py flow
```

## Build

```bash
cd compactor_rust
cargo build --release
```

## Run

```bash
cargo run --release -- \
  --config ../compactor/config.json \
  --strategy v4 \
  --app-key hesabimstb
```

- `--strategy` — `v3.2` (query-time rewrite over versioned parquet files, also
  accepts `v3_2`/`v32`) or `v4` (DuckDB tables as the query surface, parquet
  as a durability checkpoint). Defaults to `v4`.
- `--config` — path to the same `config.json` format the C++ compactor
  used (see `compactor/config.json` for the fields).
- `--app-key` — logical tenant/app key; local state lives under
  `./data/<app_key>` relative to the working directory. Point this at (or
  symlink in) the same directory the C++ version used, e.g.
  `compactor/data/hesabimstb`, to reuse existing local parquet/state
  instead of re-downloading everything from S3.

The binary logs to stdout and to `compactor.log` in the working directory.

## Serving queries

Once running, it exposes:

- **HTTP** on `:8888` (`server.http_port` in config) — `POST /query`
  (NDJSON or Arrow IPC via `Accept: application/vnd.apache.arrow.stream`),
  `GET /health`, `GET /cache/stats`, `POST /query/analyze`.
- **Arrow Flight** (gRPC) on `:8815` (`server.flight_port`) — ticket is the
  raw SQL string.

The existing Python tooling in `../compactor/` works against it unchanged:

```bash
cd ../compactor
python3 repl.py --flight            # or --http
python3 benchmark.py --queries benchmark_queries.yaml
```

## Layout

| File | Purpose |
|---|---|
| `src/main.rs` | CLI, wiring, HTTP + Flight server startup |
| `src/config.rs` | `config.json` parsing (`AppConfig` and friends) |
| `src/util.rs` | Logging, byte formatting, `vXXXXXM`/`vXXXXXmYYY` version naming |
| `src/query_engine.rs` | DuckDB wrapper, EXPLAIN-based streamability analysis + cache |
| `src/iceberg_client.rs` | Iceberg REST catalog client (OAuth, load/commit) |
| `src/partition.rs` | Shared version-directory + Iceberg-sync logic used by both strategies |
| `src/compactor_v3_2.rs` | V3.2 strategy: query-time rewrite over versioned parquet |
| `src/compactor_v4.rs` | V4 strategy: DuckDB tables as the query surface |
| `src/api_server.rs` | HTTP API (axum) |
| `src/flight_server.rs` | Arrow Flight server (tonic) |

## Notes on fidelity to the C++ version

- `IcebergClient`'s curl-based `download_s3_file` was dead code in the
  original (both strategies actually download via DuckDB's `httpfs`
  extension) and was not ported; see `partition::download_file` instead.
- The DuckDB connection is protected by a real `Mutex`, not the C++
  version's `shared_mutex` that was declared but never actually used to
  guard access.
- Version naming and byte formatting (`format_bytes`, 2 decimal places)
  are consolidated in `util.rs` instead of being duplicated three times
  across `compactor_base`, `compactor_v3.cpp`, and `api_server.cpp`.
