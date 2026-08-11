# Nova Targeting Benchmark & Simulation Specification

## 1. Overview

This project benchmarks nova's targeting pipeline across multiple data storage and query strategies, comparing them against the current MongoDB-based baseline. It also simulates a real production environment using a captured change stream to measure correctness and performance under live update conditions.

The end goal is to answer: **which data layout and query engine gives correct results fastest at production scale?**

---

## 2. Glossary

| Term | Meaning |
|---|---|
| **Targeting** | The nova operation that selects device installations matching a given audience criteria |
| **B0** | Baseline: current production targeting against live MongoDB |
| **B1–B6** | Local DuckDB targeting over 1 / 5 / 10 / 20 / 50 / 100 parquet files |
| **B7–B12** | Same as B1–B6 but reading parquet from S3 (via MinIO in local infra) |
| **Change stream** | 2h 15m of captured `user` + `installation` mutation events from production |
| **Simulation** | Replaying the change stream against local data to create a moving, realistic dataset |

---

## 3. High-Level Architecture

```
                         ┌─────────────────────────────────────┐
                         │           Source Data               │
                         │  MongoDB hesabimstb (prod dump)     │
                         │  user (~76M)  installation (~77M)   │
                         └──────────────┬──────────────────────┘
                                        │
                              [ Data Cleaning ]
                                        │
                         ┌──────────────▼──────────────────────┐
                         │         Clean Dataset               │
                         │   matched user + installation rows  │
                         └──────────────┬──────────────────────┘
                                        │
                    ┌───────────────────▼──────────────────────┐
                    │           Parquet Generation             │
                    │  1 / 5 / 10 / 20 / 50 / 100 file splits │
                    └───────┬───────────────────┬─────────────┘
                            │                   │
                   ┌────────▼──────┐   ┌────────▼──────────┐
                   │  Local DuckDB │   │  MinIO (S3)       │
                   │  B1 – B6      │   │  B7 – B12         │
                   └────────┬──────┘   └────────┬──────────┘
                            │                   │
                   ┌────────▼───────────────────▼──────────┐
                   │         Nova Targeting Modules        │
                   └────────────────────┬──────────────────┘
                                        │
                         ┌──────────────▼──────────────────────┐
                         │         Results & Reports           │
                         │  correctness · duration · throughput│
                         └─────────────────────────────────────┘

                   ┌──────────────────────────────────────────┐
                   │      Change Stream Simulation            │
                   │  2h15m captured events → replay →        │
                   │  local MongoDB + parquet update events   │
                   └──────────────────────────────────────────┘
```

---

## 4. Data Pipeline

### 4.1 Source Data

| Collection | Documents | Raw size | Dump date |
|---|---|---|---|
| `hesabimstb.user` | ~76.2M | ~11.2 GB | D |
| `hesabimstb.installation` | ~77.2M | ~24.8 GB | D+1 |

The two collections were dumped 1 day apart, meaning installation records may reference users that did not yet exist (or vice versa) at the time of the other dump.

### 4.2 Data Cleaning

The cleaning step must produce a fully consistent joined dataset. The following checks must be applied:

**Referential integrity**
- Remove installations with no matching `userId` in the user collection
- Remove users that have zero installations after the above step

**Data quality**
- Remove documents with null/missing required fields (to be enumerated per schema)
- Remove duplicate `_id` entries within each collection
- Flag and quarantine (do not delete) documents with unexpected field types for review

**Output**
- `data/users_clean.parquet` — cleaned user records
- `data/installations_clean.parquet` — cleaned installation records, joined with user metadata needed for targeting
- `data/cleaning_report.json` — counts: input, removed (by reason), output

### 4.3 Parquet Generation

From the clean dataset, generate the following parquet splits. Each split set must cover the complete dataset — it is a horizontal partition, not a sample.

| Benchmark | Files | Label | Partition strategy |
|---|---|---|---|
| B1 / B7 | 1 | single | Full dataset in one file |
| B2 / B8 | 5 | split-5 | Round-robin or hash on `userId` |
| B3 / B9 | 10 | split-10 | — |
| B4 / B10 | 20 | split-20 | — |
| B5 / B11 | 50 | split-50 | — |
| B6 / B12 | 100 | split-100 | — |

All parquet files use **snappy compression** and **row-group size 128 MB**.

Generated files live under `parquet/<label>/part-*.parquet`.  
S3 (MinIO) mirror lives under bucket `nova-benchmark/<label>/part-*.parquet`.

---

## 5. Benchmark Definitions

### B0 — Baseline (current production)

- **Engine**: MongoDB Atlas / replica set
- **Data**: Live `hesabimstb` collections
- **Query path**: Existing nova targeting module, unmodified
- **Purpose**: Ground truth for correctness and current performance ceiling

### B1–B6 — Local DuckDB

- **Engine**: DuckDB (in-process)
- **Data source**: Local parquet files under `parquet/<label>/`
- **Query path**: Nova targeting module adapted for DuckDB / parquet
- **Variable**: Number of parquet files (1 / 5 / 10 / 20 / 50 / 100)

### B7–B12 — S3 DuckDB

- **Engine**: DuckDB with S3 reader (httpfs extension)
- **Data source**: MinIO bucket `nova-benchmark/<label>/`
- **Query path**: Same as B1–B6 but reads are over HTTP from MinIO
- **Variable**: Number of parquet files (1 / 5 / 10 / 20 / 50 / 100)

### Benchmark Execution

Each benchmark (B0–B12) must run:
1. The same set of representative targeting queries (defined separately as `scripts/queries.json`)
2. 3 warm-up runs (discarded)
3. 5 measured runs — report min / max / mean / p95

---

## 6. Change Stream Simulation

### Source

A 2h 15m change stream captured from `hesabimstb.user` and `hesabimstb.installation` in production, stored as `simulation/stream.jsonl`. Each line is a JSON event with:

```json
{
  "capturedAt": "2026-07-20T...",
  "resumeToken": {...},
  "op": "update|insert|replace|delete",
  "coll": "user|installation",
  "id": {"$oid": "..."},
  "changes": {"updatedFields": {...}, "removedFields": [...]},
  "fullDocument": {...}
}
```

### Simulation Goals

The simulation creates a **live, moving dataset** that mirrors production:

1. Replay events against local MongoDB at configurable speed (1x, 5x, 10x)
2. On each update, propagate changes to the relevant parquet partition (incremental rewrite of affected row group, or full file for small splits)
3. Run targeting benchmarks **during** replay to measure performance under write pressure

### Simulation Outputs

- Event replay rate (events/sec)
- Parquet update latency per event
- Targeting query correctness delta vs B0 snapshot (any rows that differ)

---

## 7. Infrastructure

### Folder Structure

```
benchmark/
├── SPEC.md                        ← this file
├── docker/
│   └── docker-compose.yml         ← MongoDB + MinIO + nova services
├── data/
│   ├── users_clean.parquet
│   ├── installations_clean.parquet
│   └── cleaning_report.json
├── parquet/
│   ├── single/
│   ├── split-5/
│   ├── split-10/
│   ├── split-20/
│   ├── split-50/
│   └── split-100/
├── scripts/
│   ├── 01_clean.py                ← data cleaning
│   ├── 02_generate_parquet.py     ← parquet splits
│   ├── 03_upload_s3.py            ← MinIO upload
│   ├── 04_run_benchmarks.py       ← orchestrates B0–B12
│   ├── 05_simulate.py             ← change stream replay
│   └── queries.json               ← canonical targeting queries
├── simulation/
│   └── stream.jsonl               ← captured change stream (symlink or copy)
└── results/
    ├── cleaning_report.json
    ├── benchmark_results.json
    └── report.html                ← visual summary
```

### Docker Compose Services

| Service | Image | Purpose |
|---|---|---|
| `mongo` | `mongo:7` | Local MongoDB for simulation replay |
| `minio` | `minio/minio` | S3-compatible store for B7–B12 |
| `mc` | `minio/mc` | MinIO client for bucket setup |
| `nova` | (project image) | Nova targeting modules under test |

### Environment Variables

```env
MONGO_URI=mongodb://localhost:27017
MINIO_ENDPOINT=http://localhost:9000
MINIO_ACCESS_KEY=nova
MINIO_SECRET_KEY=nova-secret
MINIO_BUCKET=nova-benchmark
BENCHMARK_DB=hesabimstb
```

---

## 8. Reporting

Each benchmark run writes a result entry to `results/benchmark_results.json`:

```json
{
  "benchmark": "B3",
  "label": "split-10",
  "engine": "duckdb-local",
  "query_id": "q1",
  "runs": [1.23, 1.19, 1.25, 1.21, 1.22],
  "min_ms": 1190,
  "max_ms": 1250,
  "mean_ms": 1220,
  "p95_ms": 1248,
  "result_count": 48291,
  "correct": true,
  "correctness_delta": 0,
  "timestamp": "2026-07-20T..."
}
```

`correct` is true when `result_count` matches B0's result count for the same query within a configurable tolerance (default ±0).

`report.html` renders all results as:
- Bar chart: mean duration per benchmark per query
- Table: correctness matrix (all benchmarks × all queries)
- Timeline: simulation event rate + query latency overlay

---

## 9. Implementation Checklist

- [ ] `01_clean.py` — data cleaning and referential integrity
- [ ] `02_generate_parquet.py` — parquet splits (1/5/10/20/50/100)
- [ ] `03_upload_s3.py` — upload all splits to MinIO
- [ ] `04_run_benchmarks.py` — orchestrate B0–B12, write results JSON
- [ ] `05_simulate.py` — change stream replay with parquet propagation
- [ ] `docker/docker-compose.yml` — full local infra
- [ ] `scripts/queries.json` — canonical query set (to be defined with nova team)
- [ ] `results/report.html` — visual report generator
- [ ] Nova module adapters for DuckDB / parquet / S3 (separate from this repo)

---

## 10. Schema Optimizer

### 10.1 Purpose

The Schema Optimizer produces Parquet files whose physical layout — which columns exist, how they are typed, how files are partitioned, and how rows are sorted — is derived from actual targeting usage patterns rather than a fixed universal schema.

It has three responsibilities:

1. **Analyse** — sample the BSON dump and read the targeting analysis report to decide which profile (`prf`) sub-keys to promote to real columns, what to partition on, and what to sort by.
2. **Build (cold start)** — stream the raw BSON exports into versioned Parquet files using the decided schema.
3. **Check (ongoing)** — compare a fresh targeting analysis against the current schema spec and report whether a schema migration is warranted. Called periodically or on each targeting run / DuckDB query hit.

### 10.2 Commands

```
python3 schema_optimizer.py analyse \
  --dump-dir  mongo-dump/hesabimstb \
  --targeting targeting_analysis.json \
  --app-key   hesabimstb \
  --sample    50000 \
  --out       schema_spec.json

python3 schema_optimizer.py build \
  --dump-dir  mongo-dump/hesabimstb \
  --spec      schema_spec.json \
  --out-root  parquet/optimised \
  --app-key   hesabimstb \
  --batch     50000

python3 schema_optimizer.py check \
  --out-root  parquet/optimised \
  --app-key   hesabimstb \
  --targeting targeting_analysis.json
```

### 10.3 Versioned Folder Layout

```
parquet/optimised/
  <appKey>/
    users/
      current.json               ← {"version": "v1"}  (updated atomically on cutover)
      v1/
        manifest.json            ← machine-readable: schema, stats, provenance
        README.md                ← human-readable: generated from manifest
        data.parquet             ← all users, sorted by slot
    installations/
      current.json               ← {"version": "v1"}
      v1/
        manifest.json
        README.md
        platform=0/data.parquet  ← Android, sorted by user_id
        platform=1/data.parquet  ← iOS,     sorted by user_id
        platform=2/data.parquet  ← Web,     sorted by user_id
        platform=-1/data.parquet ← unknown platform
```

Version `v1` is special: its `manifest.json` describes every column from scratch.
Subsequent versions (`v2`, `v3`, …) describe only what changed relative to the previous version (`added_columns`, `removed_columns`, `partition_change`, `sort_change`).

`current.json` is written **last**, only after the new version directory is fully written and validated. The targeting engine reads `current.json` at startup and re-reads it on a configurable interval (default: every 5 minutes).

### 10.4 manifest.json Schema

```json
{
  "version":    "v1",
  "app_key":    "hesabimstb",
  "built_at":   "2026-07-24T10:00:00Z",
  "based_on":   null,
  "spec_file":  "schema_spec.json",

  "users": {
    "row_count":         76200000,
    "file":              "data.parquet",
    "sort_by":           "slot",
    "partition_by":      null,
    "promoted_prf_keys": ["rgn", "po", "pcj", "tr", "pe", "ph", "pcc"],
    "columns": [
      {"name": "slot",         "type": "int64",     "source": "slot"},
      {"name": "user_id",      "type": "string",    "source": "_id"},
      {"name": "email_active", "type": "bool",      "source": "ae"},
      {"name": "prf_rgn",      "type": "string",    "source": "prf.rgn"},
      {"name": "prf_extra",    "type": "string",    "source": "prf.*",  "note": "remaining prf keys as JSON"}
    ]
  },

  "installations": {
    "row_count":    77200000,
    "partition_by": "platform",
    "sort_by":      "user_id",
    "columns": [
      {"name": "iid",          "type": "string",    "source": "_id"},
      {"name": "user_id",      "type": "string",    "source": "uid"},
      {"name": "platform",     "type": "int8",      "source": "plt"},
      {"name": "is_installed", "type": "bool",      "source": "isi"}
    ]
  },

  "schema_decisions": {
    "prf_promotion_threshold": 0.10,
    "targeting_informed_promotions": ["rgn"],
    "notes": [
      "Promoted prf.rgn → prf_rgn (81.7% of users)",
      "Installations partitioned by platform — skips irrelevant platform files"
    ]
  },

  "prev_version": null,
  "changes_from_prev": null
}
```

### 10.5 Check Output

`check` exits 0 if no migration is needed, 1 if migration is recommended. Stdout is JSON:

```json
{
  "migration_needed": true,
  "current_version":  "v1",
  "reasons": [
    "New prf key 'city' now at 23.4% (above threshold 10%) — not currently promoted",
    "Targeting usage: 'prf.age' now used in 12 tag conditions — not currently promoted"
  ],
  "recommended_promotions": ["city", "age"],
  "recommended_demotion":   []
}
```

### 10.6 Known Limitations (v1)

- Parquet files are **snapshots**. New users/installations added after cold start are not reflected until the next `build` run.
- Incremental ingestion (append/upsert) is out of scope for this version — tracked as a future workstream.
- Field name mappings are fixed in `schema_optimizer.py`. App-specific profile key semantics (e.g. what `prf.pcj` means) require manual annotation in `manifest.json`.
- `la` (installation last-active timestamp) is stored as string pending type confirmation.

### 10.7 Implementation Checklist

- [ ] `scripts/schema_optimizer.py` — main script (analyse / build / check)
- [ ] `parquet/optimised/<appKey>/users/` — versioned user Parquet
- [ ] `parquet/optimised/<appKey>/installations/` — versioned installation Parquet (platform-partitioned)
- [ ] `current.json` pointer updated atomically after successful build
- [ ] `manifest.json` + `README.md` written per version
