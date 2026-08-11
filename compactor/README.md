# Iceberg Compactor (C++)

A C++ daemon for managing Apache Iceberg tables with DuckDB query pass-through.

## Features

- **Query Pass-through**: Execute SQL queries against Iceberg tables via DuckDB
- **Streaming Results**: NDJSON streaming responses with TTFB optimization
- **Streamability Warnings**: Detects queries requiring materialization
- **Compaction**: Background compaction of delete files
- **Single App Key**: One daemon per app key for isolation

## Dependencies

- CMake 3.16+
- C++17 compiler
- libcurl
- nlohmann_json (fetched automatically)
- DuckDB (fetched automatically)
- cpp-httplib (fetched automatically)

## Build

```bash
# Install dependencies (macOS)
brew install cmake curl nlohmann-json

# Install dependencies (Ubuntu)
sudo apt-get install cmake libcurl4-openssl-dev nlohmann-json3-dev

# Build
mkdir build && cd build
cmake ..
make -j$(nproc)
```

## Usage

```bash
./iceberg_compactor --app-key myapp --port 8080

# Test mode (skip Iceberg sync)
./iceberg_compactor --app-key myapp --port 8080 --skip-sync
```

## API

### Health Check
```bash
curl http://localhost:8080/health
```

### Execute Query
```bash
curl -X POST http://localhost:8080/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT 42 as answer"}'
```

### Analyze Query Streamability
```bash
curl -X POST http://localhost:8080/query/analyze \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM users ORDER BY id"}'
```

## Configuration

See `config.json`:

```json
{
    "iceberg": {
        "catalog_uri": "http://localhost:8181/api/catalog",
        "catalog_name": "poc_catalog",
        "namespace": "hesabimstb",
        "tables": ["events", "users", "installations"],
        "credentials": "root:changeme",
        "s3_endpoint": "http://localhost:9000"
    },
    "query": {
        "memory_limit": "4GB"
    }
}
```
