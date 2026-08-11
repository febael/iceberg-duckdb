# CompactorV2 Architecture Specification

## Overview

Split the monolithic compactor into two separate applications with distinct responsibilities:

1. **Compactor** - Global service managing all clients, syncs from Iceberg, organizes parquet files
2. **Query Server** - Ephemeral, per-client service that serves queries over pre-organized parquet files

## Design Principles

- Separation of concerns: sync/organize vs query serving
- Multi-tenant: 100s of clients, ranging from tiny to large (hesabimstb-scale)
- QoS-driven: freshness, scheduling, and optimization configured per client
- Cost-efficient: ephemeral query servers, pay only when querying
- Acceptable latency: 5-10 seconds per query is OK

---

## 1. Compactor Service

### Responsibilities

- Continuously sync data from Iceberg/Polaris for all clients
- Download parquet files from S3 to local storage
- Organize files into versioned directory structure (`base.parquet`, `delta.parquet`)
- Run MAJOR compactions (merge incoming → base) according to QoS schedule
- Run MINOR compactions (incoming → delta) for fresher data
- Maintain per-client state and metadata

### Directory Structure

```
/data/
  {client_name}/
    .compactor_state.json      # Sync state, last snapshot, etc.
    .qos_config.json           # QoS settings for this client
    users/
      {partition}/
        current -> v00001M     # Symlink to current version
        v00001M/
          base.parquet         # Compacted base data
          delta.parquet        # Recent changes (optional)
        incoming/              # Freshly synced, not yet compacted
        archived/              # Old files after compaction
    installations/
      ...
```

### QoS Configuration (per client)

```yaml
client: hesabimstb
qos:
  freshness: normal           # low, normal, high
  major_compaction_interval: 1h
  minor_compaction_interval: 5m
  max_incoming_files: 100     # Trigger MAJOR if exceeded
  priority: high              # Compaction priority vs other clients
  
  # Query patterns (for optimization)
  query_schedule: burst       # burst, periodic, continuous
  peak_hours: [9, 17]         # When to pre-warm
  common_filters:             # Columns frequently filtered on
    - user_id
    - plt
    - mnf
```

### API

- `POST /sync/{client}` - Trigger immediate sync
- `POST /compact/{client}` - Trigger MAJOR compaction
- `GET /status/{client}` - Get sync/compaction status
- `GET /clients` - List all clients and their states

---

## 2. Query Server

### Responsibilities

- Serve SQL queries over pre-organized parquet files
- Start fast (<300ms) by registering views, not loading tables
- Support freshness levels via view composition
- Ephemeral lifecycle: spin up → serve queries → terminate

### Startup Sequence

1. Receive client name as parameter
2. Read directory structure at `/data/{client}/`
3. Register DuckDB views over parquet files (~100-300ms)
4. Listen for queries (HTTP + Flight)
5. Serve until idle timeout or explicit shutdown

### View Registration (V3.2 approach)

```sql
-- Normal freshness: base + delta
CREATE VIEW users AS 
  SELECT * FROM read_parquet(
    ['/data/hesabimstb/users/*/current/base.parquet',
     '/data/hesabimstb/users/*/current/delta.parquet'],
    hive_partitioning=true, union_by_name=true
  );

-- High freshness: base + delta + incoming
CREATE VIEW users_high AS 
  SELECT * FROM read_parquet(
    ['/data/hesabimstb/users/*/current/base.parquet',
     '/data/hesabimstb/users/*/current/delta.parquet',
     '/data/hesabimstb/users/*/incoming/*.parquet'],
    hive_partitioning=true, union_by_name=true
  );
```

### Ephemeral Lifecycle Models

**Model A: Per-burst (recommended for most clients)**
- Spin up on first request
- Keep warm for N minutes (e.g., 10 min)
- Terminate after idle timeout
- Good for: clients with unpredictable query patterns

**Model B: Pre-warmed scheduled**
- Compactor signals expected query time (from QoS config)
- Query server pre-warms before scheduled time
- Terminate after scheduled window
- Good for: clients with predictable batch jobs

**Model C: Always-on (for heavy clients)**
- Persistent process, never terminates
- Compactor notifies of new data via reload trigger
- Good for: hesabimstb-scale clients with continuous queries

### Query Latency Budget (5-10s acceptable)

| Phase | Cold | Warm |
|-------|------|------|
| Container start (K8s) | 2-3s | 0 |
| DuckDB init + views | 0.3s | 0 |
| Parquet read + cache | 3-5s | 0 |
| Query execution | 1-4s | 1-4s |
| **Total** | **6-12s** | **1-4s** |

First query is cold (6-12s), subsequent queries are warm (1-4s).

---

## 3. Communication Between Services

### Compactor → Query Server

- **Filesystem**: Query Server reads parquet files written by Compactor
- **Trigger**: Compactor can send HTTP signal to reload views after compaction
- **No tight coupling**: Query Server can run independently if files exist

### Orchestration Options

**Option A: Kubernetes**
```
Compactor: Deployment (always running, 1 replica)
Query Server: Knative/KEDA scaled-to-zero, triggered by HTTP
```

**Option B: Bare metal / systemd**
```
Compactor: systemd service (always running)
Query Server: socket-activated or on-demand via supervisor
```

**Option C: Lambda-style (e.g., AWS Lambda, Cloud Run)**
```
Compactor: ECS task or EC2 instance
Query Server: Lambda/Cloud Run with container image
```

---

## 4. Multi-Tenant Routing

### Directory Isolation

Each client has isolated directory:
```
/data/client_a/
/data/client_b/
/data/client_c/
```

### Query Routing

Option A: **Client-specific endpoints**
```
https://query-{client}.example.com/query
```

Option B: **Shared gateway with routing**
```
POST https://query.example.com/query
Header: X-Client: hesabimstb
```

Gateway spawns or routes to client-specific Query Server.

---

## 5. QoS: Freshness Levels

| Level | Data Included | Latency | Use Case |
|-------|---------------|---------|----------|
| low | base only | Fastest | Historical reports |
| normal | base + delta | Balanced | Default |
| high | base + delta + incoming | Freshest | Real-time dashboards |

Client specifies freshness in QoS config (default) or per-request override.

---

## 6. QoS: Performance Tiers

### Benchmark Results (hesabimstb: 76M users, 100M+ installations)

| Approach | Memory Limit | First Query | Warm Query | Memory Used |
|----------|-------------|-------------|------------|-------------|
| V4 tables | 20GB | 2500ms | 2500ms | 8.5GB |
| V4 tables | 12GB | 4700ms | 4700ms | spilling |
| V3.2 views | 20GB | 4480ms | 3863ms | ~5GB |
| V3.2 views | 12GB | 4100ms | 3800ms | ~5GB |

### Key Findings

- **V4 (DuckDB tables)**: 35-50% faster when memory is sufficient, but requires ~8-10GB for tables + query execution
- **V3.2 (views over parquet)**: Slower but lighter memory footprint, lazy parquet read
- **Memory pressure**: V4 with insufficient memory spills to disk, becoming slower than V3.2

### Performance Tiers

| Tier | Approach | Memory | Query Latency | Use Case |
|------|----------|--------|---------------|----------|
| **Premium** | V4 tables | 20GB+ | 2-3s | High-value clients, real-time dashboards |
| **Standard** | V3.2 views | 8-12GB | 4-5s | Default tier, balanced cost/performance |
| **Economy** | V3.2 views | 4GB | 8-10s | Low-volume clients, batch reports |

### Tier Selection Criteria

```yaml
# Example QoS config with performance tier
client: hesabimstb
qos:
  performance_tier: premium    # premium, standard, economy
  freshness: normal
  
  # Tier determines:
  # - Query server memory allocation
  # - V4 tables vs V3.2 views
  # - Startup time vs query latency tradeoff
```

### Implementation Notes

- **Premium tier**: Query server loads data into DuckDB tables at startup (slower startup, faster queries)
- **Standard/Economy tier**: Query server uses views over parquet (fast startup, queries read parquet on demand)
- **Tier can be upgraded/downgraded** based on client usage patterns and SLA requirements

---

## 7. Future Optimizations

### Query Pattern Profiling

- Log queries per client
- Identify common filter columns
- Pre-sort or pre-index parquet files for those columns
- Create materialized views for frequent aggregations

### Predictive Pre-warming

- Analyze query_schedule patterns
- Pre-spawn Query Server before expected burst
- Keep warm during peak_hours

### Tiered Storage

- Hot: SSD-backed for active clients
- Cold: S3/object storage for rarely-queried clients
- Compactor moves data between tiers based on access patterns

---

## 8. Implementation Phases

### Phase 1: Split the Monolith
- Extract Compactor as standalone service
- Extract Query Server as standalone service
- Manual client management

### Phase 2: Multi-Tenant
- QoS configuration per client
- Directory structure management
- Client registration API

### Phase 3: Ephemeral Query Servers
- Kubernetes/Knative integration
- Idle timeout and scale-to-zero
- Pre-warming for scheduled clients

### Phase 4: Optimization
- Query profiling
- Predictive pre-warming
- Tiered storage

---

## 9. Open Questions

1. **State persistence**: Where does Compactor store client state? Local disk, etcd, postgres?
2. **Authentication**: How are clients authenticated? API keys, mTLS, cloud IAM?
3. **Monitoring**: What metrics/alerts for QoS SLA compliance?
4. **Failure handling**: What if Compactor is down? Query Server uses stale data?
5. **Cost model**: How to charge clients based on QoS tier and usage?
