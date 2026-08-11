//! DuckDB query engine wrapper: connection setup, S3 config, streamability
//! analysis via EXPLAIN (with a persistent cache), and NDJSON / Arrow
//! result access.
//!
//! This replaces `query_engine.hpp/cpp`. The biggest simplification versus
//! the C++ version is that `duckdb-rs` already gives us `Statement::query_arrow`,
//! so there's no need to hand-roll the Arrow C-data-interface bridging that
//! `execute_arrow()` and the Flight/API servers did in C++.

use anyhow::{anyhow, Result};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::{Connection, ToSql};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamWarning {
    OrderByRequiresMaterialization,
    AggregationRequiresMaterialization,
    JoinMayRequireMaterialization,
    DistinctRequiresMaterialization,
    OffsetRequiresMaterialization,
    WindowFunctionRequiresMaterialization,
}

impl StreamWarning {
    pub fn as_str(&self) -> &'static str {
        match self {
            StreamWarning::OrderByRequiresMaterialization => "OrderByRequiresMaterialization",
            StreamWarning::AggregationRequiresMaterialization => {
                "AggregationRequiresMaterialization"
            }
            StreamWarning::JoinMayRequireMaterialization => "JoinMayRequireMaterialization",
            StreamWarning::DistinctRequiresMaterialization => "DistinctRequiresMaterialization",
            StreamWarning::OffsetRequiresMaterialization => "OffsetRequiresMaterialization",
            StreamWarning::WindowFunctionRequiresMaterialization => {
                "WindowFunctionRequiresMaterialization"
            }
        }
    }
}

pub fn warnings_to_json(warnings: &[StreamWarning]) -> Value {
    Value::Array(
        warnings
            .iter()
            .map(|w| Value::String(w.as_str().to_string()))
            .collect(),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamabilityAnalysis {
    pub sql: String,
    pub is_streamable: bool,
    pub warnings: Vec<StreamWarning>,
}

pub struct S3Config {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
}

/// EXPLAIN-result cache, persisted to disk as JSON so repeated queries
/// across restarts don't pay the EXPLAIN cost again.
pub struct ExplainCache {
    cache_path: String,
    entries: Mutex<HashMap<String, StreamabilityAnalysis>>,
    hits: Mutex<u64>,
    misses: Mutex<u64>,
}

#[derive(Serialize, Deserialize)]
struct CacheFile {
    version: u32,
    entries: Vec<CacheEntry>,
}

#[derive(Serialize, Deserialize)]
struct CacheEntry {
    key: String,
    sql: String,
    is_streamable: bool,
    warnings: Vec<StreamWarning>,
}

impl ExplainCache {
    pub fn new(cache_path: &str) -> Self {
        let cache = Self {
            cache_path: cache_path.to_string(),
            entries: Mutex::new(HashMap::new()),
            hits: Mutex::new(0),
            misses: Mutex::new(0),
        };
        if !cache_path.is_empty() {
            cache.load();
        }
        cache
    }

    fn hash_sql(sql: &str) -> String {
        // Normalize whitespace + uppercase, then hash. Matches the C++
        // behavior closely enough (exact hash values don't need to match
        // since the cache is self-contained per implementation).
        let mut normalized = String::with_capacity(sql.len());
        let mut in_space = false;
        for c in sql.chars() {
            if c.is_whitespace() {
                if !in_space {
                    normalized.push(' ');
                    in_space = true;
                }
            } else {
                normalized.extend(c.to_uppercase());
                in_space = false;
            }
        }
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut hasher = DefaultHasher::new();
        normalized.hash(&mut hasher);
        hasher.finish().to_string()
    }

    pub fn get(&self, sql: &str) -> Option<StreamabilityAnalysis> {
        let key = Self::hash_sql(sql);
        let entries = self.entries.lock().unwrap();
        if let Some(a) = entries.get(&key) {
            *self.hits.lock().unwrap() += 1;
            return Some(a.clone());
        }
        *self.misses.lock().unwrap() += 1;
        None
    }

    pub fn put(&self, sql: &str, analysis: &StreamabilityAnalysis) {
        let key = Self::hash_sql(sql);
        self.entries.lock().unwrap().insert(key, analysis.clone());
    }

    pub fn save(&self) {
        if self.cache_path.is_empty() {
            return;
        }
        let entries = self.entries.lock().unwrap();
        let file = CacheFile {
            version: 1,
            entries: entries
                .iter()
                .map(|(key, a)| CacheEntry {
                    key: key.clone(),
                    sql: a.sql.clone(),
                    is_streamable: a.is_streamable,
                    warnings: a.warnings.clone(),
                })
                .collect(),
        };
        if let Ok(json) = serde_json::to_string_pretty(&file) {
            let _ = std::fs::write(&self.cache_path, json);
            crate::log!("Saved EXPLAIN cache: {} entries", entries.len());
        }
    }

    fn load(&self) {
        let Ok(text) = std::fs::read_to_string(&self.cache_path) else {
            return;
        };
        let Ok(file) = serde_json::from_str::<CacheFile>(&text) else {
            crate::log!("Failed to parse EXPLAIN cache, ignoring");
            return;
        };
        if file.version != 1 {
            crate::log!("EXPLAIN cache version mismatch, ignoring");
            return;
        }
        let mut entries = self.entries.lock().unwrap();
        for e in file.entries {
            entries.insert(
                e.key,
                StreamabilityAnalysis {
                    sql: e.sql,
                    is_streamable: e.is_streamable,
                    warnings: e.warnings,
                },
            );
        }
        crate::log!("Loaded EXPLAIN cache: {} entries", entries.len());
    }

    pub fn size(&self) -> usize {
        self.entries.lock().unwrap().len()
    }
    pub fn hits(&self) -> u64 {
        *self.hits.lock().unwrap()
    }
    pub fn misses(&self) -> u64 {
        *self.misses.lock().unwrap()
    }
}

impl Drop for ExplainCache {
    fn drop(&mut self) {
        self.save();
    }
}

/// A fully materialized query result (used by the compactor's internal
/// bookkeeping queries, e.g. reading manifest files).
pub struct QueryResult {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub warnings: Vec<StreamWarning>,
    pub is_streamable: bool,
}

/// Thread-safe DuckDB engine. `duckdb::Connection` is `Send` but not `Sync`
/// on its own use path here, so we guard it with a `Mutex` and share via
/// `Arc` between the API server, Flight server, and compactor background
/// threads (mirrors the C++ single-connection design, which relied on an
/// unused `shared_mutex` that never actually protected concurrent access -
/// here it's real).
pub struct QueryEngine {
    conn: Mutex<Connection>,
    cache: ExplainCache,
}

impl QueryEngine {
    pub fn new(memory_limit: &str, cache_path: &str) -> Result<Arc<Self>> {
        let conn = Connection::open_in_memory()?;

        conn.execute_batch("SET enable_progress_bar = false;")?;
        conn.execute_batch("SET threads = 4;")?;
        conn.execute_batch(&format!("SET memory_limit = '{memory_limit}';"))?;
        conn.execute_batch("SET temp_directory = './tmp';")?;
        conn.execute_batch("SET preserve_insertion_order = false;")?;

        conn.execute_batch("INSTALL httpfs; LOAD httpfs;")?;
        conn.execute_batch("INSTALL json; LOAD json;")?;

        match conn.execute_batch("INSTALL avro;") {
            Ok(_) => {
                conn.execute_batch("LOAD avro;")?;
                crate::log!("Avro extension loaded");
            }
            Err(e) => {
                crate::log!("Warning: Could not install avro extension: {e}");
            }
        }

        Ok(Arc::new(Self {
            conn: Mutex::new(conn),
            cache: ExplainCache::new(cache_path),
        }))
    }

    pub fn configure_s3(&self, config: &S3Config) -> Result<()> {
        let endpoint = config
            .endpoint
            .strip_prefix("http://")
            .or_else(|| config.endpoint.strip_prefix("https://"))
            .unwrap_or(&config.endpoint);

        let conn = self.conn.lock().unwrap();
        conn.execute_batch(&format!("SET s3_endpoint = '{endpoint}';"))?;
        conn.execute_batch(&format!("SET s3_access_key_id = '{}';", config.access_key))?;
        conn.execute_batch(&format!(
            "SET s3_secret_access_key = '{}';",
            config.secret_key
        ))?;
        conn.execute_batch(&format!("SET s3_region = '{}';", config.region))?;
        conn.execute_batch("SET s3_use_ssl = false;")?;
        conn.execute_batch("SET s3_url_style = 'path';")?;

        crate::log!("S3 configured: endpoint={endpoint}");
        Ok(())
    }

    /// Run `EXPLAIN <sql>` and inspect the plan text for operators that
    /// force full materialization, matching the heuristic used by the
    /// C++ implementation. Cached by normalized SQL text.
    pub fn analyze_streamability(&self, sql: &str) -> StreamabilityAnalysis {
        if let Some(cached) = self.cache.get(sql) {
            return cached;
        }

        let mut result = StreamabilityAnalysis {
            sql: sql.to_string(),
            is_streamable: true,
            warnings: Vec::new(),
        };

        let upper_sql = sql.to_uppercase();
        let plan_text = {
            let conn = self.conn.lock().unwrap();
            conn.prepare(&format!("EXPLAIN {sql}"))
                .and_then(|mut stmt| {
                    let mut rows = stmt.query([])?;
                    let mut plan = String::new();
                    while let Some(row) = rows.next()? {
                        // EXPLAIN returns (name, plan) columns; plan text is column 1.
                        if let Ok(text) = row.get::<usize, String>(1) {
                            plan.push_str(&text);
                        }
                    }
                    Ok(plan)
                })
                .ok()
        };

        match plan_text {
            Some(plan) => {
                let upper_plan = plan.to_uppercase();
                apply_plan_heuristics(&upper_plan, &mut result);
            }
            None => {
                // EXPLAIN failed to prepare - fall back to naive text scan.
                if upper_sql.contains("ORDER BY") {
                    result.warnings.push(StreamWarning::OrderByRequiresMaterialization);
                    result.is_streamable = false;
                }
                if upper_sql.contains("GROUP BY") {
                    result
                        .warnings
                        .push(StreamWarning::AggregationRequiresMaterialization);
                    result.is_streamable = false;
                }
            }
        }

        self.cache.put(sql, &result);
        result
    }

    /// Execute a statement, discarding any result rows (DDL/DML/COPY).
    pub fn execute_statement(&self, sql: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(sql)
            .map_err(|e| anyhow!("query failed: {e}\nSQL: {sql}"))?;
        Ok(())
    }

    /// Execute a scalar-ish helper query and return a single i64 (e.g.
    /// `SELECT count(*) FROM ...`). Returns 0 if no rows.
    pub fn execute_scalar_i64(&self, sql: &str) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let val: i64 = conn.query_row(sql, [], |row| row.get(0)).unwrap_or(0);
        Ok(val)
    }

    /// Execute a query and materialize all rows as JSON, for internal
    /// bookkeeping use (manifest reads, row counts, etc).
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        let analysis = self.analyze_streamability(sql);
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| anyhow!("prepare failed: {e}\nSQL: {sql}"))?;

        let mut rows_out = Vec::new();
        let mut rows = stmt
            .query([])
            .map_err(|e| anyhow!("query failed: {e}\nSQL: {sql}"))?;

        // `column_names()` panics unless the statement has been stepped at
        // least once, so it must be read after `query()` (and after the
        // first `rows.next()`, in case DuckDB doesn't know the schema
        // until it actually runs). See duckdb-rs `Statement::column_names`.
        let column_names: Vec<String> = rows
            .as_ref()
            .map(|s| s.column_names().into_iter().map(|s| s.to_string()).collect())
            .unwrap_or_default();

        while let Some(row) = rows.next()? {
            let mut row_out = Vec::with_capacity(column_names.len());
            for i in 0..column_names.len() {
                row_out.push(duckdb_value_to_json(row, i));
            }
            rows_out.push(row_out);
        }

        Ok(QueryResult {
            column_names,
            rows: rows_out,
            warnings: analysis.warnings,
            is_streamable: analysis.is_streamable,
        })
    }

    /// Execute a query and return Arrow `RecordBatch`es directly, for the
    /// HTTP/Flight streaming paths. `duckdb-rs`'s `query_arrow` already
    /// streams batch-by-batch under the hood.
    pub fn execute_arrow(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| anyhow!("prepare failed: {e}\nSQL: {sql}"))?;
        let arrow_iter = stmt
            .query_arrow([])
            .map_err(|e| anyhow!("arrow query failed: {e}\nSQL: {sql}"))?;
        Ok(arrow_iter.collect())
    }

    pub fn register_parquet(&self, view_name: &str, path: &str) -> Result<()> {
        let sql =
            format!("CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_parquet('{path}')");
        self.execute_statement(&sql)
    }

    pub fn cache(&self) -> &ExplainCache {
        &self.cache
    }

    /// Bind params, for the few call sites that want them instead of
    /// string interpolation (kept minimal; the compactor's own SQL
    /// generation still builds strings, matching upstream's file-path
    /// interpolation style, since these are internal paths, not
    /// user-controlled input).
    pub fn execute_with_params(&self, sql: &str, params: &[&dyn ToSql]) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(sql, params)?;
        Ok(())
    }
}

fn apply_plan_heuristics(upper_plan: &str, result: &mut StreamabilityAnalysis) {
    if upper_plan.contains("ORDER_BY") {
        result
            .warnings
            .push(StreamWarning::OrderByRequiresMaterialization);
        result.is_streamable = false;
    }
    if upper_plan.contains("HASH_GROUP_BY") || upper_plan.contains("PERFECT_HASH_GROUP_BY") {
        result
            .warnings
            .push(StreamWarning::AggregationRequiresMaterialization);
        result.is_streamable = false;
    }
    if upper_plan.contains("HASH_JOIN") {
        result.warnings.push(StreamWarning::JoinMayRequireMaterialization);
        // Still considered streamable, matching C++ behavior.
    }
    if upper_plan.contains("DISTINCT") {
        result
            .warnings
            .push(StreamWarning::DistinctRequiresMaterialization);
        result.is_streamable = false;
    }
    if upper_plan.contains("WINDOW") {
        result
            .warnings
            .push(StreamWarning::WindowFunctionRequiresMaterialization);
        result.is_streamable = false;
    }
}

fn duckdb_value_to_json(row: &duckdb::Row, idx: usize) -> Value {
    use duckdb::types::ValueRef;
    match row.get_ref_unwrap(idx) {
        ValueRef::Null => Value::Null,
        ValueRef::Boolean(b) => Value::Bool(b),
        ValueRef::TinyInt(v) => Value::from(v),
        ValueRef::SmallInt(v) => Value::from(v),
        ValueRef::Int(v) => Value::from(v),
        ValueRef::BigInt(v) => Value::from(v),
        ValueRef::HugeInt(v) => Value::String(v.to_string()),
        ValueRef::UTinyInt(v) => Value::from(v),
        ValueRef::USmallInt(v) => Value::from(v),
        ValueRef::UInt(v) => Value::from(v),
        ValueRef::UBigInt(v) => Value::from(v),
        ValueRef::Float(v) => serde_json::Number::from_f64(v as f64)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Double(v) => serde_json::Number::from_f64(v)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).to_string()),
        other => Value::String(format!("{other:?}")),
    }
}
