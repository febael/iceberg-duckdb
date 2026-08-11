//! HTTP API server: health check, cache stats, query analysis, and the
//! main `/query` endpoint that streams results as NDJSON or Arrow IPC.
//!
//! Replaces `api_server.hpp/cpp`. Built on `axum` instead of `httplib`;
//! streaming is native via `axum::body::Body::from_stream` instead of the
//! chunked-content-provider callback style the C++ version used.

use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures::stream;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Instant;

use crate::query_engine::{warnings_to_json, QueryEngine};

/// Rewrites `sql` per the requested freshness level ("low"/"normal"/"high").
/// Only V3.2 has a meaningful implementation (query-time base/delta/incoming
/// selection); V4 has no such hook since freshness is fixed by which DuckDB
/// table generation queries land on, so `main.rs` leaves this `None` there.
pub type FreshnessRewriter = Arc<dyn Fn(&str, &str) -> String + Send + Sync>;

#[derive(Clone)]
pub struct ApiServerState {
    pub engine: Arc<QueryEngine>,
    pub ndjson_batch_size: usize,
    pub freshness_rewriter: Option<FreshnessRewriter>,
}

pub fn router(state: ApiServerState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/cache/stats", get(cache_stats))
        .route("/query/analyze", post(query_analyze))
        .route("/query", post(query))
        .with_state(state)
}

async fn health() -> &'static str {
    "ok"
}

async fn cache_stats(State(state): State<ApiServerState>) -> Json<Value> {
    let cache = state.engine.cache();
    let hits = cache.hits();
    let misses = cache.misses();
    let hit_rate = if hits + misses > 0 {
        100.0 * hits as f64 / (hits + misses) as f64
    } else {
        0.0
    };
    Json(json!({
        "size": cache.size(),
        "hits": hits,
        "misses": misses,
        "hit_rate_percent": hit_rate
    }))
}

#[derive(Deserialize)]
struct AnalyzeRequest {
    sql: String,
}

async fn query_analyze(
    State(state): State<ApiServerState>,
    Json(body): Json<AnalyzeRequest>,
) -> Response {
    let analysis = state.engine.analyze_streamability(&body.sql);
    Json(json!({
        "sql": analysis.sql,
        "is_streamable": analysis.is_streamable,
        "warnings": warnings_to_json(&analysis.warnings)
    }))
    .into_response()
}

#[derive(Deserialize)]
struct QueryRequest {
    sql: String,
    #[serde(default = "default_format")]
    format: String,
    #[serde(default = "default_freshness")]
    freshness: String,
}

fn default_format() -> String {
    "ndjson".to_string()
}
fn default_freshness() -> String {
    "normal".to_string()
}

/// Applies the V3.2 freshness rewrite (base/delta/incoming file selection)
/// when the active strategy is V3.2; a no-op pass-through for V4, where
/// `state.freshness_rewriter` is `None`.
async fn query(State(state): State<ApiServerState>, headers: HeaderMap, Json(body): Json<QueryRequest>) -> Response {
    let query_start = Instant::now();
    let mut sql = body.sql;
    let mut format = body.format;

    if let Some(rewriter) = &state.freshness_rewriter {
        let rewrite_start = Instant::now();
        sql = rewriter(&sql, &body.freshness);
        crate::log!(
            "[QUERY]   Rewrite: {}ms, freshness={}",
            rewrite_start.elapsed().as_millis(),
            body.freshness
        );
    }

    crate::log!("[QUERY] {sql}");

    if let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) {
        if accept.contains("application/vnd.apache.arrow.stream") || accept.contains("application/x-arrow") {
            format = "arrow".to_string();
        }
    }

    if format == "arrow" {
        return arrow_response(&state, &sql).await;
    }

    ndjson_response(&state, &sql, query_start).await
}

async fn arrow_response(state: &ApiServerState, sql: &str) -> Response {
    use arrow::ipc::writer::StreamWriter;

    let batches = match state.engine.execute_arrow(sql) {
        Ok(b) => b,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response();
        }
    };

    let mut buf = Vec::new();
    {
        let schema = if let Some(first) = batches.first() {
            first.schema()
        } else {
            return (StatusCode::OK, Json(json!({"_meta": {"columns": []}}))).into_response();
        };
        let mut writer = match StreamWriter::try_new(&mut buf, &schema) {
            Ok(w) => w,
            Err(e) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response();
            }
        };
        for batch in &batches {
            if let Err(e) = writer.write(batch) {
                return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response();
            }
        }
        if let Err(e) = writer.finish() {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response();
        }
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
        .body(Body::from(buf))
        .unwrap()
}

async fn ndjson_response(state: &ApiServerState, sql: &str, query_start: Instant) -> Response {
    let exec_start = Instant::now();
    let analysis = state.engine.analyze_streamability(sql);
    let result = match state.engine.execute(sql) {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response();
        }
    };
    crate::log!("[QUERY]   Execute: {}ms", exec_start.elapsed().as_millis());

    let meta = json!({
        "_meta": {
            "streamable": analysis.is_streamable,
            "warnings": warnings_to_json(&analysis.warnings),
            "columns": result.column_names
        }
    });
    let mut lines = vec![meta.to_string()];
    for row in &result.rows {
        let mut obj = serde_json::Map::new();
        for (i, col) in result.column_names.iter().enumerate() {
            obj.insert(col.clone(), row.get(i).cloned().unwrap_or(Value::Null));
        }
        lines.push(Value::Object(obj).to_string());
    }

    let batch_size = state.ndjson_batch_size.max(1);
    let batches: Vec<String> = lines
        .chunks(batch_size)
        .map(|chunk| chunk.iter().map(|l| format!("{l}\n")).collect::<String>())
        .collect();

    let total_ms = query_start.elapsed().as_millis();
    crate::log!("[QUERY]   Streaming response ready: {total_ms}ms total");

    let body_stream = stream::iter(batches.into_iter().map(|s| Ok::<_, std::io::Error>(s.into_bytes())));

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header("X-Streamable", analysis.is_streamable.to_string())
        .body(Body::from_stream(body_stream))
        .unwrap()
}
