//! Query-server HTTP API.
//!
//! ```text
//! GET  /health          liveness + mode + idle countdown
//! GET  /stats           memory + concurrency + last-query profile
//! POST /query           NDJSON (or Arrow IPC via Accept) results
//! POST /query/analyze   EXPLAIN-based streamability check
//! POST /reload          re-register views / reload tables from disk
//! POST /shutdown        graceful exit (for an orchestrator draining a pod)
//! ```
//!
//! The always-up modes (2 and 3) serve this. One-shot modes do not start a
//! server at all -- they run the query on stdout and exit, which is what
//! makes them one-shot; serving a socket for a single query would just be an
//! always-up server with a short life.

use std::io::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;

use crate::core::config::Freshness;
use crate::core::layout::TenantLayout;
use crate::core::memory::{estimate_concurrency, read_rss};
use crate::core::util::log;

use super::exec::{self, QueryGate};
use super::modes::{local_data_changed_since, prepare, QuerySurface, RunMode};

pub struct ServerState {
    /// Swappable so `/reload` can replace the whole surface (new views, or
    /// freshly loaded tables) without restarting the process. An `RwLock`
    /// would allow concurrent reads, but every query already serializes on
    /// the engine's own mutex, so a plain `Mutex` here costs nothing and
    /// avoids a second lock discipline to reason about.
    pub surface: Mutex<Arc<QuerySurface>>,
    pub gate: QueryGate,
    pub layout: TenantLayout,
    pub started: Instant,
    /// Wall-clock time of the last successful prepare, compared against
    /// `current` symlink mtimes to detect that the compactor has published
    /// something newer.
    pub prepared_at: Mutex<SystemTime>,
    pub last_activity: Mutex<Instant>,
    pub queries: AtomicU64,
    pub rejected: AtomicU64,
    pub errors: AtomicU64,
    pub peak_spike: AtomicU64,
    pub idle_timeout: Option<Duration>,
    pub shutdown: tokio::sync::watch::Sender<bool>,
    /// Everything needed to rebuild the surface on `/reload`.
    pub rebuild: RebuildParams,
}

/// Captured prepare inputs, so a reload reproduces the original setup exactly
/// rather than re-deriving it from defaults that may have drifted.
#[derive(Clone)]
pub struct RebuildParams {
    pub mode: RunMode,
    pub client: String,
    pub service: crate::core::config::ServiceConfig,
    pub qos: crate::core::config::TenantQos,
    pub memory_limit: Option<String>,
    pub freshness: Option<Freshness>,
}

impl ServerState {
    pub fn touch(&self) {
        *self.last_activity.lock().unwrap() = Instant::now();
    }

    pub fn idle_for(&self) -> Duration {
        self.last_activity.lock().unwrap().elapsed()
    }

    fn surface(&self) -> Arc<QuerySurface> {
        self.surface.lock().unwrap().clone()
    }

    /// Public accessor for the current surface, used by the Flight server.
    ///
    /// Returns a snapshot rather than a borrow so a long Flight scan holds its
    /// own `Arc` and keeps working across a concurrent `POST /reload` -- the
    /// reload swaps the pointer for *subsequent* queries and must not pull the
    /// engine out from under one already streaming.
    pub fn surface_snapshot(&self) -> Arc<QuerySurface> {
        self.surface()
    }
}

pub type SharedState = Arc<ServerState>;

pub fn router(state: SharedState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/stats", get(stats))
        .route("/query", post(query))
        .route("/query/analyze", post(analyze))
        .route("/reload", post(reload))
        .route("/shutdown", post(shutdown))
        .with_state(state)
}

async fn health(State(state): State<SharedState>) -> Json<serde_json::Value> {
    let surface = state.surface();
    Json(json!({
        "status": "ok",
        "service": "queryserver",
        "client": surface.client,
        "mode": surface.mode.as_str(),
        "freshness": surface.freshness.as_str(),
        "uptime_secs": state.started.elapsed().as_secs(),
        "idle_secs": state.idle_for().as_secs(),
        "idle_timeout_secs": state.idle_timeout.map(|d| d.as_secs()),
        "tables": surface.report.tables_registered,
    }))
}

async fn stats(State(state): State<SharedState>) -> Json<serde_json::Value> {
    let surface = state.surface();
    let cache = surface.engine.cache();
    let peak_spike = state.peak_spike.load(Ordering::Relaxed);
    let rss = read_rss();
    let duckdb = surface.engine.duckdb_memory_bytes();

    // The number the whole exercise is for: given the worst per-query spike
    // seen so far and the mode's own resident baseline, how many concurrent
    // queries fit in a budget. Reported against the configured memory limit
    // when it can be parsed, so the answer is in the same units as the knob.
    let budget = parse_memory_limit(surface.engine.memory_limit());
    let baseline = rss.unwrap_or(0).saturating_sub(peak_spike);
    let concurrency = budget.and_then(|b| estimate_concurrency(b, baseline, peak_spike));

    Json(json!({
        "client": surface.client,
        "mode": surface.mode.as_str(),
        "memory_limit": surface.engine.memory_limit(),
        "memory_limit_bytes": budget,
        "rss_bytes": rss,
        "duckdb_bytes": duckdb,
        "peak_query_spike_bytes": peak_spike,
        "estimated_baseline_bytes": baseline,
        "estimated_concurrent_queries": concurrency,
        "queries": state.queries.load(Ordering::Relaxed),
        "rejected": state.rejected.load(Ordering::Relaxed),
        "errors": state.errors.load(Ordering::Relaxed),
        "gate_limit": state.gate.limit(),
        "gate_available": state.gate.available(),
        "explain_cache": {
            "size": cache.size(),
            "hits": cache.hits(),
            "misses": cache.misses(),
        },
        "prepare": surface.report,
        "data_changed_since_prepare": local_data_changed_since(
            &state.layout,
            *state.prepared_at.lock().unwrap()
        ),
    }))
}

#[derive(Deserialize)]
struct QueryRequest {
    sql: String,
    #[serde(default)]
    format: Option<String>,
    /// Append a trailing `{"_stats": {...}}` line with timing and the memory
    /// profile.
    ///
    /// Opt-in, and that matters for compatibility rather than taste: the
    /// existing clients in `compactor/` (`benchmark.py`, `repl.py`) skip only
    /// `_meta` and `_error` lines and count everything else as a data row, so
    /// emitting `_stats` unconditionally makes `benchmark.py` report a
    /// permanent off-by-one "ROW MISMATCH" between NDJSON and Flight -- an
    /// alarm whose whole job is to catch real divergence. Confirmed by running
    /// the unmodified benchmark.py against this server.
    ///
    /// The same numbers are always available without this flag: as `X-*`
    /// response headers, in `GET /stats`, and in the `[query-metrics]` log line.
    #[serde(default)]
    stats: bool,
}

async fn query(
    State(state): State<SharedState>,
    headers: HeaderMap,
    Json(body): Json<QueryRequest>,
) -> Response {
    state.touch();

    let Some(permit) = state.gate.try_enter() else {
        state.rejected.fetch_add(1, Ordering::Relaxed);
        // 429 with the limit in the body, so a caller can back off knowingly
        // rather than guessing whether to retry.
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "error": "query concurrency limit reached",
                "limit": state.gate.limit(),
                "hint": "this server is per-tenant by design; run more servers rather than \
                         raising this, and see /stats for the measured per-query memory spike"
            })),
        )
            .into_response();
    };

    let surface = state.surface();
    let wants_arrow = body
        .format
        .as_deref()
        .map(|f| f == "arrow")
        .unwrap_or(false)
        || headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .map(|a| {
                a.contains("application/vnd.apache.arrow.stream") || a.contains("application/x-arrow")
            })
            .unwrap_or(false);

    state.queries.fetch_add(1, Ordering::Relaxed);

    if wants_arrow {
        // Arrow IPC has to be one contiguous stream with a schema header, so
        // this path does collect batches. Accepted because Arrow is the
        // "efficient binary" option a client picks when it wants the whole
        // result anyway; NDJSON below is the streaming one.
        return arrow_query(state, surface, body.sql, permit).await;
    }

    ndjson_query(state, surface, body.sql, permit, body.stats).await
}

/// NDJSON, streamed row-batch by row-batch to the client.
///
/// The query runs on a blocking thread (DuckDB would otherwise stall an async
/// worker for seconds, starving `/health` and `/shutdown`) and pushes chunks
/// through a small bounded channel that the response body drains.
///
/// The channel bound is the load-bearing part. With an unbounded channel a
/// fast query feeding a slow client would buffer the entire result set in
/// memory, which both defeats streaming and corrupts the memory measurement
/// this server exists to produce -- the spike would include the response
/// buffer rather than the query. Bounded means a slow client applies
/// backpressure to DuckDB instead.
async fn ndjson_query(
    state: SharedState,
    surface: Arc<QuerySurface>,
    sql: String,
    permit: tokio::sync::OwnedSemaphorePermit,
    want_stats: bool,
) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(4);
    let state2 = state.clone();

    std::thread::spawn(move || {
        // The permit must outlive the *query*, not the handler. Holding it
        // only until `query()` returns would free the concurrency slot the
        // instant the response headers went out, while the query is still
        // running -- making the limit meaningless for streamed responses.
        let _permit = permit;
        let mut writer = ChannelWriter::new(tx.clone());
        let outcome = exec::run_ndjson(&surface, &sql, &mut writer, true);
        match outcome {
            Ok(o) => {
                state2
                    .peak_spike
                    .fetch_max(o.profile.rss_spike().unwrap_or(0), Ordering::Relaxed);
                // Trailing metadata line, only when asked for: headers are
                // already sent by the time these numbers exist, so a streaming
                // response has nowhere else to put them -- but see the field
                // doc on `QueryRequest::stats` for why it cannot be the
                // default.
                if want_stats {
                    let stats = json!({ "_stats": o.to_json() });
                    let _ = writer.write_all(format!("{stats}\n").as_bytes());
                }
            }
            Err(e) => {
                state2.errors.fetch_add(1, Ordering::Relaxed);
                // Mid-stream failures cannot change the status code, so the
                // error is emitted as a line the client checks for -- the same
                // `_error` convention the monolith used and benchmark.py
                // already parses.
                let err = json!({ "_error": e.to_string() });
                let _ = writer.write_all(format!("{err}\n").as_bytes());
            }
        }
        // Flush whatever is left in the buffer before the sender drops and
        // ends the response body.
        let _ = writer.flush();
        state2.touch();
    });

    let body_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header("X-Mode", surface_mode_header(&state))
        .body(Body::from_stream(body_stream))
        .unwrap()
}

async fn arrow_query(
    state: SharedState,
    surface: Arc<QuerySurface>,
    sql: String,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    let state2 = state.clone();
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        exec::run_arrow(&surface, &sql).and_then(|(batches, outcome)| {
            state2
                .peak_spike
                .fetch_max(outcome.profile.rss_spike().unwrap_or(0), Ordering::Relaxed);
            encode_arrow_ipc(&batches).map(|ipc| (ipc, outcome))
        })
    })
    .await;

    state.touch();

    match result {
        Ok(Ok((bytes, outcome))) => {
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
                .header("X-Rows", outcome.rows.to_string())
                .header("X-Duration-Ms", outcome.duration_ms.to_string())
                .header("X-Streamable", outcome.analysis.is_streamable.to_string())
                .header(
                    "X-Memory-Well-Sampled",
                    outcome.profile.well_sampled().to_string(),
                );
            // Memory numbers as headers, so a benchmark client can attribute a
            // spike to the exact query it just sent without correlating
            // timestamps against a log file.
            if let Some(spike) = outcome.profile.rss_spike() {
                builder = builder.header("X-RSS-Spike-Bytes", spike.to_string());
            }
            if let Some(peak) = outcome.profile.rss_peak {
                builder = builder.header("X-RSS-Peak-Bytes", peak.to_string());
            }
            if let Some(d) = outcome.profile.duckdb_peak {
                builder = builder.header("X-DuckDB-Bytes", d.to_string());
            }
            builder.body(Body::from(bytes)).unwrap()
        }
        Ok(Err(e)) => {
            state.errors.fetch_add(1, Ordering::Relaxed);
            query_error(&state, &e.to_string())
        }
        Err(join_err) => {
            state.errors.fetch_add(1, Ordering::Relaxed);
            // A panic inside DuckDB must not take the server down silently.
            query_error(&state, &format!("query task failed: {join_err}"))
        }
    }
}

fn surface_mode_header(state: &SharedState) -> String {
    state.surface().mode.as_str().to_string()
}

/// `io::Write` that forwards each write into an async channel, so the
/// blocking NDJSON writer can feed an async response body.
///
/// A closed receiver (client disconnected) is reported as `BrokenPipe`, which
/// `run_ndjson` propagates out of its batch callback and `stream_arrow` turns
/// into an aborted scan. That is the mechanism by which hanging up on a
/// long query actually stops the query instead of letting it run to
/// completion into a dropped buffer.
struct ChannelWriter {
    tx: tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
    /// Coalesces the many small writes `writeln!` produces (one per row, and
    /// several per row for the format machinery) into chunk-sized sends. One
    /// channel send and one heap allocation per row would dominate the cost of
    /// a wide scan and show up as memory churn in the very profile being
    /// measured.
    buf: Vec<u8>,
}

/// Flush threshold. 64 KiB is comfortably above a typical row and small
/// enough that time-to-first-byte still reflects the query, not the buffer.
const CHANNEL_CHUNK: usize = 64 * 1024;

impl ChannelWriter {
    fn new(tx: tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(CHANNEL_CHUNK),
        }
    }

    fn send(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(CHANNEL_CHUNK));
        // `blocking_send` is correct here precisely because this runs on a
        // dedicated OS thread, not a runtime worker: it parks this thread when
        // the channel is full, which is the backpressure.
        self.tx.blocking_send(Ok(chunk)).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client disconnected")
        })
    }
}

impl std::io::Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(buf);
        if self.buf.len() >= CHANNEL_CHUNK {
            self.send()?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.send()
    }
}

fn query_error(state: &SharedState, msg: &str) -> Response {
    let surface = state.surface();
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "error": msg,
            "mode": surface.mode.as_str(),
            "registered_tables": surface.report.tables_registered,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct AnalyzeRequest {
    sql: String,
}

async fn analyze(State(state): State<SharedState>, Json(body): Json<AnalyzeRequest>) -> Response {
    state.touch();
    let surface = state.surface();
    let analysis = surface.engine.analyze_streamability(&body.sql);
    Json(json!({
        "sql": analysis.sql,
        "is_streamable": analysis.is_streamable,
        "warnings": crate::core::query_engine::warnings_to_json(&analysis.warnings),
    }))
    .into_response()
}

/// Rebuild the query surface from what is on disk now.
///
/// This is the receiving end of SPEC §3's "compactor can send an HTTP signal
/// to reload views after compaction". Two things worth noting:
///
/// * For **view** modes this is nearly free (re-globbing directories), so it
///   is safe to call after every compaction. For **table** mode it re-reads
///   everything and can take as long as the original cold start, so calling
///   it per compaction would leave the server unusable much of the time --
///   the response reports the duration so a caller can rate-limit itself.
/// * Views actually need it despite globbing at query time: a view captures
///   its file *list* at creation, and the `current` symlink now points at a
///   different version directory. DuckDB resolves the glob when the view is
///   created, not per query, so an un-reloaded server keeps reading the old
///   version until it is unlinked out from under it.
async fn reload(State(state): State<SharedState>) -> Response {
    state.touch();
    let params = state.rebuild.clone();
    let start = Instant::now();

    let rebuilt = tokio::task::spawn_blocking(move || {
        prepare(
            params.mode,
            &params.client,
            &params.service,
            &params.qos,
            params.memory_limit.as_deref(),
            params.freshness,
        )
    })
    .await;

    match rebuilt {
        Ok(Ok(surface)) => {
            let report = surface.report.clone();
            *state.surface.lock().unwrap() = Arc::new(surface);
            *state.prepared_at.lock().unwrap() = SystemTime::now();
            log(&format!(
                "[RELOAD] rebuilt surface in {}ms ({} tables)",
                start.elapsed().as_millis(),
                report.tables_registered.len()
            ));
            Json(json!({ "reloaded": true, "prepare": report })).into_response()
        }
        Ok(Err(e)) => {
            // Keep serving the old surface: a reload that fails because the
            // compactor is mid-write must not turn a working server into a
            // broken one.
            log(&format!("[RELOAD] failed, keeping previous surface: {e}"));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "reloaded": false, "error": e.to_string(),
                             "note": "previous surface is still serving queries" })),
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "reloaded": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn shutdown(State(state): State<SharedState>) -> Json<serde_json::Value> {
    log("[SHUTDOWN] requested via API");
    let _ = state.shutdown.send(true);
    Json(json!({ "shutting_down": true }))
}

/// Serialize batches as one Arrow IPC stream.
fn encode_arrow_ipc(
    batches: &[duckdb::arrow::record_batch::RecordBatch],
) -> anyhow::Result<Vec<u8>> {
    use duckdb::arrow::ipc::writer::StreamWriter;

    let mut buf = Vec::new();
    let Some(first) = batches.first() else {
        // An empty result still has to be a valid Arrow stream, or clients
        // see a truncated-stream error instead of zero rows. Without a schema
        // to write there is nothing valid to emit, so return empty and let
        // the caller's row count (0) speak.
        return Ok(buf);
    };
    let schema = first.schema();
    let mut writer = StreamWriter::try_new(&mut buf, &schema)?;
    for b in batches {
        writer.write(b)?;
    }
    writer.finish()?;
    Ok(buf)
}

/// Parse `"20GB"` / `"12 GiB"` / `"4096MB"` into bytes.
///
/// Needed because DuckDB accepts these strings but `/stats` has to do
/// arithmetic with the value. Binary units throughout (DuckDB's own
/// `memory_limit` is GiB-based), so the reported budget matches what the
/// engine actually enforces rather than being 7% optimistic.
pub fn parse_memory_limit(s: &str) -> Option<u64> {
    let s = s.trim().to_ascii_uppercase().replace(' ', "");
    let (digits, unit): (String, String) = s
        .chars()
        .partition(|c| c.is_ascii_digit() || *c == '.');
    let value: f64 = digits.parse().ok()?;
    let mult: f64 = match unit.as_str() {
        "" | "B" => 1.0,
        "K" | "KB" | "KIB" => 1024.0,
        "M" | "MB" | "MIB" => 1024.0 * 1024.0,
        "G" | "GB" | "GIB" => 1024.0 * 1024.0 * 1024.0,
        "T" | "TB" | "TIB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    Some((value * mult) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_limits_parse_in_binary_units() {
        assert_eq!(parse_memory_limit("20GB"), Some(20 * 1024 * 1024 * 1024));
        assert_eq!(parse_memory_limit("12 GiB"), Some(12 * 1024 * 1024 * 1024));
        assert_eq!(parse_memory_limit("4096MB"), Some(4096 * 1024 * 1024));
        assert_eq!(parse_memory_limit("1024"), Some(1024));
        assert_eq!(parse_memory_limit("nope"), None);
    }
}
