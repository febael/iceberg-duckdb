//! Query execution with per-query memory profiling.
//!
//! Every mode goes through here, so the memory numbers are comparable across
//! modes -- which is the entire point of measuring them. If the one-shot path
//! and the served path profiled differently, mode 1's numbers could not be
//! used to size a fleet running mode 2.

use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::Value;

use crate::core::memory::{query_metrics_line, MemoryProfile, MemorySampler};
use crate::core::query_engine::StreamabilityAnalysis;
use crate::core::util::log;

use super::modes::QuerySurface;

/// How often RSS is sampled during a query. 10ms is fine enough to resolve
/// the ramp of a query in the hundreds-of-ms range (the target for warm
/// queries) while costing one cheap syscall per tick.
pub const SAMPLE_INTERVAL: Duration = Duration::from_millis(10);

pub struct QueryOutcome {
    pub rows: usize,
    pub batches: usize,
    pub duration_ms: u128,
    pub ttfb_ms: Option<u128>,
    pub profile: MemoryProfile,
    pub analysis: StreamabilityAnalysis,
}

impl QueryOutcome {
    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "rows": self.rows,
            "batches": self.batches,
            "duration_ms": self.duration_ms,
            "ttfb_ms": self.ttfb_ms,
            "streamable": self.analysis.is_streamable,
            "memory": self.profile.to_json(),
        })
    }
}

/// Run `sql`, writing NDJSON rows into `out` as they arrive, while sampling
/// memory.
///
/// Rows are written from the Arrow batches directly rather than going through
/// the engine's materializing `execute()`, because holding the whole result as
/// `Vec<Vec<Value>>` would add a second full copy of the result to the peak
/// this function is trying to measure. The measurement would then partly be
/// of the measurement apparatus.
pub fn run_ndjson<W: Write>(
    surface: &QuerySurface,
    sql: &str,
    out: &mut W,
    include_meta: bool,
) -> Result<QueryOutcome> {
    let engine = surface.engine.clone();
    let analysis = engine.analyze_streamability(sql);

    // The probe reads DuckDB's own allocation on the sampler thread, through a
    // separate connection handle, so its peak is observed while the query is
    // running rather than after it has released its buffers.
    let sampler = MemorySampler::start_with_probe(SAMPLE_INTERVAL, Some(engine.memory_probe()));
    let start = Instant::now();
    let mut ttfb: Option<u128> = None;
    let mut wrote_meta = false;
    let mut rows = 0usize;
    let mut batches = 0usize;

    let stream_result = engine.stream_arrow(sql, |batch| {
        if ttfb.is_none() {
            ttfb = Some(start.elapsed().as_millis());
        }
        if include_meta && !wrote_meta {
            let columns: Vec<String> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let meta = serde_json::json!({
                "_meta": {
                    "streamable": analysis.is_streamable,
                    "warnings": crate::core::query_engine::warnings_to_json(&analysis.warnings),
                    "columns": columns,
                    "mode": surface.mode.as_str(),
                    "freshness": surface.freshness.as_str(),
                }
            });
            writeln!(out, "{meta}")?;
            wrote_meta = true;
        }
        rows += batch.num_rows();
        batches += 1;
        write_batch_ndjson(&batch, out)?;
        Ok(())
    });

    let duration_ms = start.elapsed().as_millis();
    let profile = sampler.finish(None);

    let status = if stream_result.is_ok() { "ok" } else { "error" };
    log(&query_metrics_line(
        &surface.client,
        surface.mode.as_str(),
        rows,
        duration_ms,
        surface.report.duration_ms,
        &profile,
        engine.memory_limit(),
        status,
    ));

    let stats = stream_result?;

    // A zero-row result still needs its `_meta` line: a client that reads
    // columns from it would otherwise see nothing and be unable to tell an
    // empty result from a failed one.
    if include_meta && !wrote_meta {
        let columns: Vec<String> = stats
            .schema
            .as_ref()
            .map(|s| s.fields().iter().map(|f| f.name().clone()).collect())
            .unwrap_or_default();
        let meta = serde_json::json!({
            "_meta": {
                "streamable": analysis.is_streamable,
                "warnings": crate::core::query_engine::warnings_to_json(&analysis.warnings),
                "columns": columns,
                "mode": surface.mode.as_str(),
                "freshness": surface.freshness.as_str(),
            }
        });
        writeln!(out, "{meta}")?;
    }

    Ok(QueryOutcome {
        rows,
        batches,
        duration_ms,
        ttfb_ms: ttfb,
        profile,
        analysis,
    })
}

/// Serialize one Arrow batch as NDJSON.
///
/// `arrow_json`'s writer is not used here deliberately: pulling in another
/// dependency to emit `{"a":1}` lines would also change the JSON shape (it
/// renders some types differently from the monolith's NDJSON), and every
/// existing client -- `compactor/repl.py`, `benchmark.py`, the `.result`
/// fixtures -- was built against the current shape.
fn write_batch_ndjson<W: Write>(
    batch: &duckdb::arrow::record_batch::RecordBatch,
    out: &mut W,
) -> Result<()> {
    use duckdb::arrow::array::Array;
    use duckdb::arrow::datatypes::DataType;

    let schema = batch.schema();
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

    let mut line = String::with_capacity(256);
    for row in 0..batch.num_rows() {
        line.clear();
        line.push('{');
        let mut first = true;
        for (col_idx, name) in columns.iter().enumerate() {
            let array = batch.column(col_idx);
            if array.is_null(row) {
                // Null columns are omitted rather than emitted as `null`,
                // matching the monolith's output (and `benchmark.py`'s
                // `clean_row`, which strips them before comparing).
                continue;
            }
            if !first {
                line.push(',');
            }
            first = false;
            line.push_str(&serde_json::to_string(name)?);
            line.push(':');
            line.push_str(&array_value_json(array, row, array.data_type() == &DataType::Null));
        }
        line.push('}');
        writeln!(out, "{line}")?;
    }
    Ok(())
}

fn array_value_json(
    array: &dyn duckdb::arrow::array::Array,
    row: usize,
    _is_null_type: bool,
) -> String {
    use duckdb::arrow::array::*;
    use duckdb::arrow::datatypes::DataType;

    macro_rules! prim {
        ($t:ty) => {{
            let a = array.as_any().downcast_ref::<$t>().unwrap();
            a.value(row).to_string()
        }};
    }

    match array.data_type() {
        DataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            a.value(row).to_string()
        }
        DataType::Int8 => prim!(Int8Array),
        DataType::Int16 => prim!(Int16Array),
        DataType::Int32 => prim!(Int32Array),
        DataType::Int64 => prim!(Int64Array),
        DataType::UInt8 => prim!(UInt8Array),
        DataType::UInt16 => prim!(UInt16Array),
        DataType::UInt32 => prim!(UInt32Array),
        DataType::UInt64 => prim!(UInt64Array),
        DataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            json_number(a.value(row) as f64)
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            json_number(a.value(row))
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            serde_json::to_string(a.value(row)).unwrap_or_else(|_| "null".into())
        }
        DataType::LargeUtf8 => {
            let a = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            serde_json::to_string(a.value(row)).unwrap_or_else(|_| "null".into())
        }
        // Everything else (timestamps, decimals, lists, structs) is rendered
        // via Arrow's own Display rather than given a bespoke branch. That
        // keeps this function from becoming a second, half-correct type
        // system; the values land as JSON strings, which is what the
        // monolith did for the same cases.
        _ => {
            let formatted = duckdb::arrow::util::display::array_value_to_string(array, row)
                .unwrap_or_else(|_| String::new());
            serde_json::to_string(&formatted).unwrap_or_else(|_| "null".into())
        }
    }
}

fn json_number(v: f64) -> String {
    if v.is_finite() {
        v.to_string()
    } else {
        // JSON has no NaN/Infinity. Emitting a bare `NaN` would produce a
        // line no JSON parser accepts, breaking the whole stream for one
        // value.
        "null".to_string()
    }
}

/// Run a query and collect Arrow batches, for the Flight path.
pub fn run_arrow(
    surface: &QuerySurface,
    sql: &str,
) -> Result<(Vec<duckdb::arrow::record_batch::RecordBatch>, QueryOutcome)> {
    let engine = surface.engine.clone();
    let analysis = engine.analyze_streamability(sql);

    let sampler = MemorySampler::start_with_probe(SAMPLE_INTERVAL, Some(engine.memory_probe()));
    let start = Instant::now();
    let mut ttfb = None;
    let mut collected = Vec::new();
    let mut rows = 0;

    let stream_result = engine.stream_arrow(sql, |batch| {
        if ttfb.is_none() {
            ttfb = Some(start.elapsed().as_millis());
        }
        rows += batch.num_rows();
        collected.push(batch);
        Ok(())
    });

    let duration_ms = start.elapsed().as_millis();
    let profile = sampler.finish(None);
    let status = if stream_result.is_ok() { "ok" } else { "error" };
    log(&query_metrics_line(
        &surface.client,
        surface.mode.as_str(),
        rows,
        duration_ms,
        surface.report.duration_ms,
        &profile,
        engine.memory_limit(),
        status,
    ));
    let stats = stream_result?;

    Ok((
        collected,
        QueryOutcome {
            rows,
            batches: stats.batches,
            duration_ms,
            ttfb_ms: ttfb,
            profile,
            analysis,
        },
    ))
}

/// Wrapper used by the always-up modes to bound concurrency.
///
/// Distinct from the engine's own mutex: that one serializes access to
/// DuckDB, this one *rejects* work past a limit instead of queueing it. The
/// difference matters for a shared box -- an unbounded queue turns a load
/// spike into unbounded latency and unbounded memory (each waiting request
/// holds its own buffers), whereas rejecting keeps the served queries fast
/// and tells the caller immediately.
pub struct QueryGate {
    permits: Arc<tokio::sync::Semaphore>,
    limit: usize,
}

impl QueryGate {
    pub fn new(limit: usize) -> Self {
        let limit = limit.max(1);
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(limit)),
            limit,
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }

    pub fn try_enter(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.permits.clone().try_acquire_owned().ok()
    }
}
