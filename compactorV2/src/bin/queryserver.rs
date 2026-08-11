//! `queryserver` binary: the per-tenant query surface, in four run modes
//! (SPEC §2).
//!
//! ```bash
//! # 1. one-shot local views: no Polaris, no S3, 20GB, memory profiled
//! queryserver --client hesabimstb --mode oneshot-local-views \
//!             --sql "select count(*) from users"
//!
//! # 2. always-up local views (fast start, lazy parquet reads)
//! queryserver --client hesabimstb --mode local-views --port 8888
//!
//! # 3. always-up local tables (slow start, fastest queries, needs RAM)
//! queryserver --client hesabimstb --mode local-tables --memory-limit 20GB
//!
//! # 4. one-shot through MinIO: raw Iceberg merge-on-read, the baseline
//! queryserver --client hesabimstb --mode oneshot-s3 \
//!             --sql "select count(*) from users"
//! ```
//!
//! The one-shot modes never open a socket: they prepare, run the SQL to
//! stdout, print a memory profile to stderr, and exit. The always-up modes
//! serve HTTP (and optionally Arrow Flight) until an idle timeout or a
//! `POST /shutdown`.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use clap::Parser;
use compactorv2::core::config::{Freshness, ServiceConfig, TenantQos};
use compactorv2::core::layout::TenantLayout;
use compactorv2::core::memory::{estimate_concurrency, read_rss};
use compactorv2::core::util::{format_bytes, log};
use compactorv2::queryserver::api::{self, parse_memory_limit, RebuildParams, ServerState};
use compactorv2::queryserver::exec::{self, QueryGate};
use compactorv2::queryserver::modes::{local_data_changed_since, prepare, RunMode};

#[derive(Parser, Debug)]
#[command(name = "queryserver", about = "Per-tenant query server (compactorV2)")]
struct Args {
    /// Path to the service config JSON (shared with the compactor).
    #[arg(long, default_value = "config.json")]
    config: String,

    /// Tenant to serve. Its data is read from `<data_root>/<client>/`.
    #[arg(long)]
    client: String,

    /// Run mode: `oneshot-local-views` (1), `local-views` (2),
    /// `local-tables` (3), `oneshot-s3` (4).
    #[arg(long, default_value = "local-views")]
    mode: String,

    /// Root of the per-tenant data tree. Overrides the config's `data_root`.
    #[arg(long)]
    data_root: Option<String>,

    /// SQL to run. Required by the one-shot modes; ignored by the always-up
    /// modes (they take SQL over HTTP).
    #[arg(long)]
    sql: Option<String>,

    /// DuckDB memory limit. Defaults to the mode's own default (20GB for
    /// one-shot local views, the tenant's tier otherwise).
    #[arg(long)]
    memory_limit: Option<String>,

    /// Freshness override: `low` (base only), `normal` (base+delta), `high`
    /// (base+delta+incoming). Defaults to the tenant's QoS setting.
    #[arg(long)]
    freshness: Option<String>,

    /// HTTP port for the always-up modes. Overrides `server.http_port`.
    #[arg(long)]
    port: Option<u16>,

    /// Also serve Arrow Flight on this port (always-up modes only).
    ///
    /// SPEC §2 lists Flight alongside HTTP, so it is on by default (using
    /// `server.flight_port`, 8815). `--no-flight` turns it off for a
    /// deployment that only wants the HTTP surface.
    #[arg(long)]
    flight_port: Option<u16>,

    /// Don't serve Arrow Flight.
    #[arg(long)]
    no_flight: bool,

    /// Exit after this many seconds with no request (always-up modes). This
    /// is the scale-to-zero mechanism from SPEC §2's Model A. `0` disables it
    /// (Model C, always-on).
    #[arg(long, default_value_t = 0)]
    idle_timeout_secs: u64,

    /// Max concurrent queries before returning 429.
    #[arg(long)]
    max_concurrent_queries: Option<usize>,

    /// One-shot only: suppress result rows and print just the profile. For
    /// measuring a query's cost without paying to serialize its output.
    #[arg(long)]
    no_rows: bool,

    /// One-shot only: repeat the query N times and report each run. The first
    /// run is cold (parquet not in the page cache, no DuckDB buffers); later
    /// runs are warm. Reporting them separately is the only honest way to
    /// quote a "query latency" for a mode.
    #[arg(long, default_value_t = 1)]
    repeat: u32,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let mode: RunMode = args.mode.parse()?;

    let mut service = ServiceConfig::load_with_root(&args.config, args.data_root.as_deref())?;
    if let Some(port) = args.port {
        service.server.http_port = port;
    }
    if let Some(port) = args.flight_port {
        service.server.flight_port = port;
    }
    if let Some(n) = args.max_concurrent_queries {
        service.query.max_concurrent_queries = n;
    }

    let freshness = match args.freshness.as_deref() {
        Some(f) => Some(Freshness::parse(f).ok_or_else(|| {
            anyhow::anyhow!("unknown freshness {f:?} - expected low, normal or high")
        })?),
        None => None,
    };

    let layout = TenantLayout::new(&service.data_root, &args.client);
    // QoS is read from the tenant's own directory, written by the compactor.
    // A missing file is fine (defaults); a malformed one is an error, because
    // silently serving a tenant at the wrong tier is worse than not starting.
    let qos = TenantQos::load(&layout.qos_file(), &args.client)?;

    log(&format!(
        "[MAIN] queryserver client={} mode={} tier={} freshness={}",
        args.client,
        mode.as_str(),
        qos.qos.performance_tier.as_str(),
        freshness.unwrap_or(qos.qos.freshness).as_str()
    ));

    if mode.is_oneshot() {
        return run_oneshot(&args, mode, &service, &qos, freshness).await;
    }
    run_server(&args, mode, service, qos, freshness, layout).await
}

/// Modes 1 and 4: prepare, run the SQL, report, exit.
async fn run_oneshot(
    args: &Args,
    mode: RunMode,
    service: &ServiceConfig,
    qos: &TenantQos,
    freshness: Option<Freshness>,
) -> anyhow::Result<()> {
    let Some(sql) = args.sql.clone() else {
        anyhow::bail!(
            "--sql is required for {} (a one-shot mode runs one query and exits; \
             use --mode local-views or local-tables for a server that accepts SQL over HTTP)",
            mode.as_str()
        );
    };

    let surface = prepare(
        mode,
        &args.client,
        service,
        qos,
        args.memory_limit.as_deref(),
        freshness,
    )?;

    eprintln!(
        "-- prepared in {}ms: {} tables registered{}",
        surface.report.duration_ms,
        surface.report.tables_registered.len(),
        if surface.report.tables_skipped.is_empty() {
            String::new()
        } else {
            format!(", {} skipped", surface.report.tables_skipped.len())
        }
    );

    let repeat = args.repeat.max(1);
    let mut outcomes = Vec::new();

    for run in 1..=repeat {
        let stdout = std::io::stdout();
        let mut out: Box<dyn std::io::Write> = if args.no_rows {
            Box::new(std::io::sink())
        } else {
            Box::new(std::io::BufWriter::new(stdout.lock()))
        };

        // include_meta only on the first run: repeated `_meta` lines would
        // corrupt a piped NDJSON consumer that expects one header.
        let outcome = exec::run_ndjson(&surface, &sql, &mut out, run == 1 && !args.no_rows)?;
        out.flush()?;

        let label = if run == 1 { "cold" } else { "warm" };
        eprintln!(
            "-- run {run}/{repeat} ({label}): {} rows in {}ms (ttfb {}ms)",
            outcome.rows,
            outcome.duration_ms,
            outcome.ttfb_ms.map(|t| t.to_string()).unwrap_or_else(|| "-".into())
        );
        print_profile(&outcome, surface.engine.memory_limit());
        outcomes.push(outcome);
    }

    // The capacity answer, printed where the operator asked the question.
    if let Some(worst) = outcomes.iter().filter_map(|o| o.profile.rss_spike()).max() {
        let budget = parse_memory_limit(surface.engine.memory_limit());
        let baseline = read_rss().unwrap_or(0).saturating_sub(worst);
        eprintln!(
            "-- peak spike across {} run(s): {}",
            outcomes.len(),
            format_bytes(worst as i64)
        );
        eprintln!("-- resident baseline (excluding the spike): {}", format_bytes(baseline as i64));
        match budget.and_then(|b| estimate_concurrency(b, baseline, worst)) {
            Some(n) => eprintln!(
                "-- estimated concurrent queries of this shape within {}: {n}\n\
                 --   (multi-tenant: roughly {n} such tenants querying at once, since a tenant \
                 normally has at most one query in flight)",
                surface.engine.memory_limit()
            ),
            None => eprintln!(
                "-- concurrency estimate unavailable: the measured spike was 0 bytes, \
                 which means the query finished inside one {}ms sampling interval. \
                 Re-run with --repeat or a heavier query to get a real measurement.",
                exec::SAMPLE_INTERVAL.as_millis()
            ),
        }
        if !outcomes.iter().all(|o| o.profile.well_sampled()) {
            eprintln!(
                "-- WARNING: at least one run had fewer than 3 memory samples; its peak is a \
                 bound, not a measurement"
            );
        }
    }

    Ok(())
}

fn print_profile(outcome: &exec::QueryOutcome, memory_limit: &str) {
    let p = &outcome.profile;
    eprintln!(
        "--   memory: limit={memory_limit} rss_before={} rss_peak={} spike={} retained={} duckdb={} samples={}",
        opt_bytes(p.rss_before),
        opt_bytes(p.rss_peak),
        opt_bytes(p.rss_spike()),
        opt_bytes(p.rss_retained()),
        opt_bytes(p.duckdb_peak),
        p.samples
    );
    if !outcome.analysis.is_streamable {
        // Worth surfacing next to the memory numbers specifically: a
        // materializing operator is usually the explanation for a spike that
        // looks disproportionate to the result size.
        eprintln!(
            "--   note: query is not streamable ({}), so the result materializes before the \
             first row - this is normally what a large spike is",
            outcome
                .analysis
                .warnings
                .iter()
                .map(|w| w.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}

fn opt_bytes(v: Option<u64>) -> String {
    match v {
        Some(b) => format_bytes(b as i64),
        None => "unknown".to_string(),
    }
}

/// Modes 2 and 3: prepare once, then serve until idle or shut down.
async fn run_server(
    args: &Args,
    mode: RunMode,
    service: ServiceConfig,
    qos: TenantQos,
    freshness: Option<Freshness>,
    layout: TenantLayout,
) -> anyhow::Result<()> {
    if args.sql.is_some() {
        // Silently ignoring it would let someone believe a server ran their
        // query at startup.
        log("[MAIN] --sql is ignored in an always-up mode; send SQL to POST /query instead");
    }

    let surface = prepare(
        mode,
        &args.client,
        &service,
        &qos,
        args.memory_limit.as_deref(),
        freshness,
    )?;
    let memory_limit = surface.engine.memory_limit().to_string();

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

    let idle_timeout = if args.idle_timeout_secs > 0 {
        Some(Duration::from_secs(args.idle_timeout_secs))
    } else {
        None
    };

    let state: Arc<ServerState> = Arc::new(ServerState {
        surface: Mutex::new(Arc::new(surface)),
        gate: QueryGate::new(service.query.max_concurrent_queries),
        layout: layout.clone(),
        started: Instant::now(),
        prepared_at: Mutex::new(SystemTime::now()),
        last_activity: Mutex::new(Instant::now()),
        queries: AtomicU64::new(0),
        rejected: AtomicU64::new(0),
        errors: AtomicU64::new(0),
        peak_spike: AtomicU64::new(0),
        idle_timeout,
        shutdown: shutdown_tx.clone(),
        rebuild: RebuildParams {
            mode,
            client: args.client.clone(),
            service: service.clone(),
            qos: qos.clone(),
            memory_limit: args.memory_limit.clone(),
            freshness,
        },
    });

    // Idle reaper: the scale-to-zero half of SPEC §2's Model A. Checked on a
    // timer rather than after each request so an *absence* of requests is
    // what triggers it, which is the whole point.
    if let Some(timeout) = idle_timeout {
        let state = state.clone();
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            let tick = (timeout / 4).max(Duration::from_secs(1));
            loop {
                tokio::time::sleep(tick).await;
                if state.idle_for() >= timeout {
                    log(&format!(
                        "[IDLE] no requests for {}s - shutting down (scale to zero)",
                        state.idle_for().as_secs()
                    ));
                    let _ = tx.send(true);
                    return;
                }
            }
        });
    }

    // Staleness watcher: logs when the compactor has published a newer version
    // than this server prepared against. It deliberately does NOT reload on
    // its own -- for table mode a reload costs a full cold start, and a server
    // that spontaneously became unresponsive mid-benchmark would be worse than
    // one serving slightly stale data. The operator (or the compactor, via
    // POST /reload) decides.
    {
        let state = state.clone();
        tokio::spawn(async move {
            let mut warned = false;
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let since = *state.prepared_at.lock().unwrap();
                if local_data_changed_since(&state.layout, since) {
                    if !warned {
                        log(
                            "[STALE] the compactor has published a newer version than this \
                             server prepared against - POST /reload to pick it up",
                        );
                        warned = true;
                    }
                } else {
                    warned = false;
                }
            }
        });
    }

    let http_addr = std::net::SocketAddr::from(([0, 0, 0, 0], service.server.http_port));
    let router = api::router(state.clone());
    let listener = tokio::net::TcpListener::bind(http_addr).await?;

    // Flight shares the state, and therefore the surface, the concurrency gate,
    // the idle timer and the memory accounting, with HTTP. Sharing the gate in
    // particular is deliberate: a per-protocol limit would let a client double
    // the intended concurrency by using both ports.
    let flight_handle = if args.no_flight {
        log("[MAIN] Arrow Flight disabled (--no-flight)");
        None
    } else {
        let flight_addr =
            std::net::SocketAddr::from(([0, 0, 0, 0], service.server.flight_port));
        let flight_state = state.clone();
        let flight_shutdown = shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            if let Err(e) =
                compactorv2::queryserver::flight::serve(flight_state, flight_addr, flight_shutdown)
                    .await
            {
                // A Flight port already in use must not silently look like a
                // working server; log it loudly and keep HTTP alive.
                log(&format!("[FLIGHT] server error: {e}"));
            }
        }))
    };

    log(&format!(
        "[MAIN] serving {} on http://{http_addr} (memory_limit={memory_limit}, \
         max_concurrent_queries={}, idle_timeout={}, flight={})",
        mode.as_str(),
        state.gate.limit(),
        idle_timeout
            .map(|d| format!("{}s", d.as_secs()))
            .unwrap_or_else(|| "off".to_string()),
        if args.no_flight {
            "off".to_string()
        } else {
            format!("grpc://0.0.0.0:{}", service.server.flight_port)
        }
    ));

    let shutdown_signal = async move {
        // Either the API/idle reaper asks to stop, or the operator hits Ctrl-C.
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() { return; }
                }
                _ = tokio::signal::ctrl_c() => {
                    log("[MAIN] SIGINT - draining");
                    return;
                }
            }
        }
    };

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal)
        .await?;

    // Tell Flight to stop too, then give it a moment to drain.
    let _ = shutdown_tx.send(true);
    if let Some(h) = flight_handle {
        let _ = tokio::time::timeout(Duration::from_secs(10), h).await;
    }

    log("[MAIN] stopped");
    Ok(())
}
