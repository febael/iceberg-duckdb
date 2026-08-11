//! `compactor` binary: the global, always-on, multi-tenant compaction
//! service (SPEC §1).
//!
//! ```bash
//! compactor --config config.json --data-root ./data
//! compactor --config config.json --once            # one pass, then exit
//! compactor --config config.json --client acme --once   # one tenant only
//! ```
//!
//! It syncs every registered tenant from Iceberg, organizes files into the
//! versioned `base`/`delta` layout, and exposes a control API. It never
//! serves a query: that is `queryserver`'s job, and keeping the two apart is
//! the entire point of this version.

use std::sync::Arc;

use clap::Parser;
use compactorv2::compactor::{api, registry::Registry};
use compactorv2::core::config::{ServiceConfig, TenantQos};
use compactorv2::core::iceberg_client::IcebergClient;
use compactorv2::core::query_engine::{EngineOptions, QueryEngine, S3Config};
use compactorv2::core::util::log;

#[derive(Parser, Debug)]
#[command(name = "compactor", about = "Multi-tenant Iceberg compaction service (compactorV2)")]
struct Args {
    /// Path to the service config JSON (the monolith's `config.json` works).
    #[arg(long, default_value = "config.json")]
    config: String,

    /// Root of the per-tenant data tree. Overrides `data_root` in the config.
    #[arg(long)]
    data_root: Option<String>,

    /// Admin API port. Overrides `server.admin_port`.
    #[arg(long)]
    admin_port: Option<u16>,

    /// Register this tenant at startup if it isn't known yet. Repeatable.
    #[arg(long = "client")]
    clients: Vec<String>,

    /// Run one full pass (sync + minor + major) for each tenant, then exit.
    /// For a cron-style deployment, or to compact deterministically before a
    /// benchmark rather than waiting for the scheduler.
    #[arg(long)]
    once: bool,

    /// With `--once`, skip the SYNC phase and only compact what is already
    /// local. Useful when Polaris/MinIO aren't reachable but there is local
    /// data to reorganize.
    #[arg(long)]
    no_sync: bool,

    /// DuckDB memory limit for the compaction engine. Overrides
    /// `query.memory_limit`.
    #[arg(long)]
    memory_limit: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    let mut service = ServiceConfig::load_with_root(&args.config, args.data_root.as_deref())?;
    if let Some(port) = args.admin_port {
        service.server.admin_port = port;
    }
    if let Some(limit) = args.memory_limit {
        service.query.memory_limit = limit;
    }
    std::fs::create_dir_all(&service.data_root)?;

    log(&format!(
        "[MAIN] compactorV2 compaction service: data_root={} catalog={} memory_limit={}",
        service.data_root.display(),
        service.iceberg.catalog_uri,
        service.query.memory_limit
    ));

    // One engine for all tenants. Every statement it runs is a `COPY` against
    // absolute paths, so there is no per-tenant connection state to isolate,
    // and 100s of DuckDB instances would each want their own buffer manager.
    // Threads stay pinned (unlike the query server, which uncaps them): this
    // process runs in the background next to query servers, and letting a
    // rewrite claim every core would make their latency depend on compaction
    // scheduling.
    let engine = QueryEngine::with_options(
        &EngineOptions {
            memory_limit: service.query.memory_limit.clone(),
            threads: Some(4),
            temp_directory: "./tmp".to_string(),
            load_httpfs: true,
            // Needed: manifest lists are Avro, and reading them is how sync
            // discovers files.
            load_avro: true,
            load_iceberg: false,
        },
        &service
            .data_root
            .join(".explain_cache.json")
            .to_string_lossy(),
    )?;

    engine.configure_s3(&S3Config {
        endpoint: service.iceberg.s3_endpoint.clone(),
        access_key: service.iceberg.s3_access_key.clone(),
        secret_key: service.iceberg.s3_secret_key.clone(),
        region: service.iceberg.s3_region.clone(),
    })?;

    let iceberg = Arc::new(IcebergClient::new(service.iceberg.clone()));
    let registry = Registry::new(service.clone(), engine, iceberg);

    for client in &args.clients {
        match registry.register(client, Some(TenantQos::new(client))).await {
            Ok(()) => log(&format!("[MAIN] registered {client}")),
            Err(e) => log(&format!("[MAIN] could not register {client}: {e}")),
        }
    }
    registry.discover().await;

    if args.once {
        return run_once(&registry, args.no_sync).await;
    }

    let admin_addr = std::net::SocketAddr::from(([0, 0, 0, 0], service.server.admin_port));
    let router = api::router(api::AdminState {
        registry: registry.clone(),
    });

    let scheduler = tokio::spawn(registry.clone().run_forever());

    log(&format!("[MAIN] admin API on http://{admin_addr}"));
    let listener = tokio::net::TcpListener::bind(admin_addr).await?;
    let server = axum::serve(listener, router);

    // Either task ending is a reason to stop: a dead scheduler makes the API
    // a liar (it would accept triggers but never run scheduled work), and a
    // dead API leaves the service unmanageable.
    tokio::select! {
        r = server => { r?; }
        r = scheduler => { r?; }
    }
    Ok(())
}

/// One deterministic pass over every tenant: SYNC, then MINOR, then MAJOR.
///
/// Sequential across tenants on purpose. `--once` exists for reproducible
/// setup before a measurement, and running tenants concurrently would make
/// the reported durations depend on how they interleaved on disk.
async fn run_once(registry: &Arc<Registry>, no_sync: bool) -> anyhow::Result<()> {
    let tenants = registry.list().await;
    if tenants.is_empty() {
        log(&format!(
            "[ONCE] no tenants found under {} - nothing to do. Create \
             <data_root>/<client>/ or pass --client <name>",
            registry.service().data_root.display()
        ));
        return Ok(());
    }

    let mut failures = 0;
    for status in tenants {
        let Some(worker) = registry.get(&status.client).await else {
            continue;
        };
        log(&format!("[ONCE] {} starting", status.client));

        if !no_sync {
            match worker.run_sync().await {
                Ok(r) => log(&format!(
                    "[ONCE] {}: sync {} files ({} bytes) in {}ms",
                    status.client, r.files_downloaded, r.bytes_downloaded, r.duration_ms
                )),
                Err(e) => {
                    failures += 1;
                    log(&format!("[ONCE] {}: sync failed: {e}", status.client));
                }
            }
        }

        match worker.run_minor().await {
            Ok(r) => log(&format!(
                "[ONCE] {}: minor {} partitions, {} files in {}ms",
                status.client, r.partitions, r.files_merged, r.duration_ms
            )),
            Err(e) => {
                failures += 1;
                log(&format!("[ONCE] {}: minor failed: {e}", status.client));
            }
        }

        match worker.run_major().await {
            Ok(r) => log(&format!(
                "[ONCE] {}: major {} partitions, {} rows in {}ms",
                status.client, r.partitions, r.rows_out, r.duration_ms
            )),
            Err(e) => {
                failures += 1;
                log(&format!("[ONCE] {}: major failed: {e}", status.client));
            }
        }
    }

    if failures > 0 {
        // Non-zero exit so a cron/CI caller notices. The work that did
        // succeed is already committed, so this is a report, not a rollback.
        anyhow::bail!("{failures} phase(s) failed - see the log above");
    }
    Ok(())
}
