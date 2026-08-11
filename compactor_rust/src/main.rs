//! Entry point: parses CLI args + config, brings up the DuckDB engine,
//! Iceberg client, chosen compactor strategy, and the HTTP + Flight
//! servers. Replaces `main.cpp`.

mod api_server;
mod compactor_v3_2;
mod compactor_v4;
mod config;
mod flight_server;
mod iceberg_client;
mod partition;
mod query_engine;
mod util;

use clap::Parser;
use std::sync::Arc;

use config::AppConfig;
use iceberg_client::IcebergClient;
use query_engine::{QueryEngine, S3Config};

#[derive(Parser, Debug)]
#[command(name = "compactor")]
struct Args {
    /// Path to config.json
    #[arg(long, default_value = "config.json")]
    config: String,

    /// Compaction strategy: "v3.2" (also accepts "v3_2"/"v32") or "v4"
    #[arg(long, default_value = "v4")]
    strategy: String,

    /// Logical app key, used to namespace local storage under ./data/<app_key>
    #[arg(long, default_value = "default")]
    app_key: String,
}

#[derive(Clone)]
enum Strategy {
    V3_2(compactor_v3_2::CompactorV3_2),
    V4(compactor_v4::CompactorV4),
}

impl Strategy {
    fn start(&self) {
        match self {
            Strategy::V3_2(c) => c.start(),
            Strategy::V4(c) => c.start(),
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    let app_config = AppConfig::load(&args.config, &args.app_key)?;
    std::fs::create_dir_all(&app_config.storage_path)?;
    std::fs::create_dir_all("./tmp").ok();

    util::log(&format!(
        "[MAIN] Starting compactor: app_key={} strategy={}",
        app_config.app_key, args.strategy
    ));

    let cache_path = app_config
        .storage_path
        .join("explain_cache.json")
        .to_string_lossy()
        .to_string();
    let engine = QueryEngine::new(&app_config.query.memory_limit, &cache_path)?;

    engine.configure_s3(&S3Config {
        endpoint: app_config.iceberg.s3_endpoint.clone(),
        access_key: app_config.iceberg.s3_access_key.clone(),
        secret_key: app_config.iceberg.s3_secret_key.clone(),
        region: app_config.iceberg.s3_region.clone(),
    })?;

    let iceberg = Arc::new(IcebergClient::new(app_config.iceberg.clone()));

    let strategy = match args.strategy.as_str() {
        "v3.2" | "v3_2" | "v32" => Strategy::V3_2(compactor_v3_2::CompactorV3_2::new(
            app_config.clone(),
            engine.clone(),
            iceberg.clone(),
        )),
        "v4" => Strategy::V4(compactor_v4::CompactorV4::new(
            app_config.clone(),
            engine.clone(),
            iceberg.clone(),
        )),
        other => anyhow::bail!("Unknown strategy: {other} (expected \"v3.2\" or \"v4\")"),
    };
    strategy.start();

    let http_addr = std::net::SocketAddr::from(([0, 0, 0, 0], app_config.server.http_port));
    let flight_addr = std::net::SocketAddr::from(([0, 0, 0, 0], app_config.server.flight_port));

    // Only V3.2 has a meaningful query-time freshness rewrite (base/delta/
    // incoming file selection); V4 leaves this `None` and freshness is a
    // no-op, since generation selection there already fixes freshness.
    let freshness_rewriter: Option<api_server::FreshnessRewriter> = match &strategy {
        Strategy::V3_2(c) => {
            let c = c.clone();
            Some(Arc::new(move |sql: &str, freshness: &str| c.rewrite_for_freshness(sql, freshness)))
        }
        Strategy::V4(_) => None,
    };

    let api_state = api_server::ApiServerState {
        engine: engine.clone(),
        ndjson_batch_size: app_config.server.ndjson_batch_size,
        freshness_rewriter,
    };
    let router = api_server::router(api_state);

    let http_engine = engine.clone();
    let http_task = tokio::spawn(async move {
        util::log(&format!("[MAIN] HTTP server listening on {http_addr}"));
        let listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
        axum::serve(listener, router).await.unwrap();
        let _ = http_engine; // keep engine alive for the lifetime of this task
    });

    let flight_task = tokio::spawn(async move {
        if let Err(e) = flight_server::serve(engine, flight_addr).await {
            util::log(&format!("[MAIN] Flight server error: {e}"));
        }
    });

    tokio::select! {
        r = http_task => { r?; }
        r = flight_task => { r?; }
    }

    Ok(())
}
