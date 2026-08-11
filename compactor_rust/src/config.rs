//! Application configuration, loaded from a JSON config file.
//!
//! Mirrors the C++ `AppConfig` / `IcebergConfig` / `CompactionConfig` /
//! `QueryConfig` / `ServerConfig` structs, but with serde doing the parsing
//! work instead of hand-rolled `value()` lookups.

use serde::Deserialize;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize)]
pub struct IcebergConfig {
    #[serde(default = "default_catalog_uri")]
    pub catalog_uri: String,
    #[serde(default = "default_warehouse")]
    pub warehouse: String,
    #[serde(default = "default_warehouse")]
    pub catalog_name: String,
    #[serde(rename = "namespace", default = "default_namespace")]
    pub namespace: String,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default = "default_credentials")]
    pub credentials: String, // "user:password"

    #[serde(default = "default_s3_endpoint")]
    pub s3_endpoint: String,
    #[serde(default = "default_s3_region")]
    pub s3_region: String,
    #[serde(default = "default_s3_access_key")]
    pub s3_access_key: String,
    #[serde(default = "default_s3_secret_key")]
    pub s3_secret_key: String,
}

fn default_catalog_uri() -> String {
    "http://localhost:8181/api/catalog".to_string()
}
fn default_warehouse() -> String {
    "poc_catalog".to_string()
}
fn default_namespace() -> String {
    "default".to_string()
}
fn default_credentials() -> String {
    "root:changeme".to_string()
}
fn default_s3_endpoint() -> String {
    "http://localhost:9000".to_string()
}
fn default_s3_region() -> String {
    "us-east-1".to_string()
}
fn default_s3_access_key() -> String {
    "minioadmin".to_string()
}
fn default_s3_secret_key() -> String {
    "minioadmin".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompactionConfig {
    #[serde(default = "default_poll_interval")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_minor_interval")]
    pub minor_compaction_interval_secs: u64,
    #[serde(default = "default_major_interval")]
    pub major_compaction_interval_secs: u64,
    #[serde(default = "default_delete_threshold")]
    pub delete_threshold_ratio: f64,
    #[serde(default = "default_download_concurrency")]
    pub download_concurrency: usize,
}

fn default_poll_interval() -> u64 {
    30
}
fn default_minor_interval() -> u64 {
    300
}
fn default_major_interval() -> u64 {
    3600
}
fn default_delete_threshold() -> f64 {
    0.15
}
fn default_download_concurrency() -> usize {
    8
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: default_poll_interval(),
            minor_compaction_interval_secs: default_minor_interval(),
            major_compaction_interval_secs: default_major_interval(),
            delete_threshold_ratio: default_delete_threshold(),
            download_concurrency: default_download_concurrency(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueryConfig {
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,
    #[serde(default = "default_query_timeout")]
    pub query_timeout_secs: u64,
    #[serde(default = "default_memory_limit")]
    pub memory_limit: String,
}

fn default_max_concurrent_queries() -> usize {
    16
}
fn default_query_timeout() -> u64 {
    300
}
fn default_memory_limit() -> String {
    "4GB".to_string()
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            max_concurrent_queries: default_max_concurrent_queries(),
            query_timeout_secs: default_query_timeout(),
            memory_limit: default_memory_limit(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_http_port")]
    pub http_port: u16,
    #[serde(default = "default_flight_port")]
    pub flight_port: u16,
    #[serde(default = "default_ndjson_batch_size")]
    pub ndjson_batch_size: usize,
    #[serde(default = "default_arrow_batch_size")]
    pub arrow_batch_size: usize,
}

fn default_http_port() -> u16 {
    8080
}
fn default_flight_port() -> u16 {
    8815
}
fn default_ndjson_batch_size() -> usize {
    100
}
fn default_arrow_batch_size() -> usize {
    1024
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_port: default_http_port(),
            flight_port: default_flight_port(),
            ndjson_batch_size: default_ndjson_batch_size(),
            arrow_batch_size: default_arrow_batch_size(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct RawAppConfig {
    #[serde(default)]
    iceberg: Option<IcebergConfig>,
    #[serde(default)]
    compaction: Option<CompactionConfig>,
    #[serde(default)]
    query: Option<QueryConfig>,
    #[serde(default)]
    server: Option<ServerConfig>,
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub app_key: String,
    pub storage_path: PathBuf,
    pub iceberg: IcebergConfig,
    pub compaction: CompactionConfig,
    pub query: QueryConfig,
    pub server: ServerConfig,
}

impl AppConfig {
    pub fn load(config_path: &str, app_key: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(config_path)
            .map_err(|e| anyhow::anyhow!("Cannot open config file {config_path}: {e}"))?;
        let raw: RawAppConfig = serde_json::from_str(&text)?;

        Ok(AppConfig {
            app_key: app_key.to_string(),
            storage_path: PathBuf::from(format!("./data/{app_key}")),
            iceberg: raw.iceberg.ok_or_else(|| {
                anyhow::anyhow!("config.json missing required \"iceberg\" section")
            })?,
            compaction: raw.compaction.unwrap_or_default(),
            query: raw.query.unwrap_or_default(),
            server: raw.server.unwrap_or_default(),
        })
    }
}
