//! Configuration for the split compactorV2 services.
//!
//! Two levels, deliberately separated because they change on different
//! schedules and are owned by different people:
//!
//! * [`ServiceConfig`] -- infrastructure (catalog URI, S3 credentials, data
//!   root, ports). One file per deployment, edited by whoever runs the
//!   service. This is the same shape as the monolith's `config.json`, so an
//!   existing `compactor/config.json` can be reused verbatim.
//! * [`TenantQos`] -- per-client policy (freshness, compaction cadence,
//!   priority, performance tier). One file per tenant, living *with the
//!   tenant's data* at `<data_root>/<client>/.qos_config.json`, so adding a
//!   client is a directory + a file and needs no service restart.
//!
//! SPEC.md §1 writes the QoS example as YAML. It's JSON here, for one
//! reason: the compactor *writes* this file back (defaults are
//! materialized on first sight of a tenant, and `PUT /qos/{client}`
//! rewrites it), and round-tripping YAML while preserving comments needs a
//! whole extra dependency. Field names and semantics are unchanged.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

// ---------------------------------------------------------------------------
// Service-level (infrastructure) config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct IcebergConfig {
    #[serde(default = "default_catalog_uri")]
    pub catalog_uri: String,
    #[serde(default = "default_warehouse")]
    pub warehouse: String,
    #[serde(default = "default_warehouse")]
    pub catalog_name: String,
    /// Default namespace, used only as a fallback when a tenant's QoS file
    /// doesn't name one. In multi-tenant operation the namespace *is* the
    /// client name (`hesabimstb`), which is why this is not per-tenant
    /// config in practice -- see `TenantQos::namespace`.
    #[serde(rename = "namespace", default = "default_namespace")]
    pub namespace: String,
    /// Default table set for a tenant whose QoS file doesn't list its own.
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default = "default_credentials")]
    pub credentials: String, // "client_id:client_secret"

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

/// Compactor-service defaults. Per-tenant QoS overrides the two intervals;
/// everything else here is global because it describes the machine, not the
/// client.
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
    /// How many tenants may be compacted at the same time. The compactor is
    /// one process serving 100s of clients (SPEC §1), so without this a
    /// burst of newly-registered tenants would try to sync all of them at
    /// once and thrash both disk and the catalog.
    #[serde(default = "default_tenant_concurrency")]
    pub tenant_concurrency: usize,
    /// How often the registry rescans `data_root` for tenant directories
    /// that appeared without going through the API.
    #[serde(default = "default_registry_rescan")]
    pub registry_rescan_secs: u64,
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
fn default_tenant_concurrency() -> usize {
    2
}
fn default_registry_rescan() -> u64 {
    60
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: default_poll_interval(),
            minor_compaction_interval_secs: default_minor_interval(),
            major_compaction_interval_secs: default_major_interval(),
            delete_threshold_ratio: default_delete_threshold(),
            download_concurrency: default_download_concurrency(),
            tenant_concurrency: default_tenant_concurrency(),
            registry_rescan_secs: default_registry_rescan(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueryConfig {
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,
    #[serde(default = "default_query_timeout")]
    pub query_timeout_secs: u64,
    /// DuckDB `memory_limit` for the *compactor's* own engine. The query
    /// server does not read this: its limit is chosen by run mode and
    /// `--memory-limit` (one-shot modes intentionally take a big slice,
    /// SPEC §6's Premium tier), so a single number here would conflate two
    /// unrelated budgets.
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
    /// Admin/control port for the compactor service (SPEC §1's API). Kept
    /// distinct from `http_port` because that one is the *query* surface and
    /// belongs to the query server; running both services from one config
    /// file with one port would collide.
    #[serde(default = "default_admin_port")]
    pub admin_port: u16,
}

fn default_http_port() -> u16 {
    8888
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
fn default_admin_port() -> u16 {
    8890
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_port: default_http_port(),
            flight_port: default_flight_port(),
            ndjson_batch_size: default_ndjson_batch_size(),
            arrow_batch_size: default_arrow_batch_size(),
            admin_port: default_admin_port(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct RawServiceConfig {
    #[serde(default)]
    iceberg: Option<IcebergConfig>,
    #[serde(default)]
    compaction: Option<CompactionConfig>,
    #[serde(default)]
    query: Option<QueryConfig>,
    #[serde(default)]
    server: Option<ServerConfig>,
    #[serde(default)]
    data_root: Option<String>,
}

/// Everything both binaries need from the config file. Reusable as-is with
/// `compactor/config.json`: every added field has a default, and the
/// monolith's fields are read with the same names.
#[derive(Debug, Clone)]
pub struct ServiceConfig {
    /// Root of the per-tenant directory tree (SPEC §1's `/data/`).
    pub data_root: PathBuf,
    pub iceberg: IcebergConfig,
    pub compaction: CompactionConfig,
    pub query: QueryConfig,
    pub server: ServerConfig,
}

impl ServiceConfig {
    pub fn load(config_path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(config_path)
            .map_err(|e| anyhow::anyhow!("Cannot open config file {config_path}: {e}"))?;
        let raw: RawServiceConfig = serde_json::from_str(&text)
            .map_err(|e| anyhow::anyhow!("Cannot parse {config_path}: {e}"))?;

        Ok(ServiceConfig {
            data_root: PathBuf::from(raw.data_root.unwrap_or_else(|| "./data".to_string())),
            iceberg: raw
                .iceberg
                .ok_or_else(|| anyhow::anyhow!("config missing required \"iceberg\" section"))?,
            compaction: raw.compaction.unwrap_or_default(),
            query: raw.query.unwrap_or_default(),
            server: raw.server.unwrap_or_default(),
        })
    }

    /// Load, then apply a `--data-root` CLI override if one was given.
    pub fn load_with_root(config_path: &str, data_root: Option<&str>) -> anyhow::Result<Self> {
        let mut cfg = Self::load(config_path)?;
        if let Some(root) = data_root {
            cfg.data_root = PathBuf::from(root);
        }
        Ok(cfg)
    }
}

// ---------------------------------------------------------------------------
// Per-tenant QoS
// ---------------------------------------------------------------------------

/// Freshness level (SPEC §5). Determines which files a query reads, which
/// is the only thing that makes this a *data* decision rather than a
/// scheduling one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum Freshness {
    /// `base.parquet` only. No delta, no incoming: the cheapest read, and
    /// the only one that never has to touch a file the compactor might be
    /// rewriting.
    Low,
    /// `base + delta`. The default.
    #[default]
    Normal,
    /// `base + delta + incoming/*`: includes files synced from Iceberg but
    /// not yet folded into a delta by a MINOR pass.
    High,
}


impl Freshness {
    pub fn as_str(&self) -> &'static str {
        match self {
            Freshness::Low => "low",
            Freshness::Normal => "normal",
            Freshness::High => "high",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "low" => Some(Freshness::Low),
            "normal" | "" => Some(Freshness::Normal),
            "high" => Some(Freshness::High),
            _ => None,
        }
    }
}

/// Performance tier (SPEC §6). This is *advisory* metadata that the query
/// server reads to pick its own defaults: it maps to a run mode and a
/// memory limit, and nothing else in the system branches on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum PerformanceTier {
    /// DuckDB tables, 20GB+. 2-3s queries, ~8.5GB resident.
    Premium,
    /// Views over parquet, 8-12GB. 4-5s queries, ~5GB resident.
    #[default]
    Standard,
    /// Views over parquet, 4GB. 8-10s queries.
    Economy,
}


impl PerformanceTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            PerformanceTier::Premium => "premium",
            PerformanceTier::Standard => "standard",
            PerformanceTier::Economy => "economy",
        }
    }

    /// The memory limit this tier implies, per SPEC §6's benchmark table.
    /// Premium's 20GB is the measured point where V4 tables stop spilling
    /// (at 12GB they spilled and lost to views), so this is an observed
    /// number, not a round one.
    pub fn memory_limit(&self) -> &'static str {
        match self {
            PerformanceTier::Premium => "20GB",
            PerformanceTier::Standard => "12GB",
            PerformanceTier::Economy => "4GB",
        }
    }
}

/// Compaction scheduling priority. Used to order tenants when more want
/// work than `tenant_concurrency` allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum Priority {
    Low,
    #[default]
    Normal,
    High,
}


impl Priority {
    pub fn as_str(&self) -> &'static str {
        match self {
            Priority::Low => "low",
            Priority::Normal => "normal",
            Priority::High => "high",
        }
    }
}

/// Expected query arrival pattern (SPEC §1). Recorded for the pre-warming
/// work in SPEC §7; the compactor does not act on it yet, and saying so
/// here is better than implying it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum QuerySchedule {
    #[default]
    Burst,
    Periodic,
    Continuous,
}


#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Qos {
    #[serde(default)]
    pub freshness: Freshness,
    #[serde(default = "default_major_interval_str")]
    pub major_compaction_interval: String,
    #[serde(default = "default_minor_interval_str")]
    pub minor_compaction_interval: String,
    /// Force a MAJOR once this many files are sitting in `incoming/`,
    /// regardless of the interval. Protects against a tenant whose write
    /// rate outruns its schedule.
    #[serde(default = "default_max_incoming_files")]
    pub max_incoming_files: usize,
    #[serde(default)]
    pub priority: Priority,
    #[serde(default)]
    pub performance_tier: PerformanceTier,
    #[serde(default)]
    pub query_schedule: QuerySchedule,
    /// `[start_hour, end_hour]`, local time. Recorded only; see
    /// [`QuerySchedule`].
    #[serde(default)]
    pub peak_hours: Vec<u32>,
    /// Columns this tenant filters on most. Recorded only, for SPEC §7's
    /// pre-sorting work.
    #[serde(default)]
    pub common_filters: Vec<String>,
}

fn default_major_interval_str() -> String {
    "1h".to_string()
}
fn default_minor_interval_str() -> String {
    "5m".to_string()
}
fn default_max_incoming_files() -> usize {
    100
}

impl Default for Qos {
    fn default() -> Self {
        Self {
            freshness: Freshness::default(),
            major_compaction_interval: default_major_interval_str(),
            minor_compaction_interval: default_minor_interval_str(),
            max_incoming_files: default_max_incoming_files(),
            priority: Priority::default(),
            performance_tier: PerformanceTier::default(),
            query_schedule: QuerySchedule::default(),
            peak_hours: Vec::new(),
            common_filters: Vec::new(),
        }
    }
}

/// A tenant's full QoS document, as stored at
/// `<data_root>/<client>/.qos_config.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantQos {
    pub client: String,
    /// Iceberg namespace for this tenant. Defaults to the client name,
    /// which is how the PoC is laid out (`hesabimstb` is both).
    #[serde(default)]
    pub namespace: Option<String>,
    /// Tables to sync. Empty means "fall back to the service default".
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub qos: Qos,
}

impl TenantQos {
    pub fn new(client: &str) -> Self {
        Self {
            client: client.to_string(),
            namespace: None,
            tables: Vec::new(),
            qos: Qos::default(),
        }
    }

    pub fn namespace_or(&self, fallback: &str) -> String {
        match &self.namespace {
            Some(ns) if !ns.is_empty() => ns.clone(),
            // The client name is the namespace in the PoC layout; falling
            // back to it before the service default is what makes a tenant
            // work with a zero-field QoS file.
            _ => {
                if self.client.is_empty() {
                    fallback.to_string()
                } else {
                    self.client.clone()
                }
            }
        }
    }

    pub fn tables_or(&self, fallback: &[String]) -> Vec<String> {
        if self.tables.is_empty() {
            fallback.to_vec()
        } else {
            self.tables.clone()
        }
    }

    pub fn minor_interval(&self) -> std::time::Duration {
        parse_duration(&self.qos.minor_compaction_interval)
            .unwrap_or_else(|| std::time::Duration::from_secs(300))
    }

    pub fn major_interval(&self) -> std::time::Duration {
        parse_duration(&self.qos.major_compaction_interval)
            .unwrap_or_else(|| std::time::Duration::from_secs(3600))
    }

    /// Read a tenant's QoS file, or return defaults if it doesn't exist.
    ///
    /// A malformed file is deliberately NOT silently defaulted: a typo in a
    /// tenant's policy that quietly reverts it to `normal`/`standard` is the
    /// kind of failure nobody notices until an SLA review, so it's returned
    /// as an error for the caller to log loudly.
    pub fn load(path: &Path, client: &str) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::new(client));
        }
        let text = std::fs::read_to_string(path)?;
        let mut qos: TenantQos = serde_json::from_str(&text)
            .map_err(|e| anyhow::anyhow!("malformed QoS file {}: {e}", path.display()))?;
        if qos.client.is_empty() {
            qos.client = client.to_string();
        }
        Ok(qos)
    }

    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Write-then-rename: a query server may be reading this file at any
        // moment, and a torn read would surface as "malformed QoS".
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

/// Parse `"5m"` / `"1h"` / `"30s"` / `"90"` (bare = seconds) into a
/// `Duration`. Returns `None` on anything else, so the caller decides the
/// fallback rather than silently getting zero (a zero interval would busy-
/// loop a compaction thread).
pub fn parse_duration(s: &str) -> Option<std::time::Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let (num, mult) = match s.chars().last().unwrap() {
        's' => (&s[..s.len() - 1], 1),
        'm' => (&s[..s.len() - 1], 60),
        'h' => (&s[..s.len() - 1], 3600),
        'd' => (&s[..s.len() - 1], 86400),
        c if c.is_ascii_digit() => (s, 1),
        _ => return None,
    };
    let value: u64 = num.trim().parse().ok()?;
    if value == 0 {
        return None;
    }
    Some(std::time::Duration::from_secs(value * mult))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("30s").unwrap().as_secs(), 30);
        assert_eq!(parse_duration("5m").unwrap().as_secs(), 300);
        assert_eq!(parse_duration("1h").unwrap().as_secs(), 3600);
        assert_eq!(parse_duration("2d").unwrap().as_secs(), 172800);
        assert_eq!(parse_duration("90").unwrap().as_secs(), 90);
        assert!(parse_duration("").is_none());
        assert!(parse_duration("soon").is_none());
        // Zero must not parse: it would busy-loop the scheduler.
        assert!(parse_duration("0s").is_none());
    }

    #[test]
    fn freshness_parse() {
        assert_eq!(Freshness::parse("HIGH"), Some(Freshness::High));
        assert_eq!(Freshness::parse(""), Some(Freshness::Normal));
        assert_eq!(Freshness::parse("fresh"), None);
    }

    #[test]
    fn tenant_defaults_are_usable_with_no_file() {
        let q = TenantQos::new("hesabimstb");
        assert_eq!(q.namespace_or("default"), "hesabimstb");
        assert_eq!(q.minor_interval().as_secs(), 300);
        assert_eq!(q.major_interval().as_secs(), 3600);
        assert_eq!(q.qos.performance_tier, PerformanceTier::Standard);
    }

    #[test]
    fn qos_file_roundtrip() {
        let dir = std::env::temp_dir().join(format!("cv2-qos-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".qos_config.json");
        let mut q = TenantQos::new("acme");
        q.qos.performance_tier = PerformanceTier::Premium;
        q.qos.freshness = Freshness::High;
        q.save(&path).unwrap();
        let back = TenantQos::load(&path, "acme").unwrap();
        assert_eq!(back.qos.performance_tier, PerformanceTier::Premium);
        assert_eq!(back.qos.freshness, Freshness::High);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn malformed_qos_is_an_error_not_a_default() {
        let dir = std::env::temp_dir().join(format!("cv2-qos-bad-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".qos_config.json");
        std::fs::write(&path, "{ this is not json").unwrap();
        assert!(TenantQos::load(&path, "acme").is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
