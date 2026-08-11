//! The four query-server run modes.
//!
//! All four answer the same SQL against the same tenant. They differ in
//! *where the data lives at query time* and *how long the process lives*,
//! and those two axes are what the tiers in SPEC §6 are actually made of.
//!
//! | Mode | Query surface | Lifetime | Polaris/S3 at query time |
//! |---|---|---|---|
//! | [`RunMode::OneshotLocalViews`] | views over local parquet | one query | never |
//! | [`RunMode::LocalViews`] | views over local parquet | always up | never |
//! | [`RunMode::LocalTables`] | DuckDB tables in RAM | always up | never |
//! | [`RunMode::OneshotS3`] | Iceberg tables via MinIO | one query | every query |
//!
//! ## Why one-shot local views is its own mode and not just "views, once"
//!
//! It is the mode the multi-tenant cost model rests on, so it is the one
//! specialized hardest:
//!
//! * **It never talks to Polaris.** Not at startup, not per query. A one-shot
//!   process that phoned the catalog would put a network round trip and an
//!   OAuth handshake in front of a query whose entire budget is a few
//!   seconds, and would make the query fail when the catalog is down even
//!   though every byte it needs is on local disk.
//! * **It takes a large memory limit (20GB by default).** A process that
//!   exits after one query has no reason to be frugal; the whole node budget
//!   is available to make that one query fast. This is SPEC §6's Premium
//!   posture applied to a process rather than a tenant.
//! * **It does not load `httpfs`.** Nothing it reads is remote, and skipping
//!   the extension removes an `INSTALL` that can reach out to the extension
//!   repository on a cold cache -- a startup-time network dependency in a
//!   mode whose selling point is having none.
//! * **It measures its own memory spike.** See `core::memory`. Without a
//!   per-query peak there is no way to answer "how many tenants fit on this
//!   box", which is the question the mode exists to make answerable.
//!
//! ## Why views and tables are separate always-up modes
//!
//! Measured (SPEC §6): tables are 35-50% faster given ~20GB, and *slower*
//! than views at 12GB because they spill. So this is not a strict ordering
//! where one mode dominates -- it depends on the memory a tenant is given,
//! which is exactly why the choice is exposed rather than inferred.

use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Result};

use crate::core::config::{Freshness, PerformanceTier, ServiceConfig, TenantQos};
use crate::core::layout::{table_select_sql, TenantLayout};
use crate::core::query_engine::{EngineOptions, QueryEngine};
use crate::core::util::log;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Mode 1: one query, local views, big memory, no external calls.
    OneshotLocalViews,
    /// Mode 2: always-up, views over local parquet.
    LocalViews,
    /// Mode 3: always-up, data loaded into DuckDB tables.
    LocalTables,
    /// Mode 4: one query, straight through to Iceberg on MinIO.
    OneshotS3,
}

impl RunMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            RunMode::OneshotLocalViews => "oneshot-local-views",
            RunMode::LocalViews => "local-views",
            RunMode::LocalTables => "local-tables",
            RunMode::OneshotS3 => "oneshot-s3",
        }
    }

    pub fn is_oneshot(&self) -> bool {
        matches!(self, RunMode::OneshotLocalViews | RunMode::OneshotS3)
    }

    /// Whether this mode reads anything outside the local filesystem.
    pub fn needs_remote(&self) -> bool {
        matches!(self, RunMode::OneshotS3)
    }

    /// Default memory limit for the mode, before any `--memory-limit`
    /// override or tier-derived value.
    ///
    /// One-shot local views defaults high (20GB) on purpose: it's a
    /// single-query process, so the budget is not shared with anything, and
    /// the measured Premium figure is where tables stop spilling. The
    /// always-up modes default to the tier instead, because they hold their
    /// footprint for hours next to other tenants' servers.
    pub fn default_memory_limit(&self, tier: PerformanceTier) -> String {
        match self {
            RunMode::OneshotLocalViews => "20GB".to_string(),
            RunMode::OneshotS3 => tier.memory_limit().to_string(),
            RunMode::LocalViews | RunMode::LocalTables => tier.memory_limit().to_string(),
        }
    }

    /// Engine options this mode needs.
    pub fn engine_options(&self, memory_limit: &str, temp_dir: &str) -> EngineOptions {
        match self {
            RunMode::OneshotLocalViews => EngineOptions {
                memory_limit: memory_limit.to_string(),
                // Let DuckDB use the whole box: a one-shot query is the only
                // thing running in this process, so capping threads at 4 (as
                // the monolith did) only makes it slower.
                threads: None,
                temp_directory: temp_dir.to_string(),
                // Local only, by definition of the mode.
                load_httpfs: false,
                load_avro: false,
                load_iceberg: false,
            },
            RunMode::LocalViews | RunMode::LocalTables => EngineOptions {
                memory_limit: memory_limit.to_string(),
                threads: None,
                temp_directory: temp_dir.to_string(),
                load_httpfs: false,
                load_avro: false,
                load_iceberg: false,
            },
            RunMode::OneshotS3 => EngineOptions {
                memory_limit: memory_limit.to_string(),
                threads: None,
                temp_directory: temp_dir.to_string(),
                load_httpfs: true,
                // Manifest reads go through the iceberg extension's own
                // scanner here, not our avro reads.
                load_avro: false,
                load_iceberg: true,
            },
        }
    }
}

impl FromStr for RunMode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().replace('_', "-").as_str() {
            "oneshot-local-views" | "oneshot-views" | "1" => Ok(RunMode::OneshotLocalViews),
            "local-views" | "views" | "2" => Ok(RunMode::LocalViews),
            "local-tables" | "tables" | "3" => Ok(RunMode::LocalTables),
            "oneshot-s3" | "s3" | "4" => Ok(RunMode::OneshotS3),
            other => Err(anyhow!(
                "unknown mode {other:?} - expected one of: \
                 oneshot-local-views (1), local-views (2), local-tables (3), oneshot-s3 (4)"
            )),
        }
    }
}

/// What a mode did at startup, reported so cold-start cost is visible rather
/// than folded into the first query's latency.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct PrepareReport {
    pub mode: String,
    pub tables_registered: Vec<String>,
    pub tables_skipped: Vec<String>,
    pub rows_loaded: i64,
    pub duration_ms: u128,
}

/// A prepared query surface: an engine plus whatever registration the mode
/// needed.
pub struct QuerySurface {
    pub engine: Arc<QueryEngine>,
    pub mode: RunMode,
    pub client: String,
    pub freshness: Freshness,
    pub report: PrepareReport,
    /// For `OneshotS3`: the schema prefix queries must be qualified with, or
    /// which `USE` was issued. Local modes leave this empty.
    pub catalog_schema: Option<String>,
}

/// How many times to rebuild the query surface when a concurrent compaction
/// invalidates it, and how long to wait between attempts.
///
/// There is an unavoidable gap between *scanning* the directory to decide which
/// file classes exist and *using* the resulting `read_parquet` list: a MAJOR
/// that lands in between can remove the `delta.parquet` the scan just saw
/// (having folded it into a new base), and DuckDB fails the whole call when one
/// glob in a list matches nothing.
///
/// This cannot be closed by scanning more carefully -- any check is stale the
/// moment it returns -- so it is closed by retrying, which works because the
/// filesystem converges immediately: the compaction that invalidated the scan
/// has already published its result, so the next scan sees a consistent state.
/// Measured with ~800 concurrent queries against ~970 partition rewrites
/// (`tests/concurrent_safety.py`), unretried preparation failed ~7% of the
/// time; the failures were transient, never wrong answers.
///
/// Three attempts over ~150ms, not more: a genuinely broken tenant (no data at
/// all) must still fail fast with its real error rather than hanging for a
/// second first.
const PREPARE_ATTEMPTS: u32 = 3;
const PREPARE_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

/// Build the query surface for `mode`.
///
/// Every mode's setup is here rather than spread across the binary so the
/// differences between them are readable side by side; they are subtle and
/// each one is a deliberate decision.
pub fn prepare(
    mode: RunMode,
    client: &str,
    service: &ServiceConfig,
    qos: &TenantQos,
    memory_limit_override: Option<&str>,
    freshness_override: Option<Freshness>,
) -> Result<QuerySurface> {
    let mut last_err = None;
    for attempt in 1..=PREPARE_ATTEMPTS {
        match prepare_once(mode, client, service, qos, memory_limit_override, freshness_override) {
            Ok(surface) => {
                if attempt > 1 {
                    log(&format!(
                        "[PREPARE] succeeded on attempt {attempt} (a concurrent compaction \
                         invalidated the earlier scan)"
                    ));
                }
                return Ok(surface);
            }
            Err(e) => {
                // Only retry a failure that a concurrent compaction could have
                // caused. A genuinely misconfigured tenant (wrong data root, no
                // data at all) must fail immediately with its real error rather
                // than after 150ms of pointless waiting.
                let retryable = attempt < PREPARE_ATTEMPTS
                    && crate::queryserver::exec::is_stale_surface_error(&e.to_string());
                last_err = Some(e);
                if !retryable {
                    break;
                }
                std::thread::sleep(PREPARE_RETRY_DELAY);
            }
        }
    }
    Err(last_err.expect("at least one attempt ran"))
}

fn prepare_once(
    mode: RunMode,
    client: &str,
    service: &ServiceConfig,
    qos: &TenantQos,
    memory_limit_override: Option<&str>,
    freshness_override: Option<Freshness>,
) -> Result<QuerySurface> {
    let start = Instant::now();
    let tier = qos.qos.performance_tier;
    let memory_limit = memory_limit_override
        .map(|s| s.to_string())
        .unwrap_or_else(|| mode.default_memory_limit(tier));
    let freshness = freshness_override.unwrap_or(qos.qos.freshness);

    let layout = TenantLayout::new(&service.data_root, client);
    if !mode.needs_remote() && !layout.root.is_dir() {
        // Failing here is much kinder than registering zero views and then
        // answering every query with "table users does not exist".
        return Err(anyhow!(
            "no local data for client {client:?} at {} - is the compactor running, \
             and is --data-root correct?",
            layout.root.display()
        ));
    }

    // The EXPLAIN cache is per tenant and lives with the tenant's data, so an
    // ephemeral server started for the 50th time still benefits from the
    // analysis the previous 49 paid for. One-shot modes especially: paying
    // EXPLAIN on a cold cache is a measurable fraction of a short query.
    let cache_path = if mode.needs_remote() {
        String::new()
    } else {
        layout
            .root
            .join(".explain_cache.json")
            .to_string_lossy()
            .to_string()
    };

    let temp_dir = std::env::temp_dir()
        .join(format!("compactorv2-{client}"))
        .to_string_lossy()
        .to_string();

    let engine = QueryEngine::with_options(&mode.engine_options(&memory_limit, &temp_dir), &cache_path)?;

    let mut report = PrepareReport {
        mode: mode.as_str().to_string(),
        ..Default::default()
    };
    let mut catalog_schema = None;

    match mode {
        RunMode::OneshotLocalViews | RunMode::LocalViews => {
            register_views(&engine, &layout, freshness, &mut report)?;
        }
        RunMode::LocalTables => {
            load_tables(&engine, &layout, freshness, &mut report)?;
        }
        RunMode::OneshotS3 => {
            let schema = attach_catalog(&engine, service, qos)?;
            catalog_schema = Some(schema);
        }
    }

    report.duration_ms = start.elapsed().as_millis();
    log(&format!(
        "[prepare-metrics] client={client} mode={} freshness={} memory_limit={memory_limit} \
         tables={} skipped={} rows={} duration_ms={}",
        mode.as_str(),
        freshness.as_str(),
        report.tables_registered.len(),
        report.tables_skipped.len(),
        report.rows_loaded,
        report.duration_ms
    ));

    Ok(QuerySurface {
        engine,
        mode,
        client: client.to_string(),
        freshness,
        report,
        catalog_schema,
    })
}

/// Modes 1 and 2: a view per table over the freshness-selected parquet files.
///
/// Views, not tables, means startup does no I/O beyond a directory scan --
/// the SPEC §2 "<300ms by registering views, not loading tables" claim. The
/// cost moves to the first query, which reads parquet lazily.
fn register_views(
    engine: &Arc<QueryEngine>,
    layout: &TenantLayout,
    freshness: Freshness,
    report: &mut PrepareReport,
) -> Result<()> {
    let tables = layout.discover_tables();
    if tables.is_empty() {
        return Err(anyhow!(
            "client {:?} has no table directories under {} - nothing to serve",
            layout.client,
            layout.root.display()
        ));
    }

    let mut first_error: Option<String> = None;
    for table in tables {
        let table_dir = layout.table_dir(&table);
        match table_select_sql(&table_dir, &table, freshness) {
            Some(select) => {
                let sql = format!("CREATE OR REPLACE VIEW {table} AS {select}");
                match engine.execute_statement(&sql) {
                    Ok(()) => report.tables_registered.push(table),
                    Err(e) => {
                        // One unreadable table must not take down the others:
                        // a tenant mid-first-sync legitimately has some
                        // tables ready and some not.
                        log(&format!("[VIEW] {table}: registration failed: {e}"));
                        // ...but the reason is kept, because `prepare`'s caller
                        // needs it to tell a transient
                        // concurrent-compaction failure (retryable) from a
                        // genuinely broken tenant (not). Swallowing it into a
                        // generic "no table could be registered" made every such
                        // failure look permanent, which defeated the retry.
                        if first_error.is_none() {
                            first_error = Some(e.to_string());
                        }
                        report.tables_skipped.push(table);
                    }
                }
            }
            None => {
                log(&format!(
                    "[VIEW] {table}: no readable parquet for freshness={} - skipped",
                    freshness.as_str()
                ));
                report.tables_skipped.push(table);
            }
        }
    }

    if report.tables_registered.is_empty() {
        if let Some(cause) = first_error {
            return Err(anyhow!(
                "no table could be registered for client {:?} (freshness={}): {cause}",
                layout.client,
                freshness.as_str()
            ));
        }
        return Err(anyhow!(
            "no table could be registered for client {:?} (freshness={}) - \
             the compactor has not produced a base.parquet yet",
            layout.client,
            freshness.as_str()
        ));
    }
    Ok(())
}

/// Mode 3: materialize each table into DuckDB's own storage.
///
/// This pays the full read cost up front (SPEC §6: ~8.5GB and a slow start
/// for hesabimstb) to buy 35-50% faster queries afterwards. Two things make
/// it worth its own mode rather than a flag on views:
///
/// * The deduplication and delete application happen once, at load, instead
///   of on every query. That is where most of the speedup comes from -- not
///   from DuckDB's storage format being faster than parquet.
/// * It only wins with enough memory. Under-provisioned, it spills to
///   `temp_directory` and loses to views, so the mode is a commitment to a
///   memory budget, which is precisely what a tier is.
fn load_tables(
    engine: &Arc<QueryEngine>,
    layout: &TenantLayout,
    freshness: Freshness,
    report: &mut PrepareReport,
) -> Result<()> {
    let tables = layout.discover_tables();
    if tables.is_empty() {
        return Err(anyhow!(
            "client {:?} has no table directories under {}",
            layout.client,
            layout.root.display()
        ));
    }

    for table in tables {
        let table_dir = layout.table_dir(&table);
        let Some(select) = table_select_sql(&table_dir, &table, freshness) else {
            report.tables_skipped.push(table);
            continue;
        };

        let load_start = Instant::now();
        let sql = format!("CREATE OR REPLACE TABLE {table} AS {select}");
        match engine.execute_statement(&sql) {
            Ok(()) => {
                let rows = engine
                    .execute_scalar_i64(&format!("SELECT count(*) FROM {table}"))
                    .unwrap_or(0);
                report.rows_loaded += rows;
                report.tables_registered.push(table.clone());
                log(&format!(
                    "[TABLE] {table}: {rows} rows in {}ms",
                    load_start.elapsed().as_millis()
                ));
                create_join_indexes(engine, &table);
            }
            Err(e) => {
                log(&format!("[TABLE] {table}: load failed: {e}"));
                report.tables_skipped.push(table);
            }
        }
    }

    if report.tables_registered.is_empty() {
        return Err(anyhow!(
            "no table could be loaded for client {:?}",
            layout.client
        ));
    }
    Ok(())
}

/// Index the columns the benchmark queries actually join on.
///
/// Only join keys, and only on tables where they exist. Indexing filter
/// columns was considered and rejected: DuckDB's zone maps already handle
/// range filters on a freshly written table, and every extra index is paid
/// for in load time and memory -- the two things this mode is already
/// spending most heavily.
fn create_join_indexes(engine: &Arc<QueryEngine>, table: &str) {
    let column = match table {
        "users" | "installations" => "user_id",
        _ => return,
    };
    let sql = format!("CREATE INDEX IF NOT EXISTS idx_{table}_{column} ON {table}({column})");
    if let Err(e) = engine.execute_statement(&sql) {
        // Not fatal: the column may not exist in this tenant's schema, and a
        // missing index costs speed, not correctness.
        log(&format!("[TABLE] {table}: index on {column} skipped: {e}"));
    }
}

/// Mode 4: attach the Iceberg REST catalog and query MinIO directly.
///
/// This is the *baseline*, not a tier: it is what the tenant's queries cost
/// with no compactor in the picture at all, paying full merge-on-read (every
/// equality-delete file probed against every surviving row). Keeping it in the
/// same binary, behind the same API, is what makes "is compaction worth it"
/// answerable with one query text and two `--mode` values instead of two
/// different tools whose numbers can't be compared.
fn attach_catalog(
    engine: &Arc<QueryEngine>,
    service: &ServiceConfig,
    qos: &TenantQos,
) -> Result<String> {
    let (client_id, client_secret) = service
        .iceberg
        .credentials
        .split_once(':')
        .ok_or_else(|| anyhow!("iceberg.credentials must be \"client_id:client_secret\""))?;

    engine.configure_s3(&crate::core::query_engine::S3Config {
        endpoint: service.iceberg.s3_endpoint.clone(),
        access_key: service.iceberg.s3_access_key.clone(),
        secret_key: service.iceberg.s3_secret_key.clone(),
        region: service.iceberg.s3_region.clone(),
    })?;

    engine.attach_iceberg_catalog(
        &service.iceberg.catalog_name,
        &service.iceberg.catalog_uri,
        client_id,
        client_secret,
        "tenant",
        &service.iceberg.s3_region,
    )?;

    let namespace = qos.namespace_or(&service.iceberg.namespace);
    // `USE` so unqualified table names in the incoming SQL resolve, which is
    // what makes the same query text work against modes 1-3 and 4 without
    // editing. Without it every benchmark query would need rewriting per
    // mode, and the comparison would stop being apples to apples.
    engine.execute_statement(&format!("USE tenant.{namespace};"))?;
    log(&format!("[S3] attached tenant.{namespace} via {}", service.iceberg.catalog_uri));
    Ok(format!("tenant.{namespace}"))
}

/// Directory used for DuckDB spill files, exposed so callers can report it.
pub fn temp_dir_for(client: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("compactorv2-{client}"))
}

/// True when the local data has changed since `since` (any `current` symlink
/// newer than the timestamp), used by always-up modes to decide whether a
/// reload is needed.
///
/// Symlink mtime, not file mtime, and `symlink_metadata` rather than
/// `metadata`: the symlink is what compaction actually swaps, and following
/// it would report the mtime of a base file that may be many versions old.
pub fn local_data_changed_since(layout: &TenantLayout, since: std::time::SystemTime) -> bool {
    for table in layout.discover_tables() {
        for pdir in layout.discover_partitions(&table) {
            if symlink_newer(&pdir.join("current"), since) {
                return true;
            }
        }
    }
    false
}

fn symlink_newer(path: &Path, since: std::time::SystemTime) -> bool {
    std::fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .map(|m| m > since)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_parsing_accepts_names_numbers_and_aliases() {
        assert_eq!(
            RunMode::from_str("oneshot-local-views").unwrap(),
            RunMode::OneshotLocalViews
        );
        assert_eq!(RunMode::from_str("1").unwrap(), RunMode::OneshotLocalViews);
        assert_eq!(RunMode::from_str("VIEWS").unwrap(), RunMode::LocalViews);
        assert_eq!(RunMode::from_str("local_tables").unwrap(), RunMode::LocalTables);
        assert_eq!(RunMode::from_str("s3").unwrap(), RunMode::OneshotS3);
        assert!(RunMode::from_str("fast").is_err());
    }

    #[test]
    fn oneshot_local_views_defaults_to_20gb_regardless_of_tier() {
        // The point of the mode: a single-query process gets the whole box,
        // so the tier does not throttle it.
        for tier in [
            PerformanceTier::Economy,
            PerformanceTier::Standard,
            PerformanceTier::Premium,
        ] {
            assert_eq!(
                RunMode::OneshotLocalViews.default_memory_limit(tier),
                "20GB"
            );
        }
        // Always-up modes do follow the tier, because they share the box.
        assert_eq!(
            RunMode::LocalViews.default_memory_limit(PerformanceTier::Economy),
            "4GB"
        );
        assert_eq!(
            RunMode::LocalTables.default_memory_limit(PerformanceTier::Premium),
            "20GB"
        );
    }

    #[test]
    fn only_s3_mode_needs_the_network() {
        assert!(!RunMode::OneshotLocalViews.needs_remote());
        assert!(!RunMode::LocalViews.needs_remote());
        assert!(!RunMode::LocalTables.needs_remote());
        assert!(RunMode::OneshotS3.needs_remote());
    }

    #[test]
    fn local_modes_do_not_load_remote_extensions() {
        // A local one-shot must not depend on the extension repository being
        // reachable at startup.
        let o = RunMode::OneshotLocalViews.engine_options("20GB", "/tmp/x");
        assert!(!o.load_httpfs && !o.load_iceberg && !o.load_avro);
        assert!(o.threads.is_none());

        let s3 = RunMode::OneshotS3.engine_options("12GB", "/tmp/x");
        assert!(s3.load_httpfs && s3.load_iceberg);
    }

    #[test]
    fn oneshot_flag_matches_the_two_oneshot_modes() {
        assert!(RunMode::OneshotLocalViews.is_oneshot());
        assert!(RunMode::OneshotS3.is_oneshot());
        assert!(!RunMode::LocalViews.is_oneshot());
        assert!(!RunMode::LocalTables.is_oneshot());
    }
}
