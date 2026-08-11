//! One tenant's compaction worker: SYNC -> MINOR -> MAJOR over that
//! tenant's directory tree.
//!
//! This is the compaction half of the monolith, with the query-serving half
//! removed. The phase logic is the V3.2 lineage (versioned `base`/`delta`
//! directories published by a `current` symlink), because that is the layout
//! SPEC §1 specifies and the one the query server's view modes read.
//!
//! ## What changed in the split, and why
//!
//! * **No views are registered.** The monolith's compactor created DuckDB
//!   views as a side effect of compacting, which is what tied the two
//!   responsibilities together in the first place. Here the compactor's
//!   DuckDB connection is a *tool for rewriting parquet* and nothing queries
//!   through it.
//! * **The engine is shared across tenants, not per tenant.** 100s of
//!   tenants (SPEC §1) cannot each hold a DuckDB instance with its own buffer
//!   manager. Since every statement is a `COPY ... TO` against absolute
//!   paths, there is no per-tenant state in the connection to keep separate.
//! * **Compaction is scoped per partition and committed by symlink swap.**
//!   Unchanged from the monolith, and load-bearing for the split: a query
//!   server reading `current/base.parquet` never observes a partially written
//!   version, because the new version is fully built in its own directory
//!   before the symlink moves.
//!
//! ## The one ordering rule that matters
//!
//! Archiving must happen *after* the symlink switch, never before. A query
//! server that globs `current/` mid-compaction has to find a complete set of
//! files at all times; moving the inputs to `archived/` first would leave a
//! window where the old version references files that are gone.

use anyhow::Result;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::core::config::{ServiceConfig, TenantQos};
use crate::core::iceberg_client::IcebergClient;
use crate::core::layout::{count_parquet, list_parquet, TenantLayout};
use crate::core::partition::{
    download_file, file_exists_locally, get_new_files_from_iceberg, PartitionBase,
};
use crate::core::query_engine::QueryEngine;
use crate::core::state::CompactorState;
use crate::core::util::{format_version, log, now_str};

/// How long a superseded version directory is kept after `current` stops
/// pointing at it.
///
/// Sized against the query it has to outlive, not picked round: the slowest
/// query measured on the real tenant is ~10s (a 76M x 77M targeting join
/// through S3 took 10.1s), and a one-shot server adds a ~100ms glob before it.
/// 5 minutes is ~30x that, which covers a query an order of magnitude slower
/// than anything observed while still reclaiming disk on a timescale far below
/// the hourly MAJOR cadence.
///
/// The cost of the delay is bounded and predictable: at most one extra copy of
/// a partition per MAJOR within the window. The cost of *not* delaying was
/// measured at 120 failed queries in 794 (see `retire_old_versions`).
const READER_GRACE: Duration = Duration::from_secs(300);

/// A snapshot of one tenant's status, for `GET /status/{client}`.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct TenantStatus {
    pub client: String,
    pub namespace: String,
    pub tables: Vec<String>,
    pub freshness: String,
    pub performance_tier: String,
    pub priority: String,
    pub sync_count: u64,
    pub minor_count: u64,
    pub major_count: u64,
    pub last_sync_unix: u64,
    pub last_minor_unix: u64,
    pub last_major_unix: u64,
    pub incoming_files: usize,
    pub partitions: usize,
    pub bytes_local: u64,
    pub busy: bool,
    pub last_error: Option<String>,
}

pub struct TenantWorker {
    pub client: String,
    layout: TenantLayout,
    service: ServiceConfig,
    qos: Mutex<TenantQos>,
    engine: Arc<QueryEngine>,
    iceberg: Arc<IcebergClient>,
    state: Mutex<CompactorState>,
    /// Held for the duration of any phase. Guarantees a tenant never has two
    /// passes running at once, which would race on the same version
    /// directories: an API-triggered `POST /compact` arriving mid-schedule is
    /// exactly how that happens in practice.
    phase_lock: tokio::sync::Mutex<()>,
    busy: std::sync::atomic::AtomicBool,
    last_error: Mutex<Option<String>>,
    minor_counter: AtomicU64,
    major_counter: AtomicU64,
}

impl TenantWorker {
    pub fn new(
        client: &str,
        service: ServiceConfig,
        qos: TenantQos,
        engine: Arc<QueryEngine>,
        iceberg: Arc<IcebergClient>,
    ) -> Self {
        let layout = TenantLayout::new(&service.data_root, client);
        let state = CompactorState::load(&layout.state_file());
        Self {
            client: client.to_string(),
            layout,
            service,
            qos: Mutex::new(qos),
            engine,
            iceberg,
            state: Mutex::new(state),
            phase_lock: tokio::sync::Mutex::new(()),
            busy: std::sync::atomic::AtomicBool::new(false),
            last_error: Mutex::new(None),
            minor_counter: AtomicU64::new(0),
            major_counter: AtomicU64::new(0),
        }
    }

    pub fn qos(&self) -> TenantQos {
        self.qos.lock().unwrap().clone()
    }

    pub fn set_qos(&self, qos: TenantQos) -> Result<()> {
        qos.save(&self.layout.qos_file())?;
        *self.qos.lock().unwrap() = qos;
        Ok(())
    }

    fn namespace(&self) -> String {
        self.qos
            .lock()
            .unwrap()
            .namespace_or(&self.service.iceberg.namespace)
    }

    fn tables(&self) -> Vec<String> {
        self.qos.lock().unwrap().tables_or(&self.service.iceberg.tables)
    }

    fn save_state(&self) {
        let state = self.state.lock().unwrap();
        if let Err(e) = state.save(&self.layout.state_file()) {
            log(&format!("[STATE] {}: save failed: {e}", self.client));
        }
    }

    fn record_error(&self, phase: &str, msg: &str) {
        log(&format!("[{phase}] {}: ERROR {msg}", self.client));
        *self.last_error.lock().unwrap() = Some(format!("{phase}: {msg}"));
    }

    pub fn status(&self) -> TenantStatus {
        let qos = self.qos.lock().unwrap().clone();
        let state = self.state.lock().unwrap();
        let tables = self.layout.discover_tables();

        let mut incoming_files = 0;
        let mut partitions = 0;
        let mut bytes_local = 0u64;
        for table in &tables {
            for pdir in self.layout.discover_partitions(table) {
                partitions += 1;
                incoming_files += count_parquet(&pdir.join("incoming"));
                bytes_local += dir_size(&pdir);
            }
        }

        TenantStatus {
            client: self.client.clone(),
            namespace: qos.namespace_or(&self.service.iceberg.namespace),
            tables,
            freshness: qos.qos.freshness.as_str().to_string(),
            performance_tier: qos.qos.performance_tier.as_str().to_string(),
            priority: qos.qos.priority.as_str().to_string(),
            sync_count: state.sync_count,
            minor_count: state.minor_count,
            major_count: state.major_count,
            last_sync_unix: state.last_sync_unix,
            last_minor_unix: state.last_minor_unix,
            last_major_unix: state.last_major_unix,
            incoming_files,
            partitions,
            bytes_local,
            busy: self.busy.load(Ordering::Relaxed),
            last_error: self.last_error.lock().unwrap().clone(),
        }
    }

    // -----------------------------------------------------------------
    // SYNC
    // -----------------------------------------------------------------

    /// Pull any data/delete files in the tenant's current Iceberg snapshots
    /// that aren't already local, into `incoming/` and `incoming_deletes/`.
    pub async fn run_sync(&self) -> Result<SyncReport> {
        let _guard = self.phase_lock.lock().await;
        self.busy.store(true, Ordering::Relaxed);
        let result = self.run_sync_inner().await;
        self.busy.store(false, Ordering::Relaxed);
        if let Err(e) = &result {
            self.record_error("SYNC", &e.to_string());
        }
        result
    }

    async fn run_sync_inner(&self) -> Result<SyncReport> {
        let start = Instant::now();
        let namespace = self.namespace();
        let tables = self.tables();
        let mut report = SyncReport::default();

        log(&format!(
            "[SYNC] {} {}: {} tables (namespace={namespace})",
            now_str(),
            self.client,
            tables.len()
        ));

        self.iceberg.ensure_valid_token().await.ok();

        for table in &tables {
            // Partition key comes from the Iceberg partition spec. It is
            // cached in state because it never changes for a live table, and
            // re-deriving it per sync costs a catalog round trip that mostly
            // returns the same string.
            let cached_key = self
                .state
                .lock()
                .unwrap()
                .tables
                .get(table)
                .map(|t| t.partition_key.clone())
                .unwrap_or_default();

            let partition_key = if cached_key.is_empty() {
                match self.discover_partition_key(&namespace, table).await {
                    Some(k) => {
                        self.state.lock().unwrap().table_mut(table).partition_key = k.clone();
                        k
                    }
                    None => {
                        // An unpartitioned table still needs a directory to
                        // live in; `part=default` keeps the layout uniform so
                        // the query server's globs don't need a special case.
                        log(&format!(
                            "[SYNC] {}/{table}: no partition spec, using part=default",
                            self.client
                        ));
                        "part".to_string()
                    }
                }
            } else {
                cached_key
            };

            let (mut last_snapshot, synced) = {
                let mut state = self.state.lock().unwrap();
                let t = state.table_mut(table);
                (t.last_synced_snapshot, t.synced_files.clone())
            };

            let found = get_new_files_from_iceberg(
                &self.engine,
                &self.iceberg,
                &namespace,
                table,
                &mut last_snapshot,
                &synced,
            )
            .await;

            self.state.lock().unwrap().table_mut(table).last_synced_snapshot = last_snapshot;

            let mut all: Vec<(String, bool)> = Vec::new();
            all.extend(found.data_files.into_iter().map(|f| (f, false)));
            all.extend(found.delete_files.into_iter().map(|f| (f, true)));
            if all.is_empty() {
                continue;
            }

            for (s3_path, is_delete) in all {
                let partition_value = extract_partition_value(&s3_path, &partition_key);
                let pdir = self
                    .layout
                    .partition_dir(table, &partition_key, &partition_value);
                std::fs::create_dir_all(pdir.join("incoming"))?;
                std::fs::create_dir_all(pdir.join("incoming_deletes"))?;

                let filename = match Path::new(&s3_path).file_name().and_then(|f| f.to_str()) {
                    Some(f) => f.to_string(),
                    None => continue,
                };

                if file_exists_locally(&pdir, &filename, is_delete) {
                    self.state
                        .lock()
                        .unwrap()
                        .table_mut(table)
                        .synced_files
                        .insert(s3_path);
                    report.already_local += 1;
                    continue;
                }

                let local = if is_delete {
                    pdir.join("incoming_deletes").join(&filename)
                } else {
                    pdir.join("incoming").join(&filename)
                };

                match download_file(&self.engine, &s3_path, &local) {
                    Ok(()) => {
                        let size = std::fs::metadata(&local).map(|m| m.len()).unwrap_or(0);
                        report.files_downloaded += 1;
                        report.bytes_downloaded += size;
                        self.state
                            .lock()
                            .unwrap()
                            .table_mut(table)
                            .synced_files
                            .insert(s3_path);
                    }
                    Err(e) => {
                        report.errors += 1;
                        log(&format!(
                            "[SYNC] {}/{table}: {filename} failed: {e}",
                            self.client
                        ));
                    }
                }
            }
        }

        {
            let mut state = self.state.lock().unwrap();
            state.sync_count += 1;
            state.last_sync_unix = unix_now();
        }
        self.save_state();

        report.duration_ms = start.elapsed().as_millis();
        log(&format!(
            "[sync-metrics] client={} files={} bytes={} already_local={} errors={} duration_ms={}",
            self.client,
            report.files_downloaded,
            report.bytes_downloaded,
            report.already_local,
            report.errors,
            report.duration_ms
        ));
        Ok(report)
    }

    async fn discover_partition_key(&self, namespace: &str, table: &str) -> Option<String> {
        let json = self.iceberg.load_table(namespace, table).await.ok()?;
        let metadata = json.get("metadata")?;
        let spec_id = metadata
            .get("default-spec-id")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let specs = metadata.get("partition-specs")?.as_array()?;
        // Match the *default* spec rather than the first one. A table that
        // has ever been re-partitioned carries several, and taking specs[0]
        // (as the monolith did) can pick a retired spec whose field name no
        // longer appears in any current file path -- which silently sends
        // every file to `part=default`.
        let spec = specs
            .iter()
            .find(|s| s.get("spec-id").and_then(|v| v.as_i64()) == Some(spec_id))
            .or_else(|| specs.first())?;
        let field = spec.get("fields")?.as_array()?.first()?;
        let name = field.get("name")?.as_str()?;
        if name.is_empty() {
            return None;
        }
        Some(name.to_string())
    }

    // -----------------------------------------------------------------
    // MINOR
    // -----------------------------------------------------------------

    /// Fold `incoming/` into a new minor version's `delta.parquet`, and
    /// `incoming_deletes/` into its `deletes.parquet`.
    ///
    /// Cheap relative to MAJOR because `base.parquet` is never rewritten: it
    /// is symlinked forward into the new version directory. That symlink is
    /// why MINOR can run every few minutes on a multi-GB partition.
    pub async fn run_minor(&self) -> Result<CompactReport> {
        let _guard = self.phase_lock.lock().await;
        self.busy.store(true, Ordering::Relaxed);
        let result = self.run_minor_inner();
        self.busy.store(false, Ordering::Relaxed);
        if let Err(e) = &result {
            self.record_error("MINOR", &e.to_string());
        }
        result
    }

    fn run_minor_inner(&self) -> Result<CompactReport> {
        let count = self.minor_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let start = Instant::now();
        let mut report = CompactReport::default();

        for table in self.layout.discover_tables() {
            for pdir in self.layout.discover_partitions(&table) {
                let incoming = list_parquet(&pdir.join("incoming"));
                let incoming_deletes = list_parquet(&pdir.join("incoming_deletes"));
                if incoming.is_empty() && incoming_deletes.is_empty() {
                    continue;
                }

                let mut partition = PartitionBase::new(partition_value_of(&pdir), pdir.clone());
                partition.init_version();

                // A partition that has never had a MAJOR has no base to
                // symlink forward. Building a delta against a nonexistent
                // base would produce a version the query server reads as
                // delta-only, which is correct but wasteful; promote it to a
                // base instead, which is what a first pass should do.
                if !partition.current_dir().join("base.parquet").exists() {
                    match self.build_initial_base(&table, &mut partition, &incoming) {
                        Ok(true) => {
                            report.partitions += 1;
                            report.files_merged += incoming.len();
                            continue;
                        }
                        Ok(false) => {}
                        Err(e) => {
                            log(&format!(
                                "[MINOR-{count}] {}/{table}/{}: initial base failed: {e}",
                                self.client,
                                partition.partition_value
                            ));
                            report.errors += 1;
                            continue;
                        }
                    }
                }

                match self.minor_partition(&table, &mut partition, &incoming, &incoming_deletes) {
                    Ok(merged) => {
                        report.partitions += 1;
                        report.files_merged += merged;
                    }
                    Err(e) => {
                        report.errors += 1;
                        log(&format!(
                            "[MINOR-{count}] {}/{table}/{}: {e}",
                            self.client, partition.partition_value
                        ));
                    }
                }
            }
        }

        {
            let mut state = self.state.lock().unwrap();
            state.minor_count += 1;
            state.last_minor_unix = unix_now();
        }
        self.save_state();

        report.duration_ms = start.elapsed().as_millis();
        if report.partitions > 0 || report.errors > 0 {
            log(&format!(
                "[compact-metrics] event=minor client={} partitions={} files_merged={} errors={} duration_ms={}",
                self.client, report.partitions, report.files_merged, report.errors, report.duration_ms
            ));
        }
        Ok(report)
    }

    /// First-ever compaction of a partition: turn `incoming/*` straight into
    /// `base.parquet` of a new major version. Returns false if there was
    /// nothing to do.
    fn build_initial_base(
        &self,
        table: &str,
        partition: &mut PartitionBase,
        incoming: &[PathBuf],
    ) -> Result<bool> {
        if incoming.is_empty() {
            return Ok(false);
        }
        let new_major = partition.major_version.max(1);
        let version_dir = partition.version_dir(new_major, 0);
        std::fs::create_dir_all(&version_dir)?;

        let base = version_dir.join("base.parquet");
        let tmp = version_dir.join(".base_tmp.parquet");
        let files: Vec<String> = incoming.iter().map(|f| format!("'{}'", f.display())).collect();
        let sql = format!(
            "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' \
             (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
            files.join(", "),
            tmp.display()
        );

        if let Err(e) = self.engine.execute_statement(&sql) {
            std::fs::remove_dir_all(&version_dir).ok();
            return Err(e);
        }
        std::fs::rename(&tmp, &base)?;
        partition.switch_to_major(new_major)?;
        // Archive only after the symlink points at the new version.
        self.archive(partition, incoming, "archived")?;

        let size = std::fs::metadata(&base).map(|m| m.len()).unwrap_or(0);
        log(&format!(
            "[compact-metrics] event=initial_base client={} table={table} partition={} \
             files_in={} version={} bytes_out={size}",
            self.client,
            partition.partition_value,
            incoming.len(),
            format_version(new_major, 0)
        ));
        Ok(true)
    }

    fn minor_partition(
        &self,
        table: &str,
        partition: &mut PartitionBase,
        incoming: &[PathBuf],
        incoming_deletes: &[PathBuf],
    ) -> Result<usize> {
        let current = partition.current_dir();
        let new_minor = partition.minor_version + 1;
        let version_dir = partition.version_dir(partition.major_version, new_minor);
        std::fs::create_dir_all(&version_dir)?;

        let build = || -> Result<usize> {
            // base: symlink forward, never copy.
            let current_base = current.join("base.parquet");
            if current_base.exists() {
                let target = std::fs::canonicalize(&current_base)?;
                symlink_relative(&target, &version_dir.join("base.parquet"))?;
            }

            // delta := old delta + incoming
            let mut sources: Vec<String> = Vec::new();
            let current_delta = current.join("delta.parquet");
            if current_delta.exists() {
                sources.push(current_delta.to_string_lossy().to_string());
            }
            for f in incoming {
                sources.push(f.to_string_lossy().to_string());
            }

            if !sources.is_empty() {
                let quoted: Vec<String> = sources.iter().map(|s| format!("'{s}'")).collect();
                let tmp = version_dir.join(".delta_tmp.parquet");
                self.engine.execute_statement(&format!(
                    "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' \
                     (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                    quoted.join(", "),
                    tmp.display()
                ))?;
                std::fs::rename(&tmp, version_dir.join("delta.parquet"))?;
            }

            // deletes := old deletes + incoming deletes
            let current_deletes = current.join("deletes.parquet");
            if !incoming_deletes.is_empty() {
                let mut dsources: Vec<String> = Vec::new();
                if current_deletes.exists() {
                    dsources.push(current_deletes.to_string_lossy().to_string());
                }
                for f in incoming_deletes {
                    dsources.push(f.to_string_lossy().to_string());
                }
                let quoted: Vec<String> = dsources.iter().map(|s| format!("'{s}'")).collect();
                let tmp = version_dir.join(".deletes_tmp.parquet");
                self.engine.execute_statement(&format!(
                    "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' (FORMAT PARQUET)",
                    quoted.join(", "),
                    tmp.display()
                ))?;
                std::fs::rename(&tmp, version_dir.join("deletes.parquet"))?;
            } else if current_deletes.exists() {
                let target = std::fs::canonicalize(&current_deletes)?;
                symlink_relative(&target, &version_dir.join("deletes.parquet"))?;
            }

            Ok(incoming.len())
        };

        match build() {
            Ok(merged) => {
                partition.switch_to_minor(new_minor)?;
                self.archive(partition, incoming, "archived")?;
                self.archive(partition, incoming_deletes, "archived_deletes")?;
                log(&format!(
                    "[compact-metrics] event=minor_partition client={} table={table} \
                     partition={} version={} files_in={merged} deletes_in={}",
                    self.client,
                    partition.partition_value,
                    format_version(partition.major_version, new_minor),
                    incoming_deletes.len()
                ));
                Ok(merged)
            }
            Err(e) => {
                // Leave `current` alone: a failed MINOR must be invisible.
                std::fs::remove_dir_all(&version_dir).ok();
                Err(e)
            }
        }
    }

    // -----------------------------------------------------------------
    // MAJOR
    // -----------------------------------------------------------------

    /// Merge `base + delta`, applying `deletes`, into a fresh major version's
    /// `base.parquet`, then drop the delta and the deletes.
    ///
    /// This is where delete files actually stop costing anything: applying
    /// them here means the query server's views never carry the anti-join for
    /// rows already resolved, which is the whole reason merge-on-read
    /// degrades and compaction fixes it.
    pub async fn run_major(&self) -> Result<CompactReport> {
        let _guard = self.phase_lock.lock().await;
        self.busy.store(true, Ordering::Relaxed);
        let result = self.run_major_inner();
        self.busy.store(false, Ordering::Relaxed);
        if let Err(e) = &result {
            self.record_error("MAJOR", &e.to_string());
        }
        result
    }

    fn run_major_inner(&self) -> Result<CompactReport> {
        let count = self.major_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let start = Instant::now();
        let mut report = CompactReport::default();

        for table in self.layout.discover_tables() {
            let keys = crate::core::layout::default_primary_keys(&table);
            for pdir in self.layout.discover_partitions(&table) {
                let mut partition = PartitionBase::new(partition_value_of(&pdir), pdir.clone());
                partition.init_version();
                let current = partition.current_dir();

                let has_delta = current.join("delta.parquet").exists();
                let has_deletes = current.join("deletes.parquet").exists();
                if !has_delta && !has_deletes {
                    // Nothing to fold in: rewriting base into an identical
                    // base would burn I/O and produce a new version for no
                    // benefit.
                    continue;
                }

                match self.major_partition(&table, &mut partition, &keys) {
                    Ok(rows) => {
                        report.partitions += 1;
                        report.rows_out += rows;
                    }
                    Err(e) => {
                        report.errors += 1;
                        log(&format!(
                            "[MAJOR-{count}] {}/{table}/{}: {e}",
                            self.client, partition.partition_value
                        ));
                    }
                }
            }
        }

        {
            let mut state = self.state.lock().unwrap();
            state.major_count += 1;
            state.last_major_unix = unix_now();
        }
        self.save_state();

        report.duration_ms = start.elapsed().as_millis();
        if report.partitions > 0 || report.errors > 0 {
            let rows_per_sec = if report.duration_ms > 0 {
                report.rows_out as u128 * 1000 / report.duration_ms
            } else {
                0
            };
            log(&format!(
                "[compact-metrics] event=major client={} partitions={} rows={} errors={} \
                 duration_ms={} rows_per_sec={rows_per_sec}",
                self.client, report.partitions, report.rows_out, report.errors, report.duration_ms
            ));
        }
        Ok(report)
    }

    fn major_partition(
        &self,
        table: &str,
        partition: &mut PartitionBase,
        primary_keys: &[String],
    ) -> Result<i64> {
        let current = partition.current_dir();
        let new_major = partition.major_version + 1;
        let version_dir = partition.version_dir(new_major, 0);
        std::fs::create_dir_all(&version_dir)?;

        let build = || -> Result<i64> {
            // The merge is exactly the reconstruction the query server does at
            // `high` freshness, so it is built by the same function rather than
            // a parallel implementation here. That equality is the property
            // that matters: if MAJOR merged rows by different rules than the
            // views read them, a query's answer would change when compaction
            // happened to run, which is indistinguishable from data loss from
            // the outside.
            //
            // `high` (not `normal`) because MAJOR should absorb everything
            // available, including files a concurrent MINOR has not folded in
            // yet; those get archived below either way.
            let select = crate::core::layout::partition_merge_sql(&current, primary_keys)
                .ok_or_else(|| anyhow::anyhow!("no base or delta to compact"))?;

            let tmp = version_dir.join(".base_tmp.parquet");
            self.engine.execute_statement(&format!(
                "COPY ({select}) TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                tmp.display()
            ))?;
            std::fs::rename(&tmp, version_dir.join("base.parquet"))?;

            let rows = self
                .engine
                .execute_scalar_i64(&format!(
                    "SELECT count(*) FROM read_parquet('{}')",
                    version_dir.join("base.parquet").display()
                ))
                .unwrap_or(0);
            Ok(rows)
        };

        match build() {
            Ok(rows) => {
                partition.switch_to_major(new_major)?;
                // The symlink swap makes the old version unreachable to any
                // query that *starts* from here on. It does NOT make it unused:
                // a query that already resolved the glob still holds paths into
                // it and is mid-read.
                //
                // Deleting immediately is therefore a real race, and it was
                // measured rather than reasoned about: with ~800 one-shot
                // queries against ~1000 concurrent partition rewrites, 120
                // queries failed with `IO Error: Cannot open file
                // .../current/base.parquet` or `.../delta.parquet`. Notably
                // ZERO returned a wrong count -- the atomic swap does protect
                // correctness, exactly as claimed; what it does not protect is
                // liveness for in-flight readers.
                //
                // So superseded versions are retired on a delay instead (see
                // `retire_old_versions`). Deleting them eventually still
                // matters: each version is a full copy of the partition, and on
                // a multi-tenant box that is the difference between fitting and
                // not.
                self.retire_old_versions(partition);
                let size = std::fs::metadata(version_dir.join("base.parquet"))
                    .map(|m| m.len())
                    .unwrap_or(0);
                log(&format!(
                    "[compact-metrics] event=major_partition client={} table={table} \
                     partition={} version={} rows={rows} bytes_out={size}",
                    self.client,
                    partition.partition_value,
                    format_version(new_major, 0)
                ));
                Ok(rows)
            }
            Err(e) => {
                std::fs::remove_dir_all(&version_dir).ok();
                Err(e)
            }
        }
    }

    fn archive(&self, partition: &PartitionBase, files: &[PathBuf], subdir: &str) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let dest = partition.dir.join(subdir);
        std::fs::create_dir_all(&dest)?;
        for f in files {
            if let Some(name) = f.file_name() {
                // A failed rename must not abort the pass: the compaction
                // already committed, and the worst case of a leftover
                // incoming file is that it gets merged again next pass
                // (idempotent for delta, since delta is rebuilt wholesale).
                if let Err(e) = std::fs::rename(f, dest.join(name)) {
                    log(&format!(
                        "[ARCHIVE] {}: could not archive {}: {e}",
                        self.client,
                        f.display()
                    ));
                }
            }
        }
        Ok(())
    }

    /// Delete superseded version directories and stale archives, but only once
    /// they are older than [`READER_GRACE`] -- long enough that any query which
    /// resolved a path into them has finished.
    ///
    /// This is deliberately time-based rather than reference-counted. The
    /// alternative would be the compactor tracking live readers, which means a
    /// registration protocol between two processes that SPEC §3 explicitly
    /// wants decoupled through the filesystem alone; a grace period keeps the
    /// coupling at zero and costs only disk. Readers that outlive the grace
    /// period (a query slower than the window) can still lose their files --
    /// that is a bounded, documented risk rather than a silent one, and
    /// `READER_GRACE` is the knob for it.
    ///
    /// Note what is NOT deferred: the `current` symlink swap itself, which stays
    /// atomic and immediate. Freshness is unaffected; only reclamation waits.
    fn retire_old_versions(&self, partition: &PartitionBase) {
        let cutoff = std::time::SystemTime::now()
            .checked_sub(READER_GRACE)
            .unwrap_or_else(std::time::SystemTime::now);

        let older_than_grace = |p: &Path| -> bool {
            std::fs::symlink_metadata(p)
                .and_then(|m| m.modified())
                .map(|m| m < cutoff)
                // Unknown mtime: leave it alone. Reclaiming disk is never worth
                // guessing about a file that might be in use.
                .unwrap_or(false)
        };

        // Superseded version directories.
        if let Ok(entries) = std::fs::read_dir(&partition.dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                let (major, _minor) = crate::core::util::parse_version(&name);
                if major == 0 || major >= partition.major_version {
                    continue;
                }
                if older_than_grace(&path) && std::fs::remove_dir_all(&path).is_ok() {
                    log(&format!(
                        "[VERSION] {}: retired {name} (superseded, past reader grace)",
                        partition
                            .dir
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("")
                    ));
                }
            }
        }

        // Archived inputs: kept only so a failed compaction can be diagnosed,
        // and pure disk cost after a successful one.
        for sub in ["archived", "archived_deletes"] {
            let dir = partition.dir.join(sub);
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for e in entries.flatten() {
                    let p = e.path();
                    if p.is_file() && older_than_grace(&p) {
                        std::fs::remove_file(&p).ok();
                    }
                }
            }
        }
    }

    /// Whether a MAJOR is due: either the QoS interval elapsed, or too many
    /// files piled up in `incoming/` (SPEC §1's `max_incoming_files`).
    pub fn major_due(&self) -> bool {
        let qos = self.qos.lock().unwrap().clone();
        let last = self.state.lock().unwrap().last_major_unix;
        let elapsed = unix_now().saturating_sub(last);
        if elapsed >= qos.major_interval().as_secs() {
            return true;
        }
        let mut incoming = 0;
        for table in self.layout.discover_tables() {
            for pdir in self.layout.discover_partitions(&table) {
                incoming += count_parquet(&pdir.join("incoming"));
                if incoming > qos.qos.max_incoming_files {
                    return true;
                }
            }
        }
        false
    }

    pub fn minor_due(&self) -> bool {
        let interval = self.qos.lock().unwrap().minor_interval().as_secs();
        let last = self.state.lock().unwrap().last_minor_unix;
        unix_now().saturating_sub(last) >= interval
    }

    pub fn sync_due(&self) -> bool {
        let last = self.state.lock().unwrap().last_sync_unix;
        unix_now().saturating_sub(last) >= self.service.compaction.poll_interval_secs
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct SyncReport {
    pub files_downloaded: usize,
    pub bytes_downloaded: u64,
    pub already_local: usize,
    pub errors: usize,
    pub duration_ms: u128,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct CompactReport {
    pub partitions: usize,
    pub files_merged: usize,
    pub rows_out: i64,
    pub errors: usize,
    pub duration_ms: u128,
}

pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// `.../slot_bucket=3` -> `3`
fn partition_value_of(pdir: &Path) -> String {
    pdir.file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.split_once('='))
        .map(|(_, v)| v.to_string())
        .unwrap_or_else(|| "default".to_string())
}

/// Pull `key=value` out of an S3 path. Falls back to `default` so an
/// unpartitioned table still lands somewhere consistent.
pub fn extract_partition_value(s3_path: &str, partition_key: &str) -> String {
    let needle = format!("{partition_key}=");
    if let Some(idx) = s3_path.find(&needle) {
        let rest = &s3_path[idx + needle.len()..];
        let end = rest.find('/').unwrap_or(rest.len());
        let value = &rest[..end];
        if !value.is_empty() {
            return value.to_string();
        }
    }
    "default".to_string()
}

/// Symlink `target` at `link`, using a path relative to the link's own
/// directory so the whole tenant tree stays movable (an absolute symlink
/// breaks the moment `/data` is bind-mounted somewhere else, which is
/// exactly what happens between a container and the host).
///
/// Both sides are canonicalized before the relative path is computed, and
/// that is not optional. `canonicalize` resolves intermediate symlinks, so on
/// macOS a target under `/tmp` comes back as `/private/tmp/...` while the link
/// directory is still `/tmp/...`. Diffing those two forms shares no common
/// prefix beyond `/`, which yields a `../../../..`-style path with the wrong
/// number of hops: a symlink that exists, points nowhere, and is therefore
/// invisible to `read_parquet` -- silently dropping the entire base file from
/// every subsequent read and compaction.
fn symlink_relative(target: &Path, link: &Path) -> Result<()> {
    let link_dir = link.parent().unwrap_or(Path::new("."));
    // The link's own directory always exists by here (the caller created the
    // version directory), so canonicalizing it is safe; fall back to the
    // as-given path rather than failing a compaction over it.
    let canonical_target = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
    let canonical_link_dir = std::fs::canonicalize(link_dir).unwrap_or_else(|_| link_dir.to_path_buf());
    let relative = relative_path(&canonical_target, &canonical_link_dir);
    if link.symlink_metadata().is_ok() {
        std::fs::remove_file(link)?;
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(&relative, link)?;
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&relative, link)?;

    // Verify the link actually resolves. A broken symlink here is silent at
    // creation and only shows up much later as missing rows, so it is checked
    // once, cheaply, at the point where it can still be reported.
    if !link.exists() {
        anyhow::bail!(
            "created a broken symlink {} -> {} (target {}); refusing to publish a version \
             whose base file would be invisible to read_parquet",
            link.display(),
            relative.display(),
            canonical_target.display()
        );
    }
    Ok(())
}

fn relative_path(target: &Path, base: &Path) -> PathBuf {
    let t: Vec<_> = target.components().collect();
    let b: Vec<_> = base.components().collect();
    let common = t.iter().zip(b.iter()).take_while(|(a, b)| a == b).count();
    let mut out = PathBuf::new();
    for _ in common..b.len() {
        out.push("..");
    }
    for c in &t[common..] {
        out.push(c.as_os_str());
    }
    out
}

fn dir_size(dir: &Path) -> u64 {
    let mut total = 0;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for e in entries.flatten() {
        let Ok(meta) = e.path().symlink_metadata() else {
            continue;
        };
        if meta.is_dir() {
            total += dir_size(&e.path());
        } else if meta.is_file() {
            // symlinks skipped: counting them would double-count a base
            // symlinked forward across every minor version.
            total += meta.len();
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_value_extraction() {
        assert_eq!(
            extract_partition_value("s3://w/db/users/slot_bucket=3/f.parquet", "slot_bucket"),
            "3"
        );
        assert_eq!(
            extract_partition_value("s3://w/db/events/evt_day=2026-07-21/f.parquet", "evt_day"),
            "2026-07-21"
        );
        // Missing key must not panic or produce an empty directory name.
        assert_eq!(extract_partition_value("s3://w/db/x/f.parquet", "plt"), "default");
        // A trailing key with no value is also `default`, not "".
        assert_eq!(extract_partition_value("s3://w/plt=", "plt"), "default");
    }

    #[test]
    fn partition_value_of_dir() {
        assert_eq!(partition_value_of(Path::new("/a/b/plt=2")), "2");
        assert_eq!(partition_value_of(Path::new("/a/b/weird")), "default");
    }

    #[test]
    fn relative_paths_stay_movable() {
        let r = relative_path(
            Path::new("/data/acme/users/plt=2/v00001M/base.parquet"),
            Path::new("/data/acme/users/plt=2/v00001m001"),
        );
        assert_eq!(r, PathBuf::from("../v00001M/base.parquet"));
    }

    /// Regression test for a bug that pure path arithmetic cannot catch: on a
    /// platform where the temp dir is itself a symlink (macOS `/tmp` ->
    /// `/private/tmp`), canonicalizing only one side of the diff produced a
    /// link with the wrong number of `..` hops. It existed, pointed nowhere,
    /// and made the base file invisible to `read_parquet` -- so MAJOR silently
    /// compacted the delta alone and dropped every base row.
    ///
    /// This has to touch the real filesystem, because the whole failure is in
    /// the interaction between `canonicalize` and the actual mount layout.
    #[test]
    fn symlinks_created_relative_actually_resolve() {
        let root = std::env::temp_dir().join(format!("cv2-symlink-{}", std::process::id()));
        let v1 = root.join("plt=2").join("v00001M");
        let v2 = root.join("plt=2").join("v00001m001");
        std::fs::create_dir_all(&v1).unwrap();
        std::fs::create_dir_all(&v2).unwrap();
        let target = v1.join("base.parquet");
        std::fs::write(&target, b"payload").unwrap();

        let link = v2.join("base.parquet");
        symlink_relative(&target, &link).unwrap();

        // The link must resolve and read back the original bytes.
        assert!(link.exists(), "symlink does not resolve: {:?}", std::fs::read_link(&link));
        assert_eq!(std::fs::read(&link).unwrap(), b"payload");
        // And it must be relative, so the tree stays movable across mounts.
        let read = std::fs::read_link(&link).unwrap();
        assert!(read.is_relative(), "symlink should be relative, got {read:?}");

        // Replacing an existing link must work too (MINOR overwrites).
        symlink_relative(&target, &link).unwrap();
        assert!(link.exists());

        std::fs::remove_dir_all(&root).ok();
    }
}
