//! V4 compaction strategy: DuckDB tables as the live query surface
//! instead of parquet-file views. Parquet is only used as a durability
//! checkpoint; queries hit real (indexed, deduplicated) DuckDB tables.
//!
//! MINOR = incremental `INSERT`/`DELETE` from incoming files straight into
//! the tables. MAJOR = export each partition's rows back out to a new
//! versioned `base.parquet` and reset the delta/delete counters.
//!
//! Direct port of `compactor_v4.hpp/cpp`, reusing the shared
//! `partition` module for version-directory management and Iceberg sync
//! instead of duplicating that logic (as the C++ version did not - V4 was
//! actually the one part of the C++ project that *did* reuse
//! `compactor_base` correctly).

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::AppConfig;
use crate::iceberg_client::IcebergClient;
use crate::partition::{download_file, file_exists_locally, get_new_files_from_iceberg, PartitionBase, TableBase};
use crate::query_engine::QueryEngine;
use crate::util::{format_bytes, format_version, log, now_str};

pub struct TableSchemaV4 {
    pub name: String,
    pub primary_key: String,
    pub partition_key: String,
}

#[derive(Default, Clone)]
pub struct PartitionV4 {
    pub base: PartitionBase,
    pub base_rows: i64,
    pub delta_rows: i64,
    pub delete_rows: i64,
}

impl PartitionV4 {
    fn new(value: &str, dir: PathBuf) -> Self {
        Self {
            base: PartitionBase::new(value, dir),
            ..Default::default()
        }
    }
}

pub struct TableV4 {
    pub base: TableBase,
    pub schema: TableSchemaV4,
    pub partitions: HashMap<String, PartitionV4>,
    pub total_rows: i64,
}

struct CompactionConfigV4 {
    sync_interval_secs: u64,
    major_interval_secs: u64,
    major_row_threshold: i64,
    major_ratio_threshold: f64,
}

pub struct Stats {
    pub users_rows: i64,
    pub installations_rows: i64,
    pub cold_count: i32,
    pub sync_count: i32,
    pub minor_count: i32,
    pub major_count: i32,
}

#[derive(Serialize, Deserialize, Default)]
struct PersistedTableState {
    last_synced_snapshot: i64,
    synced_files: Vec<String>,
}

struct Inner {
    app_config: AppConfig,
    compaction_config: CompactionConfigV4,
    engine: Arc<QueryEngine>,
    iceberg: Arc<IcebergClient>,
    tables: Mutex<HashMap<String, TableV4>>,

    cold_count: AtomicI32,
    sync_count: AtomicI32,
    minor_count: AtomicI32,
    major_count: AtomicI32,

    // Guards MAJOR against overlapping with MINOR (both mutate the same
    // DuckDB tables); MINOR skips itself if MAJOR currently holds this.
    major_lock: tokio::sync::Mutex<()>,
}

/// V4 compactor: DuckDB tables as the query surface, parquet as durable
/// checkpoints.
#[derive(Clone)]
pub struct CompactorV4 {
    inner: Arc<Inner>,
}

impl CompactorV4 {
    pub fn new(app_config: AppConfig, engine: Arc<QueryEngine>, iceberg: Arc<IcebergClient>) -> Self {
        let mut tables = HashMap::new();
        tables.insert(
            "users".to_string(),
            TableV4 {
                base: TableBase::new("users"),
                schema: TableSchemaV4 {
                    name: "users".to_string(),
                    primary_key: "slot".to_string(),
                    partition_key: "slot_bucket".to_string(),
                },
                partitions: HashMap::new(),
                total_rows: 0,
            },
        );
        tables.insert(
            "installations".to_string(),
            TableV4 {
                base: TableBase::new("installations"),
                schema: TableSchemaV4 {
                    name: "installations".to_string(),
                    primary_key: "iid".to_string(),
                    partition_key: "plt".to_string(),
                },
                partitions: HashMap::new(),
                total_rows: 0,
            },
        );

        let compaction_config = CompactionConfigV4 {
            sync_interval_secs: app_config.compaction.poll_interval_secs,
            major_interval_secs: app_config.compaction.major_compaction_interval_secs,
            major_row_threshold: 100_000,
            major_ratio_threshold: 0.1,
        };

        Self {
            inner: Arc::new(Inner {
                app_config,
                compaction_config,
                engine,
                iceberg,
                tables: Mutex::new(tables),
                cold_count: AtomicI32::new(0),
                sync_count: AtomicI32::new(0),
                minor_count: AtomicI32::new(0),
                major_count: AtomicI32::new(0),
                major_lock: tokio::sync::Mutex::new(()),
            }),
        }
    }

    pub fn start(&self) {
        let this = self.clone();
        tokio::spawn(async move {
            this.cold_start().await;

            loop {
                tokio::time::sleep(Duration::from_secs(this.inner.compaction_config.sync_interval_secs)).await;
                this.run_sync().await;
                this.run_minor().await;
            }
        });

        let this = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(this.inner.compaction_config.major_interval_secs)).await;
                this.run_major().await;
            }
        });
    }

    pub async fn trigger_sync(&self) {
        self.run_sync().await;
    }
    pub async fn trigger_minor(&self) {
        self.run_minor().await;
    }
    pub async fn trigger_major(&self) {
        self.run_major().await;
    }

    pub fn get_stats(&self) -> Stats {
        let users_rows = self.inner.engine.execute_scalar_i64("SELECT COUNT(*) FROM users").unwrap_or(0);
        let installations_rows = self
            .inner
            .engine
            .execute_scalar_i64("SELECT COUNT(*) FROM installations")
            .unwrap_or(0);
        Stats {
            users_rows,
            installations_rows,
            cold_count: self.inner.cold_count.load(Ordering::SeqCst),
            sync_count: self.inner.sync_count.load(Ordering::SeqCst),
            minor_count: self.inner.minor_count.load(Ordering::SeqCst),
            major_count: self.inner.major_count.load(Ordering::SeqCst),
        }
    }

    fn table_dir(&self, table_name: &str) -> PathBuf {
        self.inner.app_config.storage_path.join(table_name)
    }

    // ---------------------------------------------------------------
    // COLD START
    // ---------------------------------------------------------------

    async fn cold_start(&self) {
        let count = self.inner.cold_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[COLD-{count}] {} V4 Starting...", now_str()));
        let start = Instant::now();

        self.load_state();
        self.create_tables();
        self.run_sync().await;
        self.load_from_parquet();
        self.run_minor().await;
        self.create_indexes();

        let stats = self.get_stats();
        log(&format!("[COLD-{count}] Complete in {}ms", start.elapsed().as_millis()));
        log(&format!("[COLD-{count}]   users: {} rows", stats.users_rows));
        log(&format!("[COLD-{count}]   installations: {} rows", stats.installations_rows));

        let has_new_data = {
            let tables = self.inner.tables.lock().unwrap();
            tables.values().any(|t| t.partitions.values().any(|p| p.delta_rows > 0))
        };

        if has_new_data {
            log(&format!("[COLD-{count}]   Scheduling MAJOR to persist new data..."));
            let this = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                this.run_major().await;
            });
        }
    }

    fn create_tables(&self) {
        log("[COLD]   Creating tables...");
        self.inner.engine.execute_statement("DROP TABLE IF EXISTS users").ok();
        self.inner.engine.execute_statement("DROP TABLE IF EXISTS installations").ok();
        log("[COLD]   Tables ready (will be created from parquet schema)");
    }

    fn load_from_parquet(&self) {
        log("[COLD]   Loading data from parquet...");
        let base_path = self.inner.app_config.storage_path.clone();

        let mut tables = self.inner.tables.lock().unwrap();
        for (table_name, table) in tables.iter_mut() {
            let table_dir = base_path.join(table_name);
            if !table_dir.exists() {
                log(&format!("[COLD]   {table_name}: no data directory"));
                continue;
            }

            if let Ok(entries) = std::fs::read_dir(&table_dir) {
                for entry in entries.flatten() {
                    if !entry.path().is_dir() {
                        continue;
                    }
                    let dir_name = entry.file_name().to_string_lossy().to_string();
                    let Some((_, value)) = dir_name.split_once('=') else {
                        continue;
                    };
                    let mut partition = PartitionV4::new(value, entry.path());
                    partition.base.init_version();
                    table.partitions.insert(value.to_string(), partition);
                }
            }

            let mut total_loaded = 0i64;
            for (pval, partition) in table.partitions.iter_mut() {
                let mut base_file: Option<PathBuf> = None;
                if let Ok(entries) = std::fs::read_dir(&partition.base.dir) {
                    for sub in entries.flatten() {
                        if sub.path().is_dir() {
                            let name = sub.file_name().to_string_lossy().to_string();
                            if name.starts_with('v') && name.len() >= 6 {
                                let candidate = sub.path().join("base.parquet");
                                if candidate.exists() {
                                    base_file = Some(candidate);
                                    break;
                                }
                            }
                        }
                    }
                }
                let Some(base_file) = base_file else { continue };

                let table_exists = self
                    .inner
                    .engine
                    .execute_statement(&format!("SELECT 1 FROM {table_name} LIMIT 0"))
                    .is_ok();

                let sql = if !table_exists {
                    format!("CREATE TABLE {table_name} AS SELECT * FROM read_parquet('{}')", base_file.display())
                } else {
                    format!("INSERT INTO {table_name} SELECT * FROM read_parquet('{}')", base_file.display())
                };

                log(&format!("[COLD]   Loading {}", base_file.display()));
                match self.inner.engine.execute_statement(&sql) {
                    Ok(()) => {
                        let rows = self
                            .inner
                            .engine
                            .execute_scalar_i64(&format!("SELECT COUNT(*) FROM read_parquet('{}')", base_file.display()))
                            .unwrap_or(0);
                        partition.base_rows = rows;
                        total_loaded += rows;
                    }
                    Err(e) => log(&format!("[COLD]   {table_name} error: {e}")),
                }

                let delta_file = base_file.parent().unwrap().join("delta.parquet");
                if delta_file.exists() {
                    let sql = if table_name == "users" {
                        format!(
                            "INSERT OR REPLACE INTO users SELECT slot, user_id, slot_bucket, created_at, updated_at FROM read_parquet('{}')",
                            delta_file.display()
                        )
                    } else {
                        format!(
                            "INSERT OR REPLACE INTO installations SELECT iid, user_id, user_slot, plt, mnf, dm, av, is_installed, created_at, updated_at FROM read_parquet('{}')",
                            delta_file.display()
                        )
                    };
                    self.inner.engine.execute_statement(&sql).ok();
                }
                let _ = pval;
            }

            log(&format!(
                "[COLD]   {table_name}: loaded {total_loaded} rows from {} partitions",
                table.partitions.len()
            ));
            table.total_rows = total_loaded;
        }
    }

    fn create_indexes(&self) {
        log("[COLD]   Creating indexes...");
        let r1 = self
            .inner
            .engine
            .execute_statement("CREATE INDEX IF NOT EXISTS idx_installations_user_id ON installations(user_id)");
        let r2 = self
            .inner
            .engine
            .execute_statement("CREATE INDEX IF NOT EXISTS idx_users_user_id ON users(user_id)");
        if let Err(e) = r1.and(r2) {
            log(&format!("[COLD]   Index creation error: {e}"));
        }
        log("[COLD]   Indexes created");
    }

    // ---------------------------------------------------------------
    // SYNC
    // ---------------------------------------------------------------

    async fn run_sync(&self) {
        let count = self.inner.sync_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[SYNC-{count}] {} Starting...", now_str()));
        let start = Instant::now();

        self.inner.iceberg.ensure_valid_token().await.ok();

        let table_names: Vec<String> = self.inner.tables.lock().unwrap().keys().cloned().collect();
        for table_name in &table_names {
            self.sync_table(table_name).await;
        }

        self.save_state();

        log(&format!("[SYNC-{count}] Complete in {}ms", start.elapsed().as_millis()));
    }

    async fn sync_table(&self, table_name: &str) {
        let (namespace, mut last_synced, synced_files, partition_key) = {
            let tables = self.inner.tables.lock().unwrap();
            let t = &tables[table_name];
            (
                self.inner.app_config.iceberg.namespace.clone(),
                t.base.last_synced_snapshot,
                t.base.synced_files.clone(),
                t.schema.partition_key.clone(),
            )
        };

        let sync_result = get_new_files_from_iceberg(
            &self.inner.engine,
            &self.inner.iceberg,
            &namespace,
            table_name,
            &mut last_synced,
            &synced_files,
        )
        .await;

        self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.last_synced_snapshot = last_synced;

        let mut new_files: Vec<(String, bool)> = Vec::new();
        for f in sync_result.data_files {
            new_files.push((f, false));
        }
        for f in sync_result.delete_files {
            new_files.push((f, true));
        }

        if new_files.is_empty() {
            log(&format!("[SYNC]   {table_name}: no new files"));
            return;
        }
        log(&format!("[SYNC]   {table_name}: {} new files to download", new_files.len()));

        let table_dir = self.table_dir(table_name);
        let start_time = Instant::now();
        let mut last_report = start_time;
        let mut files_downloaded = 0;
        let mut total_bytes: i64 = 0;

        for (s3_path, is_delete) in &new_files {
            let partition_value = extract_partition_value(s3_path, &partition_key);

            let partition_dir = {
                let mut tables = self.inner.tables.lock().unwrap();
                let table = tables.get_mut(table_name).unwrap();
                if !table.partitions.contains_key(&partition_value) {
                    let dir = table_dir.join(format!("{partition_key}={partition_value}"));
                    std::fs::create_dir_all(&dir).ok();
                    std::fs::create_dir_all(dir.join("incoming")).ok();
                    std::fs::create_dir_all(dir.join("incoming_deletes")).ok();
                    let mut partition = PartitionV4::new(&partition_value, dir);
                    partition.base.init_version();
                    table.partitions.insert(partition_value.clone(), partition);
                }
                table.partitions[&partition_value].base.dir.clone()
            };

            let filename = PathBuf::from(s3_path).file_name().unwrap().to_str().unwrap().to_string();
            let local_path = if *is_delete {
                partition_dir.join("incoming_deletes").join(&filename)
            } else {
                partition_dir.join("incoming").join(&filename)
            };

            if file_exists_locally(&partition_dir, &filename, *is_delete) {
                self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.synced_files.insert(s3_path.clone());
                continue;
            }

            if download_file(&self.inner.engine, s3_path, &local_path).is_ok() {
                self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.synced_files.insert(s3_path.clone());
                files_downloaded += 1;
                if let Ok(meta) = std::fs::metadata(&local_path) {
                    total_bytes += meta.len() as i64;
                }
            }

            if last_report.elapsed().as_secs() >= 5 {
                log(&format!(
                    "[SYNC]   {table_name}: {files_downloaded}/{} files ({})",
                    new_files.len(),
                    format_bytes(total_bytes)
                ));
                last_report = Instant::now();
            }
        }

        let elapsed_ms = start_time.elapsed().as_millis().max(1) as f64;
        let speed_mbps = (total_bytes as f64 / 1024.0 / 1024.0) / (elapsed_ms / 1000.0);
        log(&format!(
            "[SYNC]   {table_name}: complete - {files_downloaded} files, {} in {}ms ({speed_mbps:.1} MB/s)",
            format_bytes(total_bytes),
            elapsed_ms as i64
        ));
    }

    // ---------------------------------------------------------------
    // MINOR
    // ---------------------------------------------------------------

    async fn run_minor(&self) {
        let Ok(_guard) = self.inner.major_lock.try_lock() else {
            log("[MINOR] Skipping - MAJOR in progress");
            return;
        };

        let count = self.inner.minor_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[MINOR-{count}] {} Starting...", now_str()));
        let start = Instant::now();

        let mut partitions_updated = 0;

        let partition_dirs: Vec<(String, String)> = {
            let tables = self.inner.tables.lock().unwrap();
            let mut out = Vec::new();
            for (table_name, table) in tables.iter() {
                for pval in table.partitions.keys() {
                    out.push((table_name.clone(), pval.clone()));
                }
            }
            out
        };

        for (table_name, pval) in partition_dirs {
            let (incoming_dir, incoming_deletes_dir) = {
                let tables = self.inner.tables.lock().unwrap();
                let p = &tables[&table_name].partitions[&pval];
                (p.base.dir.join("incoming"), p.base.dir.join("incoming_deletes"))
            };

            let has_incoming = dir_has_files(&incoming_dir);
            let has_deletes = dir_has_files(&incoming_deletes_dir);
            if !has_incoming && !has_deletes {
                continue;
            }
            partitions_updated += 1;

            if has_incoming {
                self.apply_incoming_data(&table_name, &pval);
            }
            if has_deletes {
                self.apply_incoming_deletes(&table_name, &pval);
            }
        }

        if partitions_updated > 0 {
            log(&format!(
                "[MINOR-{count}] Complete in {}ms: {partitions_updated} partitions",
                start.elapsed().as_millis()
            ));
        } else {
            log(&format!("[MINOR-{count}] No changes ({}ms)", start.elapsed().as_millis()));
        }
    }

    fn apply_incoming_data(&self, table_name: &str, pval: &str) {
        let incoming_dir = {
            let tables = self.inner.tables.lock().unwrap();
            tables[table_name].partitions[pval].base.dir.join("incoming")
        };
        let files = list_parquet_files(&incoming_dir);
        if files.is_empty() {
            return;
        }
        log(&format!("[MINOR]   {table_name}/{pval}: {} files to load", files.len()));

        let table_exists = self
            .inner
            .engine
            .execute_statement(&format!("SELECT 1 FROM {table_name} LIMIT 0"))
            .is_ok();
        let mut table_exists = table_exists;
        let mut rows_loaded: i64 = 0;

        for file in &files {
            let file_rows = self
                .inner
                .engine
                .execute_scalar_i64(&format!("SELECT COUNT(*) FROM read_parquet('{}')", file.display()))
                .unwrap_or(0);

            let sql = if !table_exists {
                format!("CREATE TABLE {table_name} AS SELECT * FROM read_parquet('{}')", file.display())
            } else {
                format!("INSERT INTO {table_name} SELECT * FROM read_parquet('{}')", file.display())
            };

            match self.inner.engine.execute_statement(&sql) {
                Ok(()) => {
                    table_exists = true;
                    rows_loaded += file_rows;
                    std::fs::remove_file(file).ok();
                }
                Err(e) => log(&format!("[MINOR]   {table_name} insert error: {e}")),
            }
        }

        let mut tables = self.inner.tables.lock().unwrap();
        tables.get_mut(table_name).unwrap().partitions.get_mut(pval).unwrap().delta_rows += rows_loaded;
        log(&format!("[MINOR]   {table_name}/{pval}: loaded {rows_loaded} rows"));
    }

    fn apply_incoming_deletes(&self, table_name: &str, pval: &str) {
        let incoming_deletes_dir = {
            let tables = self.inner.tables.lock().unwrap();
            tables[table_name].partitions[pval].base.dir.join("incoming_deletes")
        };
        let files = list_parquet_files(&incoming_deletes_dir);
        if files.is_empty() {
            return;
        }

        let pk = {
            let tables = self.inner.tables.lock().unwrap();
            tables[table_name].schema.primary_key.clone()
        };

        let mut deleted_total: i64 = 0;
        for file in &files {
            let sql = format!(
                "DELETE FROM {table_name} WHERE {pk} IN (SELECT {pk} FROM read_parquet('{}'))",
                file.display()
            );
            if self.inner.engine.execute_statement(&sql).is_ok() {
                std::fs::remove_file(file).ok();
                // duckdb-rs's execute_batch doesn't return affected row
                // count; approximate via a pre-count instead.
                deleted_total += self
                    .inner
                    .engine
                    .execute_scalar_i64(&format!("SELECT COUNT(*) FROM read_parquet('{}')", file.display()))
                    .unwrap_or(0);
            } else {
                log(&format!("[MINOR]   {table_name} delete error on {}", file.display()));
            }
        }

        let mut tables = self.inner.tables.lock().unwrap();
        tables.get_mut(table_name).unwrap().partitions.get_mut(pval).unwrap().delete_rows += deleted_total;
    }

    // ---------------------------------------------------------------
    // MAJOR
    // ---------------------------------------------------------------

    async fn run_major(&self) {
        let _guard = self.inner.major_lock.lock().await;

        let count = self.inner.major_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[MAJOR-{count}] {} Starting...", now_str()));
        let start = Instant::now();

        let mut partitions_exported = 0;
        let mut total_rows: i64 = 0;

        let work: Vec<(String, String)> = {
            let tables = self.inner.tables.lock().unwrap();
            let mut out = Vec::new();
            for (table_name, table) in tables.iter() {
                for (pval, p) in table.partitions.iter() {
                    let mut needs_major = p.delta_rows > self.inner.compaction_config.major_row_threshold;
                    if p.base_rows > 0 {
                        let ratio = p.delta_rows as f64 / p.base_rows as f64;
                        needs_major = needs_major || ratio > self.inner.compaction_config.major_ratio_threshold;
                    }
                    if count == 1 {
                        needs_major = true;
                    }
                    if needs_major {
                        out.push((table_name.clone(), pval.clone()));
                    }
                }
            }
            out
        };

        for (table_name, pval) in work {
            if self.export_partition_to_parquet(&table_name, &pval).is_ok() {
                let mut tables = self.inner.tables.lock().unwrap();
                let p = tables.get_mut(&table_name).unwrap().partitions.get_mut(&pval).unwrap();
                p.base_rows = p.base_rows + p.delta_rows - p.delete_rows;
                p.delta_rows = 0;
                p.delete_rows = 0;
                total_rows += p.base_rows;
                p.base.cleanup_old_majors().ok();
                partitions_exported += 1;
            }
        }

        log(&format!("[MAJOR-{count}] Complete in {}ms", start.elapsed().as_millis()));
        log(&format!("[MAJOR-{count}]   {partitions_exported} partitions, {total_rows} total rows"));
    }

    fn export_partition_to_parquet(&self, table_name: &str, pval: &str) -> Result<()> {
        let (dir, major_version, partition_key) = {
            let tables = self.inner.tables.lock().unwrap();
            let p = &tables[table_name].partitions[pval];
            (p.base.dir.clone(), p.base.major_version, tables[table_name].schema.partition_key.clone())
        };

        let new_major = major_version + 1;
        let new_version = format_version(new_major, 0);
        let new_version_dir = dir.join(&new_version);
        std::fs::create_dir_all(&new_version_dir)?;

        let new_base_file = new_version_dir.join("base.parquet");
        let sql = format!(
            "COPY (SELECT * FROM {table_name} WHERE {partition_key} = {pval}) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD)",
            new_base_file.display()
        );

        self.inner.engine.execute_statement(&sql)?;
        log(&format!("[MAJOR]   {table_name}/{pval}: exported to {new_version}"));

        let current_link = dir.join("current");
        if current_link.symlink_metadata().is_ok() {
            std::fs::remove_file(&current_link)?;
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(&new_version, &current_link)?;

        let mut tables = self.inner.tables.lock().unwrap();
        let p = tables.get_mut(table_name).unwrap().partitions.get_mut(pval).unwrap();
        p.base.major_version = new_major;
        p.base.minor_version = 0;
        Ok(())
    }

    // ---------------------------------------------------------------
    // STATE PERSISTENCE
    // ---------------------------------------------------------------

    fn save_state(&self) {
        let state_file = self.inner.app_config.storage_path.join(".compactor_state.json");
        let tables = self.inner.tables.lock().unwrap();

        let mut state = serde_json::Map::new();
        for (table_name, table) in tables.iter() {
            let persisted = PersistedTableState {
                last_synced_snapshot: table.base.last_synced_snapshot,
                synced_files: table.base.synced_files.iter().cloned().collect(),
            };
            state.insert(table_name.clone(), serde_json::to_value(&persisted).unwrap());
        }

        if let Ok(json) = serde_json::to_string_pretty(&state) {
            std::fs::create_dir_all(&self.inner.app_config.storage_path).ok();
            std::fs::write(&state_file, json).ok();
        }

        log(&format!(
            "[STATE] Saved state: {} user files, {} installation files",
            tables.get("users").map(|t| t.base.synced_files.len()).unwrap_or(0),
            tables.get("installations").map(|t| t.base.synced_files.len()).unwrap_or(0)
        ));
    }

    fn load_state(&self) {
        let state_file = self.inner.app_config.storage_path.join(".compactor_state.json");
        let Ok(text) = std::fs::read_to_string(&state_file) else {
            log("[STATE] No state file found");
            return;
        };
        let Ok(state) = serde_json::from_str::<HashMap<String, PersistedTableState>>(&text) else {
            log("[STATE] Error parsing state file");
            return;
        };

        let mut tables = self.inner.tables.lock().unwrap();
        for (table_name, persisted) in &state {
            if let Some(table) = tables.get_mut(table_name) {
                table.base.last_synced_snapshot = persisted.last_synced_snapshot;
                table.base.synced_files = persisted.synced_files.iter().cloned().collect();
            }
        }

        // Validate: if no local data exists anywhere, clear stale state so
        // sync re-downloads instead of silently reporting zero rows.
        let base_path = &self.inner.app_config.storage_path;
        let has_any_data = tables.keys().any(|table_name| {
            let table_dir = base_path.join(table_name);
            has_any_data_in_table_dir(&table_dir)
        });

        if !has_any_data && tables.get("users").map(|t| !t.base.synced_files.is_empty()).unwrap_or(false) {
            log("[STATE] No local data found but state claims files synced - clearing state");
            for table in tables.values_mut() {
                table.base.synced_files.clear();
                table.base.last_synced_snapshot = -1;
            }
            return;
        }

        log(&format!(
            "[STATE] Loaded state: {} user files, {} installation files",
            tables.get("users").map(|t| t.base.synced_files.len()).unwrap_or(0),
            tables.get("installations").map(|t| t.base.synced_files.len()).unwrap_or(0)
        ));
    }
}

fn has_any_data_in_table_dir(table_dir: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(table_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        if !entry.path().is_dir() {
            continue;
        }
        if let Ok(sub) = std::fs::read_dir(entry.path()) {
            for s in sub.flatten() {
                if s.path().is_dir() && s.path().join("base.parquet").exists() {
                    return true;
                }
            }
        }
        let incoming = entry.path().join("incoming");
        if dir_has_files(&incoming) {
            return true;
        }
    }
    false
}

fn dir_has_files(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).map(|mut it| it.next().is_some()).unwrap_or(false)
}

fn list_parquet_files(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.path().extension().map(|e| e == "parquet").unwrap_or(false) {
                out.push(entry.path());
            }
        }
    }
    out
}

fn extract_partition_value(s3_path: &str, partition_key: &str) -> String {
    let needle = format!("{partition_key}=");
    if let Some(pos) = s3_path.find(&needle) {
        let start = pos + needle.len();
        let rest = &s3_path[start..];
        let end = rest.find('/').unwrap_or(rest.len());
        return rest[..end].to_string();
    }
    "default".to_string()
}
