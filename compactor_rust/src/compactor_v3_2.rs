//! V3.2 compaction strategy: query-time rewriting over versioned parquet
//! files. No DuckDB views are created; instead `rewrite_for_freshness`
//! rewrites incoming SQL to reference `read_parquet([...])` calls directly
//! against the `current/` symlink for each table.
//!
//! This is a direct, trimmed port of the `FreshnessMode::V3_2` branch of
//! `compactor_v3.cpp`. The V3.1 (multiple views) and V3.3 (view + UNION)
//! branches, and the RECON phase (which was an unimplemented stub in C++
//! that never actually uploaded anything to Iceberg or committed), are
//! dropped per the user's request to keep only V3.2 and V4.

use anyhow::Result;
use regex::Regex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::config::AppConfig;
use crate::iceberg_client::IcebergClient;
use crate::partition::{
    download_file, file_exists_locally, get_new_files_from_iceberg, PartitionBase, TableBase,
};
use crate::query_engine::QueryEngine;
use crate::util::{format_bytes, log, now_str};

pub struct CompactorConfig {
    pub sync_interval_secs: u64,
    pub minor_after_syncs: u32,
    pub major_interval_secs: u64,
    pub major_threshold_ratio: f64,
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            sync_interval_secs: 15,
            minor_after_syncs: 4,
            major_interval_secs: 300,
            major_threshold_ratio: 0.10,
        }
    }
}

pub struct Table {
    pub base: TableBase,
    pub primary_keys: Vec<String>,
    pub partitions: HashMap<String, PartitionBase>,
}

impl Table {
    fn new(name: &str) -> Self {
        Self {
            base: TableBase::new(name),
            primary_keys: Vec::new(),
            partitions: HashMap::new(),
        }
    }
}

struct Inner {
    app_config: AppConfig,
    config: CompactorConfig,
    engine: Arc<QueryEngine>,
    iceberg: Arc<IcebergClient>,
    tables: Mutex<HashMap<String, Table>>,
    data_dir: PathBuf,

    sync_count: AtomicI32,
    minor_count: AtomicI32,
    major_count: AtomicI32,
}

/// V3.2 compactor: query-time rewriting over versioned base+delta parquet
/// files, with a positional/equality delete anti-join baked into the
/// rewritten SQL (see [`rewrite_for_freshness`]).
#[derive(Clone)]
pub struct CompactorV3_2 {
    inner: Arc<Inner>,
}

fn default_primary_key(table_name: &str) -> Vec<String> {
    match table_name {
        "users" => vec!["user_id".to_string()],
        "installations" => vec!["iid".to_string()],
        "events" => vec!["event_id".to_string()],
        _ => vec!["id".to_string()],
    }
}

impl CompactorV3_2 {
    pub fn new(app_config: AppConfig, engine: Arc<QueryEngine>, iceberg: Arc<IcebergClient>) -> Self {
        let data_dir = PathBuf::from("./data").join(&app_config.iceberg.namespace);
        std::fs::create_dir_all(&data_dir).ok();

        let mut config = CompactorConfig::default();
        config.sync_interval_secs = app_config.compaction.poll_interval_secs;
        config.major_interval_secs = app_config.compaction.major_compaction_interval_secs;
        config.major_threshold_ratio = app_config.compaction.delete_threshold_ratio;

        let mut tables = HashMap::new();
        for table_name in &app_config.iceberg.tables {
            tables.insert(table_name.clone(), Table::new(table_name));
        }

        log("[CompactorV3_2] Mode: v3.2 (query-time rewrite)");

        Self {
            inner: Arc::new(Inner {
                app_config,
                config,
                engine,
                iceberg,
                tables: Mutex::new(tables),
                data_dir,
                sync_count: AtomicI32::new(0),
                minor_count: AtomicI32::new(0),
                major_count: AtomicI32::new(0),
            }),
        }
    }

    pub fn start(&self) {
        let this = self.clone();
        tokio::spawn(async move {
            this.cold_start().await;

            let mut syncs_since_minor = 0u32;
            loop {
                tokio::time::sleep(Duration::from_secs(this.inner.config.sync_interval_secs)).await;
                this.run_sync().await;
                syncs_since_minor += 1;
                if syncs_since_minor >= this.inner.config.minor_after_syncs {
                    this.run_minor();
                    syncs_since_minor = 0;
                }
            }
        });

        let this = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(this.inner.config.major_interval_secs)).await;
                this.run_major();
            }
        });
    }

    pub async fn trigger_sync(&self) {
        self.run_sync().await;
    }
    pub fn trigger_minor(&self) {
        self.run_minor();
    }
    pub fn trigger_major(&self) {
        self.run_major();
    }

    fn table_dir(&self, table_name: &str) -> PathBuf {
        self.inner.data_dir.join(table_name)
    }

    fn partition_dir(&self, table_name: &str, partition_key: &str, partition_value: &str) -> PathBuf {
        self.table_dir(table_name)
            .join(format!("{partition_key}={partition_value}"))
    }

    // ---------------------------------------------------------------
    // COLD START
    // ---------------------------------------------------------------

    async fn cold_start(&self) {
        log(&format!("[COLD] {} Starting...", now_str()));
        let start = std::time::Instant::now();

        let table_names: Vec<String> = self.inner.tables.lock().unwrap().keys().cloned().collect();
        for table_name in &table_names {
            match self
                .inner
                .iceberg
                .load_table(&self.inner.app_config.iceberg.namespace, table_name)
                .await
            {
                Ok(table_json) => {
                    if let Some(metadata) = table_json.get("metadata") {
                        if let Some(specs) = metadata.get("partition-specs").and_then(|v| v.as_array()) {
                            for spec in specs {
                                if let Some(fields) = spec.get("fields").and_then(|v| v.as_array()) {
                                    if let Some(first) = fields.first() {
                                        let key = first
                                            .get("name")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string();
                                        log(&format!("[COLD]   {table_name}: partition_key={key}"));
                                        self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.partition_key = key;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => log(&format!("[COLD]   {table_name}: error loading metadata: {e}")),
            }
        }

        self.run_sync().await;
        self.create_initial_base();
        self.register_views();

        log(&format!(
            "[COLD] {} Complete in {}ms",
            now_str(),
            start.elapsed().as_millis()
        ));
    }

    fn create_initial_base(&self) {
        log("[COLD]   Creating initial base files...");
        let mut tables = self.inner.tables.lock().unwrap();

        for (table_name, table) in tables.iter_mut() {
            for (partition_value, partition) in table.partitions.iter_mut() {
                partition.init_version();

                let incoming_dir = partition.dir.join("incoming");
                let current_dir = partition.current_dir();
                if current_dir.join("base.parquet").exists() {
                    continue;
                }

                let mut incoming_files: Vec<PathBuf> = Vec::new();
                if let Ok(entries) = std::fs::read_dir(&incoming_dir) {
                    for entry in entries.flatten() {
                        if entry.path().extension().map(|e| e == "parquet").unwrap_or(false) {
                            incoming_files.push(entry.path());
                        }
                    }
                }
                if incoming_files.is_empty() {
                    continue;
                }

                let new_major = partition.major_version + 1;
                let version_dir = partition.version_dir(new_major, 0);
                if std::fs::create_dir_all(&version_dir).is_err() {
                    continue;
                }

                let result = (|| -> Result<()> {
                    let base_file = version_dir.join("base.parquet");
                    let tmp_file = version_dir.join(".base_tmp.parquet");
                    let file_list: Vec<String> = incoming_files
                        .iter()
                        .map(|f| format!("'{}'", f.display()))
                        .collect();
                    let sql = format!(
                        "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                        file_list.join(", "),
                        tmp_file.display()
                    );
                    self.inner.engine.execute_statement(&sql)?;
                    std::fs::rename(&tmp_file, &base_file)?;

                    let archived_dir = partition.dir.join("archived");
                    std::fs::create_dir_all(&archived_dir)?;
                    for f in &incoming_files {
                        let name = f.file_name().unwrap();
                        std::fs::rename(f, archived_dir.join(name))?;
                    }

                    partition.switch_to_major(new_major)?;

                    let size = std::fs::metadata(&base_file)?.len() as i64;
                    log(&format!(
                        "[COLD]   {table_name}/{}={partition_value}: {} files -> {} ({})",
                        table.base.partition_key,
                        incoming_files.len(),
                        crate::util::format_version(new_major, 0),
                        format_bytes(size)
                    ));
                    Ok(())
                })();

                if let Err(e) = result {
                    log(&format!("[COLD]   ERROR creating base for {table_name}/{partition_value}: {e}"));
                    std::fs::remove_dir_all(&version_dir).ok();
                }
            }
        }
    }

    // ---------------------------------------------------------------
    // SYNC
    // ---------------------------------------------------------------

    async fn run_sync(&self) {
        let count = self.inner.sync_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[SYNC-{count}] {} Starting...", now_str()));
        let start = std::time::Instant::now();

        let mut total_files = 0;
        let mut total_bytes: i64 = 0;

        let table_names: Vec<String> = self.inner.tables.lock().unwrap().keys().cloned().collect();

        for table_name in &table_names {
            let (namespace, mut last_synced, synced_files, partition_key) = {
                let tables = self.inner.tables.lock().unwrap();
                let t = &tables[table_name];
                (
                    self.inner.app_config.iceberg.namespace.clone(),
                    t.base.last_synced_snapshot,
                    t.base.synced_files.clone(),
                    t.base.partition_key.clone(),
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

            let mut all_files: Vec<(String, bool)> = Vec::new();
            for f in sync_result.data_files {
                all_files.push((f, false));
            }
            for f in sync_result.delete_files {
                all_files.push((f, true));
            }
            if all_files.is_empty() {
                continue;
            }

            let key_re = Regex::new(&format!("{}=([^/]+)", regex::escape(&partition_key))).unwrap();

            for (s3_path, is_delete) in all_files {
                let partition_value = key_re
                    .captures(&s3_path)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().to_string())
                    .unwrap_or_else(|| "default".to_string());

                let partition_dir = self.partition_dir(table_name, &partition_key, &partition_value);
                let incoming_dir = partition_dir.join("incoming");
                let incoming_deletes_dir = partition_dir.join("incoming_deletes");
                std::fs::create_dir_all(&incoming_dir).ok();
                std::fs::create_dir_all(&incoming_deletes_dir).ok();

                {
                    let mut tables = self.inner.tables.lock().unwrap();
                    let table = tables.get_mut(table_name).unwrap();
                    table.partitions.entry(partition_value.clone()).or_insert_with(|| {
                        PartitionBase::new(partition_value.clone(), partition_dir.clone())
                    });
                }

                let filename = PathBuf::from(&s3_path).file_name().unwrap().to_str().unwrap().to_string();
                let local_path = if is_delete {
                    incoming_deletes_dir.join(&filename)
                } else {
                    incoming_dir.join(&filename)
                };

                if file_exists_locally(&partition_dir, &filename, is_delete) {
                    self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.synced_files.insert(s3_path);
                    continue;
                }

                let dl_start = std::time::Instant::now();
                match download_file(&self.inner.engine, &s3_path, &local_path) {
                    Ok(()) => {
                        let size = std::fs::metadata(&local_path).map(|m| m.len() as i64).unwrap_or(0);
                        total_files += 1;
                        total_bytes += size;
                        let file_type = if is_delete { "delete" } else { "data" };
                        log(&format!(
                            "[SYNC-{count}]   {file_type} {table_name}/{partition_key}={partition_value}/{filename} ({}, {}ms)",
                            format_bytes(size),
                            dl_start.elapsed().as_millis()
                        ));
                        self.inner.tables.lock().unwrap().get_mut(table_name).unwrap().base.synced_files.insert(s3_path);
                    }
                    Err(e) => log(&format!("[SYNC-{count}]   ERROR: {filename}: {e}")),
                }
            }
        }

        log(&format!(
            "[SYNC-{count}] {} Complete: {total_files} files, {} in {}ms",
            now_str(),
            format_bytes(total_bytes),
            start.elapsed().as_millis()
        ));
    }

    // ---------------------------------------------------------------
    // MINOR
    // ---------------------------------------------------------------

    fn run_minor(&self) {
        let count = self.inner.minor_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[MINOR-{count}] {} Starting...", now_str()));
        let start = std::time::Instant::now();

        let mut partitions_processed = 0;
        let mut files_merged = 0;

        let mut tables = self.inner.tables.lock().unwrap();
        for (table_name, table) in tables.iter_mut() {
            for (partition_value, partition) in table.partitions.iter_mut() {
                let incoming_dir = partition.dir.join("incoming");
                let incoming_deletes_dir = partition.dir.join("incoming_deletes");

                let incoming_files = list_parquet(&incoming_dir);
                let incoming_delete_files = list_parquet(&incoming_deletes_dir);

                if incoming_files.is_empty() && incoming_delete_files.is_empty() {
                    continue;
                }
                partitions_processed += 1;

                let new_minor = partition.minor_version + 1;
                let new_version_dir = partition.version_dir(partition.major_version, new_minor);
                let current_dir = partition.current_dir();
                if std::fs::create_dir_all(&new_version_dir).is_err() {
                    continue;
                }

                let result = (|| -> Result<()> {
                    // Symlink base.parquet forward (avoid copying the large file).
                    let current_base = current_dir.join("base.parquet");
                    let new_base = new_version_dir.join("base.parquet");
                    if current_base.exists() {
                        let actual_base = std::fs::canonicalize(&current_base)?;
                        let relative = pathdiff(&actual_base, &new_version_dir);
                        #[cfg(unix)]
                        std::os::unix::fs::symlink(&relative, &new_base)?;
                    }

                    let mut all_files: Vec<String> = Vec::new();
                    let current_delta = current_dir.join("delta.parquet");
                    if current_delta.exists() {
                        all_files.push(current_delta.to_string_lossy().to_string());
                    }
                    for f in &incoming_files {
                        all_files.push(f.to_string_lossy().to_string());
                    }

                    let new_delta = new_version_dir.join("delta.parquet");
                    let tmp_file = new_version_dir.join(".delta_tmp.parquet");
                    let file_list: Vec<String> = all_files.iter().map(|f| format!("'{f}'")).collect();
                    let sql = format!(
                        "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                        file_list.join(", "),
                        tmp_file.display()
                    );
                    self.inner.engine.execute_statement(&sql)?;
                    std::fs::rename(&tmp_file, &new_delta)?;

                    let archived_dir = partition.dir.join("archived");
                    std::fs::create_dir_all(&archived_dir)?;
                    for f in &incoming_files {
                        std::fs::rename(f, archived_dir.join(f.file_name().unwrap()))?;
                        files_merged += 1;
                    }

                    let current_deletes = current_dir.join("deletes.parquet");
                    let new_deletes = new_version_dir.join("deletes.parquet");
                    if !incoming_delete_files.is_empty() {
                        let mut all_delete_files: Vec<String> = Vec::new();
                        if current_deletes.exists() {
                            all_delete_files.push(current_deletes.to_string_lossy().to_string());
                        }
                        for f in &incoming_delete_files {
                            all_delete_files.push(f.to_string_lossy().to_string());
                        }
                        let delete_file_list: Vec<String> =
                            all_delete_files.iter().map(|f| format!("'{f}'")).collect();
                        let tmp_deletes = new_version_dir.join(".deletes_tmp.parquet");
                        let sql = format!(
                            "COPY (SELECT * FROM read_parquet([{}], union_by_name=true)) TO '{}' (FORMAT PARQUET)",
                            delete_file_list.join(", "),
                            tmp_deletes.display()
                        );
                        self.inner.engine.execute_statement(&sql)?;
                        std::fs::rename(&tmp_deletes, &new_deletes)?;

                        let archived_deletes_dir = partition.dir.join("archived_deletes");
                        std::fs::create_dir_all(&archived_deletes_dir)?;
                        for f in &incoming_delete_files {
                            std::fs::rename(f, archived_deletes_dir.join(f.file_name().unwrap()))?;
                        }
                    } else if current_deletes.exists() {
                        let actual_deletes = std::fs::canonicalize(&current_deletes)?;
                        let relative = pathdiff(&actual_deletes, &new_version_dir);
                        #[cfg(unix)]
                        std::os::unix::fs::symlink(&relative, &new_deletes)?;
                    }

                    partition.switch_to_minor(new_minor)?;

                    let rows = self
                        .inner
                        .engine
                        .execute_scalar_i64(&format!("SELECT count(*) FROM read_parquet('{}')", new_delta.display()))
                        .unwrap_or(0);
                    let size = std::fs::metadata(&new_delta)?.len() as i64;
                    log(&format!(
                        "[MINOR-{count}]   {table_name}/{}={partition_value}: {} - merged {} files -> {rows} rows ({})",
                        table.base.partition_key,
                        crate::util::format_version(partition.major_version, new_minor),
                        incoming_files.len(),
                        format_bytes(size)
                    ));
                    Ok(())
                })();

                if let Err(e) = result {
                    log(&format!("[MINOR-{count}]   ERROR {table_name}/{partition_value}: {e}"));
                    std::fs::remove_dir_all(&new_version_dir).ok();
                }
            }
        }

        log(&format!(
            "[MINOR-{count}] Complete: {partitions_processed} partitions, {files_merged} files merged in {}ms",
            start.elapsed().as_millis()
        ));
    }

    // ---------------------------------------------------------------
    // MAJOR
    // ---------------------------------------------------------------

    fn run_major(&self) {
        let count = self.inner.major_count.fetch_add(1, Ordering::SeqCst) + 1;
        log(&format!("\n[MAJOR-{count}] {} Starting...", now_str()));
        let start = std::time::Instant::now();

        let mut partitions_compacted = 0;

        let mut tables = self.inner.tables.lock().unwrap();
        for (table_name, table) in tables.iter_mut() {
            if table.primary_keys.is_empty() {
                table.primary_keys = default_primary_key(table_name);
            }
            let pk = table.primary_keys.first().cloned().unwrap_or_else(|| "id".to_string());

            for (partition_value, partition) in table.partitions.iter_mut() {
                let current_dir = partition.current_dir();
                let current_base = current_dir.join("base.parquet");
                let current_delta = current_dir.join("delta.parquet");
                if !current_delta.exists() {
                    continue;
                }

                let delta_size = std::fs::metadata(&current_delta).map(|m| m.len() as i64).unwrap_or(0);
                let base_size = std::fs::metadata(&current_base).map(|m| m.len() as i64).unwrap_or(0);

                let should_compact = base_size == 0
                    || (delta_size as f64 / base_size as f64) > self.inner.config.major_threshold_ratio;
                if !should_compact {
                    continue;
                }

                log(&format!(
                    "[MAJOR-{count}]   {table_name}/{}={partition_value}: delta={}, base={} -> compacting",
                    table.base.partition_key,
                    format_bytes(delta_size),
                    format_bytes(base_size)
                ));

                let new_major = partition.major_version + 1;
                let new_version_dir = partition.version_dir(new_major, 0);
                if std::fs::create_dir_all(&new_version_dir).is_err() {
                    continue;
                }

                let result = (|| -> Result<i64> {
                    let new_base = new_version_dir.join("base.parquet");
                    let tmp_base = new_version_dir.join(".base_tmp.parquet");
                    let current_deletes = current_dir.join("deletes.parquet");
                    let has_deletes = current_deletes.exists();

                    let file_list = if current_base.exists() {
                        format!("'{}', '{}'", current_base.display(), current_delta.display())
                    } else {
                        format!("'{}'", current_delta.display())
                    };

                    let sql = if has_deletes {
                        format!(
                            "COPY (SELECT base.* FROM read_parquet([{file_list}], union_by_name=true) base \
                             WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{}') d WHERE d.{pk} = base.{pk})) \
                             TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                            current_deletes.display(),
                            tmp_base.display()
                        )
                    } else {
                        format!(
                            "COPY (SELECT * FROM read_parquet([{file_list}], union_by_name=true)) TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)",
                            tmp_base.display()
                        )
                    };

                    self.inner.engine.execute_statement(&sql)?;
                    std::fs::rename(&tmp_base, &new_base)?;

                    partition.switch_to_major(new_major)?;
                    partition.cleanup_old_majors()?;

                    let size = std::fs::metadata(&new_base)?.len() as i64;
                    let rows = self
                        .inner
                        .engine
                        .execute_scalar_i64(&format!("SELECT count(*) FROM read_parquet('{}')", new_base.display()))
                        .unwrap_or(0);
                    log(&format!(
                        "[MAJOR-{count}]   {table_name}/{}={partition_value}: {} - compacted to {rows} rows ({})",
                        table.base.partition_key,
                        crate::util::format_version(new_major, 0),
                        format_bytes(size)
                    ));
                    Ok(size)
                })();

                match result {
                    Ok(_) => partitions_compacted += 1,
                    Err(e) => {
                        log(&format!("[MAJOR-{count}]   ERROR: {e}"));
                        std::fs::remove_dir_all(&new_version_dir).ok();
                    }
                }
            }
        }

        log(&format!(
            "[MAJOR-{count}] {} Complete: {partitions_compacted} partitions compacted in {}ms",
            now_str(),
            start.elapsed().as_millis()
        ));
    }

    // ---------------------------------------------------------------
    // VIEWS / QUERY REWRITING
    // ---------------------------------------------------------------

    /// V3.2 registers a single view per table for "normal" freshness
    /// (base + delta, with the delete anti-join baked in); "high"
    /// freshness is handled entirely at query time by
    /// [`rewrite_for_freshness`].
    fn register_views(&self) {
        let mut tables = self.inner.tables.lock().unwrap();
        for (table_name, table) in tables.iter_mut() {
            if table.primary_keys.is_empty() {
                table.primary_keys = default_primary_key(table_name);
            }

            let table_dir = self.table_dir(table_name);
            let base_pattern = table_dir.join("*").join("current").join("base.parquet");
            let delta_pattern = table_dir.join("*").join("current").join("delta.parquet");
            let deletes_pattern = table_dir.join("*").join("current").join("deletes.parquet");

            let (has_base, has_delta, has_deletes) = scan_table_structure(&table_dir);

            let mut patterns = Vec::new();
            if has_base {
                patterns.push(format!("'{}'", base_pattern.display()));
            }
            if has_delta {
                patterns.push(format!("'{}'", delta_pattern.display()));
            }
            if patterns.is_empty() {
                continue;
            }

            let sql = if has_deletes {
                let join_cond: Vec<String> = table
                    .primary_keys
                    .iter()
                    .map(|k| format!("d.{k} = base.{k}"))
                    .collect();
                format!(
                    "CREATE OR REPLACE VIEW {table_name} AS SELECT base.* FROM read_parquet([{}], hive_partitioning=true, union_by_name=true) base \
                     WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{}', union_by_name=true) d WHERE {})",
                    patterns.join(", "),
                    deletes_pattern.display(),
                    join_cond.join(" AND ")
                )
            } else {
                format!(
                    "CREATE OR REPLACE VIEW {table_name} AS SELECT * FROM read_parquet([{}], hive_partitioning=true, union_by_name=true)",
                    patterns.join(", ")
                )
            };

            match self.inner.engine.execute_statement(&sql) {
                Ok(()) => log(&format!(
                    "[VIEW v3.2] {table_name} -> {}{}",
                    base_pattern.display(),
                    if has_deletes { " (with delete filter)" } else { "" }
                )),
                Err(e) => log(&format!("[VIEW v3.2] ERROR {table_name}: {e}")),
            }
        }
    }

    /// Rewrite `sql` to reference the right freshness level:
    /// - `low`: base only
    /// - `normal`: base + delta (default view semantics)
    /// - `high`: base + delta + incoming (not-yet-merged files)
    ///
    /// Each glob pattern is only included if at least one matching file
    /// actually exists anywhere under the table (mirroring
    /// `scan_table_structure`/`register_views`). DuckDB's `read_parquet`
    /// errors on the *entire* call if any one of its glob patterns matches
    /// zero files, so blindly including `delta.parquet`/`incoming/*` before
    /// any minor compaction or sync has produced them would break every
    /// query - not just fall back to base data.
    pub fn rewrite_for_freshness(&self, sql: &str, freshness: &str) -> String {
        let tables = self.inner.tables.lock().unwrap();
        let mut result = sql.to_string();

        for table_name in tables.keys() {
            let table_dir = self.table_dir(table_name);
            let base_pattern = table_dir.join("*").join("current").join("base.parquet");
            let delta_pattern = table_dir.join("*").join("current").join("delta.parquet");
            let incoming_pattern = table_dir.join("*").join("incoming").join("*.parquet");

            let ((has_base, has_delta, _has_deletes), has_incoming) = scan_table_structure_ext(&table_dir);

            let mut patterns = Vec::new();
            if has_base {
                patterns.push(format!("'{}'", base_pattern.display()));
            }
            if freshness != "low" && has_delta {
                patterns.push(format!("'{}'", delta_pattern.display()));
            }
            if freshness == "high" && has_incoming {
                patterns.push(format!("'{}'", incoming_pattern.display()));
            }
            if patterns.is_empty() {
                // Nothing synced/compacted for this table yet; leave the
                // reference as-is rather than emitting an empty read_parquet.
                continue;
            }

            let replacement = format!(
                "read_parquet([{}], hive_partitioning=true, union_by_name=true)",
                patterns.join(", ")
            );

            let re = Regex::new(&format!(
                r"(?i)(FROM|JOIN)\s+{}(\s|$|,)",
                regex::escape(table_name)
            ))
            .unwrap();
            result = re.replace_all(&result, |caps: &regex::Captures| {
                format!("{} {}{}", &caps[1], replacement, &caps[2])
            }).to_string();
        }
        result
    }

    pub fn log_query(&self, sql: &str, ttfb_ms: i64) {
        log(&format!("[QUERY] {} ttfb={ttfb_ms}ms\n{sql}", now_str()));
    }
}

fn list_parquet(dir: &std::path::Path) -> Vec<PathBuf> {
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

fn scan_table_structure(table_dir: &std::path::Path) -> (bool, bool, bool) {
    scan_table_structure_ext(table_dir).0
}

/// Like [`scan_table_structure`] but also reports whether any partition has
/// unmerged `incoming/*.parquet` files, for freshness="high" rewriting.
fn scan_table_structure_ext(table_dir: &std::path::Path) -> ((bool, bool, bool), bool) {
    let mut has_base = false;
    let mut has_delta = false;
    let mut has_deletes = false;
    let mut has_incoming = false;
    let Ok(entries) = std::fs::read_dir(table_dir) else {
        return ((false, false, false), false);
    };
    for partition_entry in entries.flatten() {
        if !partition_entry.path().is_dir() {
            continue;
        }
        let current = partition_entry.path().join("current");
        if let Ok(sub) = std::fs::read_dir(&current) {
            for f in sub.flatten() {
                match f.file_name().to_str() {
                    Some("base.parquet") => has_base = true,
                    Some("delta.parquet") => has_delta = true,
                    Some("deletes.parquet") => has_deletes = true,
                    _ => {}
                }
            }
        }
        if !has_incoming {
            let incoming = partition_entry.path().join("incoming");
            if let Ok(sub) = std::fs::read_dir(&incoming) {
                has_incoming = sub
                    .flatten()
                    .any(|f| f.path().extension().map(|e| e == "parquet").unwrap_or(false));
            }
        }
    }
    ((has_base, has_delta, has_deletes), has_incoming)
}

/// Minimal relative-path helper (std has no stable `Path::relative_to`).
fn pathdiff(target: &std::path::Path, base: &std::path::Path) -> PathBuf {
    let target_comps: Vec<_> = target.components().collect();
    let base_comps: Vec<_> = base.components().collect();
    let common = target_comps
        .iter()
        .zip(base_comps.iter())
        .take_while(|(a, b)| a == b)
        .count();
    let mut result = PathBuf::new();
    for _ in common..base_comps.len() {
        result.push("..");
    }
    for comp in &target_comps[common..] {
        result.push(comp.as_os_str());
    }
    result
}
