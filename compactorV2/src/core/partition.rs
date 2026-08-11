//! Shared logic used by both `CompactorV3_2` and `CompactorV4`: partition
//! version-directory management (`vXXXXXM` / `vXXXXXmYYY` symlink scheme),
//! Iceberg manifest sync (finding new data/delete files), and downloading
//! files from S3 via DuckDB's `httpfs`.
//!
//! This module is the direct analogue of `compactor_base.hpp/cpp` in the
//! C++ project - except there it was duplicated again inline inside
//! `compactor_v3.cpp` (its own copies of `format_version`,
//! `switch_to_major`, `init_partition_version`, etc). Here it exists once
//! and both strategy modules use it directly.

use anyhow::Result;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::core::iceberg_client::IcebergClient;
use crate::core::query_engine::QueryEngine;
use crate::core::util::{format_bytes, format_version, log, now_str, parse_version};

/// Common partition state: a single `<partition_key>=<value>` directory
/// tracking its current major/minor version via a `current` symlink.
#[derive(Debug, Clone, Default)]
pub struct PartitionBase {
    pub partition_value: String,
    pub dir: PathBuf,
    pub major_version: u32,
    pub minor_version: u32,
}

impl PartitionBase {
    pub fn new(partition_value: impl Into<String>, dir: PathBuf) -> Self {
        Self {
            partition_value: partition_value.into(),
            dir,
            major_version: 1,
            minor_version: 0,
        }
    }

    pub fn version_dir(&self, major: u32, minor: u32) -> PathBuf {
        self.dir.join(format_version(major, minor))
    }

    pub fn current_dir(&self) -> PathBuf {
        self.dir.join("current")
    }

    /// Read the `current` symlink (or scan version directories if absent)
    /// to initialize `major_version`/`minor_version` on startup.
    pub fn init_version(&mut self) {
        let current_link = self.current_dir();

        if let Ok(target) = std::fs::read_link(&current_link) {
            if let Some(name) = target.file_name().and_then(|n| n.to_str()) {
                let (major, minor) = parse_version(name);
                if major > 0 {
                    self.major_version = major;
                    self.minor_version = minor;
                    return;
                }
            }
        }

        let mut max_major = 0;
        let mut max_minor = 0;
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                if !entry.path().is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                let (major, minor) = parse_version(&name);
                if major > max_major || (major == max_major && minor > max_minor) {
                    max_major = major;
                    max_minor = minor;
                }
            }
        }
        self.major_version = max_major;
        self.minor_version = max_minor;
    }

    /// Point `current` at `version_name` **atomically**.
    ///
    /// The obvious implementation -- `remove_file` then `symlink` -- is what the
    /// C++ monolith and `compactor_rust` both do, and it is not atomic: between
    /// the two calls `current` does not exist. A query server globbing
    /// `<table>/*/current/base.parquet` during that window simply matches fewer
    /// paths and returns a SILENTLY SHORT answer, because a glob that matches
    /// fewer files is not an error.
    ///
    /// That is not theoretical. Measured with ~790 concurrent one-shot queries
    /// against ~950 partition rewrites (`tests/concurrent_safety.py`), the
    /// remove-then-create version produced counts of 150,000 against a true
    /// 200,000 -- one of four partitions missing, no error raised anywhere. It
    /// is the worst class of bug this project can have: a wrong number that
    /// looks like a right one.
    ///
    /// `rename(2)` over an existing path is atomic on POSIX, so a concurrent
    /// reader observes either the old target or the new one and never absence.
    /// The temporary link is created in the same directory, which is required
    /// for rename to stay within one filesystem.
    fn replace_current_symlink(&self, version_name: &str) -> Result<()> {
        let current_link = self.current_dir();

        #[cfg(unix)]
        {
            // A unique staging name so two passes over the same partition
            // cannot collide on it.
            let staging = self.dir.join(format!(
                ".current.{}.{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            // Stale staging link from a crashed run would make symlink() fail.
            std::fs::remove_file(&staging).ok();
            std::os::unix::fs::symlink(version_name, &staging)?;
            if let Err(e) = std::fs::rename(&staging, &current_link) {
                std::fs::remove_file(&staging).ok();
                return Err(e.into());
            }
        }

        #[cfg(windows)]
        {
            // Windows has no atomic replace for directory symlinks; the
            // remove-then-create window is unavoidable there and is accepted,
            // since this project targets Linux containers and macOS dev boxes.
            if current_link.symlink_metadata().is_ok() {
                std::fs::remove_file(&current_link)?;
            }
            std::os::windows::fs::symlink_dir(version_name, &current_link)?;
        }

        Ok(())
    }

    pub fn switch_to_major(&mut self, major: u32) -> Result<()> {
        let version_name = format_version(major, 0);
        self.replace_current_symlink(&version_name)?;
        self.major_version = major;
        self.minor_version = 0;
        log(&format!(
            "[VERSION] {}: switched to {version_name}",
            dir_name(&self.dir)
        ));
        Ok(())
    }

    pub fn switch_to_minor(&mut self, minor: u32) -> Result<()> {
        let version_name = format_version(self.major_version, minor);
        self.replace_current_symlink(&version_name)?;
        self.minor_version = minor;
        log(&format!(
            "[VERSION] {}: switched to {version_name}",
            dir_name(&self.dir)
        ));
        Ok(())
    }

    /// Delete all version directories whose major version is older than
    /// the partition's current major version.
    pub fn cleanup_old_majors(&self) -> Result<()> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return Ok(());
        };
        for entry in entries.flatten() {
            if !entry.path().is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let (major, _minor) = parse_version(&name);
            if major > 0 && major < self.major_version
                && std::fs::remove_dir_all(entry.path()).is_ok() {
                    log(&format!("[VERSION] Deleted {name}"));
                }
        }
        Ok(())
    }
}

fn dir_name(p: &Path) -> String {
    p.file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string()
}

/// Common table-level sync state: last synced snapshot id and the set of
/// S3 file paths already downloaded, so restarts don't re-fetch.
#[derive(Debug, Clone, Default)]
pub struct TableBase {
    pub name: String,
    pub partition_key: String,
    pub last_synced_snapshot: i64,
    pub synced_files: HashSet<String>,
}

impl TableBase {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            partition_key: String::new(),
            last_synced_snapshot: -1,
            synced_files: HashSet::new(),
        }
    }
}

pub struct IcebergSyncResult {
    pub data_files: Vec<String>,
    pub delete_files: Vec<String>,
}

/// Read a table's current Iceberg snapshot, resolve its manifest list and
/// manifests via DuckDB (`read_avro`/`read_parquet`), and return any file
/// paths not already present in `synced_files`. Updates
/// `last_synced_snapshot` in place on success, matching the C++
/// `get_new_files_from_iceberg` free function in `compactor_base`.
pub async fn get_new_files_from_iceberg(
    engine: &QueryEngine,
    iceberg: &IcebergClient,
    namespace: &str,
    table_name: &str,
    last_synced_snapshot: &mut i64,
    synced_files: &HashSet<String>,
) -> IcebergSyncResult {
    let mut result = IcebergSyncResult {
        data_files: Vec::new(),
        delete_files: Vec::new(),
    };

    let table_json = match iceberg.load_table(namespace, table_name).await {
        Ok(j) => j,
        Err(e) => {
            log(&format!("[SYNC]   {table_name} ERROR: {e}"));
            return result;
        }
    };

    let Some(metadata) = table_json.get("metadata") else {
        log(&format!("[SYNC]   {table_name}: no metadata in response"));
        return result;
    };

    let snapshot_id = metadata
        .get("current-snapshot-id")
        .and_then(|v| v.as_i64())
        .unwrap_or(-1);

    if snapshot_id == -1 || snapshot_id == *last_synced_snapshot {
        return result;
    }

    log(&format!("[SYNC]   {table_name}: syncing snapshot {snapshot_id}"));

    let mut manifest_list_path = String::new();
    if let Some(snapshots) = metadata.get("snapshots").and_then(|v| v.as_array()) {
        for snap in snapshots {
            if snap.get("snapshot-id").and_then(|v| v.as_i64()) == Some(snapshot_id) {
                manifest_list_path = snap
                    .get("manifest-list")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                break;
            }
        }
    }

    if manifest_list_path.is_empty() {
        log(&format!("[SYNC]   {table_name}: no manifest-list path"));
        return result;
    }

    log(&format!("[SYNC]     manifest-list: {manifest_list_path}"));

    let read_func = if manifest_list_path.contains(".avro") {
        "read_avro"
    } else {
        "read_parquet"
    };
    let sql = format!("SELECT manifest_path FROM {read_func}('{manifest_list_path}')");
    log(&format!("[SYNC]     SQL: {sql}"));

    let manifest_paths: Vec<String> = match engine.execute(&sql) {
        Ok(qr) => qr
            .rows
            .into_iter()
            .filter_map(|row| row.into_iter().next())
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        Err(e) => {
            log(&format!("[SYNC]     manifest list read ERROR: {e}"));
            return result;
        }
    };
    log(&format!("[SYNC]     found {} manifests", manifest_paths.len()));

    for manifest_path in &manifest_paths {
        let func = if manifest_path.contains(".avro") {
            "read_avro"
        } else {
            "read_parquet"
        };
        let sql = format!("SELECT data_file.file_path FROM {func}('{manifest_path}')");
        let rows = match engine.execute(&sql) {
            Ok(qr) => qr.rows,
            Err(e) => {
                log(&format!("[SYNC]     manifest read ERROR {manifest_path}: {e}"));
                continue;
            }
        };
        for row in rows {
            let Some(file_path) = row.into_iter().next().and_then(|v| v.as_str().map(str::to_string)) else {
                continue;
            };
            if synced_files.contains(&file_path) {
                continue;
            }
            let is_delete = file_path.contains("delete") || file_path.contains("equality");
            if is_delete {
                result.delete_files.push(file_path);
            } else {
                result.data_files.push(file_path);
            }
        }
    }

    log(&format!(
        "[SYNC]     found {} data files, {} delete files",
        result.data_files.len(),
        result.delete_files.len()
    ));

    *last_synced_snapshot = snapshot_id;
    result
}

/// Download a single S3 parquet file to a local path via DuckDB's
/// `httpfs`-backed `read_parquet` + `COPY`. This is the path both V3.2 and
/// V4 actually use (the curl-based `IcebergClient::download_file` in C++
/// was dead code - see the note in `iceberg_client.rs`).
///
/// Writes to a `.tmp`-suffixed sibling first and renames into place once
/// `COPY` finishes, so a killed/crashed process never leaves a truncated
/// file at `local_path`. Without this, `file_exists_locally` (which only
/// checks path existence, not validity) would treat a half-written file
/// as already downloaded on the next run and never retry it - this is
/// exactly what the original C++ `download_file` did, and it's how a
/// killed run can produce "No magic bytes found" / "too small to be a
/// Parquet file" errors during a later cold start.
pub fn download_file(engine: &QueryEngine, s3_path: &str, local_path: &Path) -> Result<()> {
    if let Some(parent) = local_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = local_path.with_extension("parquet.tmp");
    let sql = format!(
        "COPY (SELECT * FROM read_parquet('{s3_path}')) TO '{}' (FORMAT PARQUET)",
        tmp_path.display()
    );
    let result = engine.execute_statement(&sql);
    match result {
        Ok(()) => {
            std::fs::rename(&tmp_path, local_path)?;
            Ok(())
        }
        Err(e) => {
            // Best-effort cleanup of a partial/failed download; do not let a
            // stray tmp file linger and get picked up as real data.
            std::fs::remove_file(&tmp_path).ok();
            Err(e)
        }
    }
}

/// Check whether `filename` already exists in a partition's `incoming` /
/// `incoming_deletes` or `archived` subdirectory, so sync doesn't
/// re-download files it already fetched in a previous run.
pub fn file_exists_locally(partition_dir: &Path, filename: &str, is_delete_file: bool) -> bool {
    let incoming = if is_delete_file {
        partition_dir.join("incoming_deletes").join(filename)
    } else {
        partition_dir.join("incoming").join(filename)
    };
    if incoming.exists() {
        return true;
    }
    partition_dir.join("archived").join(filename).exists()
}

/// Small helper shared by both strategies: log a byte size using the
/// canonical formatter.
pub fn log_bytes(bytes: i64) -> String {
    format_bytes(bytes)
}

/// Re-export `now_str` for call sites that only import `partition::*`.
pub fn timestamp() -> String {
    now_str()
}
