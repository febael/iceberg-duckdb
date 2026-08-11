//! Per-tenant sync state, persisted to `<client>/.compactor_state.json`.
//!
//! This is the compactor's own bookkeeping and nothing else reads it. The
//! query server deliberately does not (see `core::layout`'s module doc):
//! depending on it would make a crashed compactor able to break queries.
//!
//! What it buys is restart cost. Without it, a restarted compactor has no
//! record of which Iceberg files it already pulled, and `synced_files` starts
//! empty -- so every file in the current snapshot looks new. The download
//! itself is skipped (`file_exists_locally` catches it), but the manifest
//! walk and the per-file existence check are paid again for the whole table,
//! which on `installations` is thousands of entries.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableState {
    #[serde(default = "minus_one")]
    pub last_synced_snapshot: i64,
    #[serde(default)]
    pub partition_key: String,
    /// S3 paths already pulled. Bounded by the table's live file count, since
    /// compaction removes entries when it archives their local copies.
    #[serde(default)]
    pub synced_files: HashSet<String>,
}

fn minus_one() -> i64 {
    -1
}

impl TableState {
    pub fn new() -> Self {
        Self {
            last_synced_snapshot: -1,
            partition_key: String::new(),
            synced_files: HashSet::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompactorState {
    #[serde(default)]
    pub tables: HashMap<String, TableState>,
    /// Unix seconds of the last completed pass of each kind. Used to decide
    /// what's due after a restart, so a restart loop can't starve MAJOR by
    /// resetting its clock every time.
    #[serde(default)]
    pub last_sync_unix: u64,
    #[serde(default)]
    pub last_minor_unix: u64,
    #[serde(default)]
    pub last_major_unix: u64,
    #[serde(default)]
    pub sync_count: u64,
    #[serde(default)]
    pub minor_count: u64,
    #[serde(default)]
    pub major_count: u64,
}

impl CompactorState {
    /// Load state, tolerating both a missing and a corrupt file.
    ///
    /// Corrupt is tolerated here (unlike the QoS file, which errors) because
    /// the consequence differs: a lost QoS file silently downgrades a
    /// customer's policy, while lost sync state only costs one redundant
    /// manifest walk. Refusing to start a tenant over that would be worse
    /// than the loss.
    pub fn load(path: &Path) -> Self {
        let Ok(text) = std::fs::read_to_string(path) else {
            return Self::default();
        };
        match serde_json::from_str(&text) {
            Ok(s) => s,
            Err(e) => {
                crate::log!(
                    "[STATE] {} is corrupt ({e}) - starting from empty state; \
                     the next sync will re-walk manifests but will not re-download files"
                    , path.display()
                );
                Self::default()
            }
        }
    }

    /// Write atomically. A torn state file is the one way this could actually
    /// hurt: a half-written `synced_files` that happens to parse would make
    /// the compactor think it had files it doesn't.
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_string(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn table_mut(&mut self, name: &str) -> &mut TableState {
        self.tables.entry(name.to_string()).or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_corruption_tolerance() {
        let dir = std::env::temp_dir().join(format!("cv2-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".compactor_state.json");

        let mut s = CompactorState::default();
        s.table_mut("users").last_synced_snapshot = 42;
        s.table_mut("users").synced_files.insert("s3://a.parquet".into());
        s.major_count = 3;
        s.save(&path).unwrap();

        let back = CompactorState::load(&path);
        assert_eq!(back.tables["users"].last_synced_snapshot, 42);
        assert_eq!(back.major_count, 3);
        assert!(back.tables["users"].synced_files.contains("s3://a.parquet"));

        // Corrupt file must degrade to empty, not panic or error out.
        std::fs::write(&path, "{{{ not json").unwrap();
        assert!(CompactorState::load(&path).tables.is_empty());

        // Missing file likewise.
        std::fs::remove_file(&path).unwrap();
        assert_eq!(CompactorState::load(&path).major_count, 0);

        std::fs::remove_dir_all(&dir).ok();
    }
}
