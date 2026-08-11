//! The on-disk contract between the two services.
//!
//! SPEC §3 says the compactor and the query server communicate "through the
//! filesystem", with no tight coupling. That only works if both agree
//! exactly on the layout and on which files a given freshness level reads.
//! Putting that agreement in one module, used by both binaries, is what
//! keeps "no tight coupling" from decaying into "two subtly different
//! implementations of the same glob".
//!
//! Layout (SPEC §1, with `incoming_deletes`/`archived_deletes` added because
//! the monolith already produced them and dropping them would lose delete
//! information):
//!
//! ```text
//! <data_root>/
//!   <client>/
//!     .compactor_state.json     sync state: per-table snapshot + synced files
//!     .qos_config.json          per-tenant policy (see core::config)
//!     users/
//!       <partition_key>=<value>/
//!         current -> v00001M    symlink, atomically switched
//!         v00001M/
//!           base.parquet        compacted base
//!           delta.parquet       recent changes (may be absent)
//!           deletes.parquet     accumulated delete keys (may be absent)
//!         incoming/             synced from Iceberg, not yet compacted
//!         incoming_deletes/
//!         archived/             post-compaction, safe to delete
//!         archived_deletes/
//!     installations/
//!       ...
//! ```
//!
//! ## Why the read side is glob-based and not state-based
//!
//! The query server never reads `.compactor_state.json` to decide what to
//! query. It globs the filesystem. That is deliberate: SPEC §3 requires the
//! query server to keep working when the compactor is down, and a state
//! file written by a process that died mid-write would be exactly the wrong
//! thing to depend on. The `current` symlink plus "does this file exist" is
//! the whole protocol, and both are atomic.

use std::path::{Path, PathBuf};

use crate::core::config::Freshness;

/// Resolved paths for one tenant.
#[derive(Debug, Clone)]
pub struct TenantLayout {
    pub client: String,
    pub root: PathBuf,
}

impl TenantLayout {
    pub fn new(data_root: &Path, client: &str) -> Self {
        Self {
            client: client.to_string(),
            root: data_root.join(client),
        }
    }

    pub fn state_file(&self) -> PathBuf {
        self.root.join(".compactor_state.json")
    }

    pub fn qos_file(&self) -> PathBuf {
        self.root.join(".qos_config.json")
    }

    pub fn table_dir(&self, table: &str) -> PathBuf {
        self.root.join(table)
    }

    pub fn partition_dir(&self, table: &str, partition_key: &str, partition_value: &str) -> PathBuf {
        self.table_dir(table)
            .join(format!("{partition_key}={partition_value}"))
    }

    /// Tables that actually have a directory on disk. This is what the query
    /// server enumerates, since it must not assume the compactor got as far
    /// as every table in the tenant's configured list.
    pub fn discover_tables(&self) -> Vec<String> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.root) else {
            return out;
        };
        for entry in entries.flatten() {
            if !entry.path().is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            // Dot-directories are service bookkeeping, never tables.
            if name.starts_with('.') {
                continue;
            }
            out.push(name);
        }
        out.sort();
        out
    }

    /// Partition directories (`key=value`) present for a table.
    pub fn discover_partitions(&self, table: &str) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(self.table_dir(table)) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name.contains('=') {
                out.push(path);
            }
        }
        out.sort();
        out
    }
}

/// Which of the three file classes exist somewhere under a table. Used to
/// build a `read_parquet` list that never contains a pattern matching zero
/// files.
///
/// This check is not an optimization, it is a correctness requirement:
/// DuckDB's `read_parquet([...])` fails the *entire call* if any one glob in
/// the list matches nothing. Including `delta.parquet` before the first
/// MINOR pass has produced one therefore breaks every query against that
/// table rather than quietly returning base-only data. The monolith learned
/// this the hard way; the comment is preserved here because the failure mode
/// is invisible from the SQL.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableStructure {
    pub has_base: bool,
    pub has_delta: bool,
    pub has_deletes: bool,
    pub has_incoming: bool,
}

impl TableStructure {
    pub fn is_empty(&self) -> bool {
        !self.has_base && !self.has_delta && !self.has_incoming
    }
}

/// Scan a table directory to decide which file classes a glob may safely
/// include.
///
/// # Why `base` and `delta` require EVERY partition to have them
///
/// A pattern like `<table>/*/current/delta.parquet` expands to exactly the
/// partitions that have a delta *right now*. DuckDB raises an error only when a
/// pattern matches **zero** files; a pattern matching *some* is a silent
/// subset. So "any partition has a delta" is the wrong test: with 4 partitions
/// where 3 have deltas, the delta pattern contributes 3 partitions' worth of
/// rows while the base pattern contributes 4, and the result is a plausible
/// number that is simply wrong.
///
/// That is not hypothetical. `tests/concurrent_safety.py` caught it as a count
/// of 150,000 against a true 200,000 -- exactly one partition of four missing --
/// while MAJOR was retiring deltas partition by partition. It survived three
/// earlier runs of the same test before appearing, which is what a narrow race
/// looks like.
///
/// Requiring universality makes the glob all-or-nothing: either every partition
/// contributes a delta or none does, and the answer is correct in both cases
/// (a partition mid-compaction has already folded its delta into its base, so
/// dropping the delta class loses no rows -- it only loses freshness, briefly).
///
/// `has_incoming` keeps "any" semantics on purpose: `incoming/*.parquet` is
/// extra, unmerged data that is *additive* per partition, never a substitute
/// for rows counted elsewhere, so a partial match under-reports freshness
/// rather than losing committed rows.
pub fn scan_table_structure(table_dir: &Path) -> TableStructure {
    let Ok(entries) = std::fs::read_dir(table_dir) else {
        return TableStructure::default();
    };

    let mut partitions = 0usize;
    let mut with_base = 0usize;
    let mut with_delta = 0usize;
    let mut with_deletes = 0usize;
    let mut any_incoming = false;

    for partition in entries.flatten() {
        let path = partition.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = partition.file_name().to_str().map(str::to_string) else {
            continue;
        };
        // Only `key=value` directories are partitions; version dirs and
        // bookkeeping are not, and counting them would make universality
        // impossible to satisfy.
        if !name.contains('=') {
            continue;
        }
        partitions += 1;

        let current = path.join("current");
        // `exists()` follows the symlink, which is what a reader does too.
        if current.join("base.parquet").exists() {
            with_base += 1;
        }
        if current.join("delta.parquet").exists() {
            with_delta += 1;
        }
        if current.join("deletes.parquet").exists() {
            with_deletes += 1;
        }
        if !any_incoming && dir_has_parquet(&path.join("incoming")) {
            any_incoming = true;
        }
    }

    if partitions == 0 {
        return TableStructure::default();
    }

    TableStructure {
        has_base: with_base == partitions,
        has_delta: with_delta == partitions,
        // Deletes are an anti-join, so a partial match cannot invent or lose
        // committed rows -- it can only under-apply deletions for one partition
        // for a moment. Universality is still required, because an anti-join
        // that silently covers a subset is a correctness surprise, and the
        // all-or-nothing rule is easier to reason about than a per-class
        // exception.
        has_deletes: with_deletes == partitions,
        has_incoming: any_incoming,
    }
}

pub fn dir_has_parquet(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries
        .flatten()
        .any(|e| e.path().extension().map(|x| x == "parquet").unwrap_or(false))
}

pub fn list_parquet(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.path().extension().map(|x| x == "parquet").unwrap_or(false) {
                out.push(entry.path());
            }
        }
    }
    out.sort();
    out
}

pub fn count_parquet(dir: &Path) -> usize {
    list_parquet(dir).len()
}

/// One readable file class, with the generation it belongs to.
///
/// `generation` ascends with recency (base=0, delta=1, incoming=2) and is the
/// stand-in for Iceberg's data sequence number, which the local parquet copies
/// do not carry. It is what makes both correctness rules below expressible.
#[derive(Debug, Clone)]
pub struct ReadSource {
    pub pattern: String,
    pub generation: u32,
}

/// The file classes a given freshness level reads for one table, filtered down
/// to those that actually match a file.
///
/// Ordering is base, then delta, then incoming. It matters for
/// `union_by_name`: DuckDB takes the first file's schema as the reference,
/// and `base.parquet` is the one guaranteed to carry the full column set
/// (an incoming Iceberg data file may not).
pub fn read_sources(
    table_dir: &Path,
    freshness: Freshness,
    structure: TableStructure,
) -> Vec<ReadSource> {
    let mut sources = Vec::new();
    if structure.has_base {
        sources.push(ReadSource {
            pattern: table_dir
                .join("*")
                .join("current")
                .join("base.parquet")
                .to_string_lossy()
                .to_string(),
            generation: 0,
        });
    }
    if freshness != Freshness::Low && structure.has_delta {
        sources.push(ReadSource {
            pattern: table_dir
                .join("*")
                .join("current")
                .join("delta.parquet")
                .to_string_lossy()
                .to_string(),
            generation: 1,
        });
    }
    if freshness == Freshness::High && structure.has_incoming {
        sources.push(ReadSource {
            pattern: table_dir
                .join("*")
                .join("incoming")
                .join("*.parquet")
                .to_string_lossy()
                .to_string(),
            generation: 2,
        });
    }
    sources
}

/// Backwards-compatible view of [`read_sources`] for callers that only need
/// the patterns (diagnostics, tests).
pub fn read_patterns(table_dir: &Path, freshness: Freshness, structure: TableStructure) -> Vec<String> {
    read_sources(table_dir, freshness, structure)
        .into_iter()
        .map(|s| s.pattern)
        .collect()
}

pub fn deletes_pattern(table_dir: &Path) -> String {
    table_dir
        .join("*")
        .join("current")
        .join("deletes.parquet")
        .to_string_lossy()
        .to_string()
}

/// Default primary keys per table, used for the delete anti-join.
///
/// Hardcoded, exactly as the monolith had it, and the reason is worth
/// stating rather than hiding: Iceberg's REST metadata does expose
/// `identifier-field-ids`, but the local parquet copies the query server
/// reads have no such metadata, and the query server is not allowed to call
/// Polaris in one-shot local modes (that's the entire point of those modes).
/// So the key has to come from somewhere local. A per-tenant override
/// belongs in the QoS file when a second tenant shape appears; until then a
/// wrong guess here is better caught by this comment than by a silent
/// mis-join.
pub fn default_primary_keys(table: &str) -> Vec<String> {
    match table {
        "users" => vec!["user_id".to_string()],
        "installations" => vec!["iid".to_string()],
        // Append-only in this pipeline: no upserts, therefore no equality
        // deletes, therefore no anti-join needed.
        "events" => vec![],
        _ => vec!["id".to_string()],
    }
}

/// Build the `SELECT` that reconstructs one table's current rows from the
/// local parquet layout: the freshness-selected files, deduplicated by primary
/// key, with equality deletes applied.
///
/// Returns `None` when the table has no readable files at all, so callers skip
/// it instead of registering a view that errors on first use.
///
/// # The two merge-on-read rules, and why the obvious query gets both wrong
///
/// The naive version -- union everything, anti-join the delete keys -- is what
/// the monolith did, and it is wrong twice. Reconstructing an Iceberg
/// merge-on-read table needs both of these:
///
/// **1. Deduplicate by primary key, newest generation wins.** An upsert writes
/// the updated row into a *new* data file without removing the old one, so a
/// key present in both `base` and `delta` is one row, not two. Without this,
/// `count(*)` over a table with 50 updated users reports 50 rows too many, and
/// any join against it double-counts them. This is also why views mode and
/// tables mode agree only once both build from this same SQL.
///
/// **2. A delete applies only to rows older than the delete.** An Iceberg
/// equality delete suppresses matching rows in data files with a *lower*
/// sequence number; it is not a statement that the key is gone forever. So a
/// key that was deleted and later re-inserted (the delete lands in `deletes`,
/// the re-insert in `delta`) must survive. Anti-joining the whole union
/// deletes it again, silently losing a live row -- the kind of bug that
/// surfaces as a customer's user count drifting down over days.
///
/// Local parquet copies carry no sequence numbers, so `generation` (base=0 <
/// delta=1 < incoming=2) stands in for one. That is exact for the layout this
/// compactor writes, because the generations *are* written in that order.
///
/// The columns `__gen` and `__rn` are internal and always projected away, so
/// `SELECT *` against the resulting view returns exactly the table's own
/// columns.
pub fn table_select_sql(table_dir: &Path, table: &str, freshness: Freshness) -> Option<String> {
    let structure = scan_table_structure(table_dir);
    let sources = read_sources(table_dir, freshness, structure);
    if sources.is_empty() {
        return None;
    }

    let keys = default_primary_keys(table);
    let deletes = if structure.has_deletes {
        Some(deletes_pattern(table_dir))
    } else {
        None
    };
    // Table-wide read: the glob spans partition directories, so the columns
    // derived from them are wanted.
    Some(merge_select_sql(&sources, deletes.as_deref(), &keys, HivePartitioning::Derive))
}

/// Whether a `read_parquet` call should let DuckDB derive columns from
/// `key=value` directory names.
///
/// This is an explicit parameter rather than always-on because the two call
/// sites genuinely differ, and getting it wrong is not cosmetic:
///
/// * **Table-wide reads** glob across `.../slot_bucket=*/current/...` and DO
///   want it, so `slot_bucket` is available for partition pruning even when a
///   file doesn't physically store the column.
/// * **Single-partition reads** (the compactor's MAJOR) are already inside
///   `slot_bucket=0/`, whose files *do* store the column. Enabling hive
///   partitioning there makes DuckDB inject a second `slot_bucket` derived
///   from the path, and merging the two column statistics crashes DuckDB
///   1.5.5 outright: `Assertion failed: (stats.GetType() == other.GetType()),
///   numeric_stats.cpp:41`. It is a hard process abort, not an error a
///   compaction pass could catch and report, which is why this is a parameter
///   and not a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HivePartitioning {
    /// Derive partition columns from directory names (table-wide globs).
    Derive,
    /// Read only what the files contain (single-partition reads).
    FilesOnly,
}

impl HivePartitioning {
    fn as_sql(&self) -> &'static str {
        match self {
            HivePartitioning::Derive => "true",
            HivePartitioning::FilesOnly => "false",
        }
    }
}

/// The merge itself, over an explicit source list.
///
/// Shared by the query server's views/tables and the compactor's MAJOR pass.
/// Sharing it is not tidiness: if MAJOR merged rows by different rules than
/// the views read them, a query's answer would change depending on whether
/// compaction had run, which from the outside is indistinguishable from data
/// loss. One function means that cannot drift.
pub fn merge_select_sql(
    sources: &[ReadSource],
    deletes: Option<&str>,
    keys: &[String],
    hive: HivePartitioning,
) -> String {
    let hive_sql = hive.as_sql();
    let read = |pattern: &str| {
        format!("read_parquet(['{pattern}'], hive_partitioning={hive_sql}, union_by_name=true)")
    };

    // Append-only table (events): no key means no upserts, therefore no
    // duplicate keys to resolve and no equality deletes to apply. Plain
    // concatenation is the correct and cheapest answer -- a dedup here would
    // actively destroy rows that are legitimately identical.
    if keys.is_empty() {
        let quoted: Vec<String> = sources.iter().map(|s| format!("'{}'", s.pattern)).collect();
        return format!(
            "SELECT * FROM read_parquet([{}], hive_partitioning={hive_sql}, union_by_name=true)",
            quoted.join(", ")
        );
    }

    // Single generation and no deletes: nothing to resolve, so skip the window
    // function entirely. Worth the branch because this is the steady state
    // right after a MAJOR, and a `row_number()` over a whole table is not free.
    if sources.len() == 1 && deletes.is_none() {
        return format!("SELECT * FROM {}", read(&sources[0].pattern));
    }

    let tagged: Vec<String> = sources
        .iter()
        .map(|s| {
            format!(
                "SELECT *, {} AS __gen FROM {}",
                s.generation,
                read(&s.pattern)
            )
        })
        .collect();
    // UNION ALL BY NAME, not UNION ALL: delta/incoming files may present
    // columns in a different order than base, and positional union would
    // silently interleave values into the wrong columns.
    let union = tagged.join(" UNION ALL BY NAME ");

    let key_list = keys.join(", ");
    let deduped = format!(
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY {key_list} ORDER BY __gen DESC) AS __rn FROM ({union})) WHERE __rn = 1"
    );

    match deletes {
        None => format!("SELECT m.* EXCLUDE (__gen, __rn) FROM ({deduped}) m"),
        Some(delete_pattern) => {
            let cond: Vec<String> = keys.iter().map(|k| format!("d.{k} = m.{k}")).collect();
            // `m.__gen = 0` is rule 2: only a row that survived from `base` can
            // be suppressed by an accumulated delete. A winning row from
            // delta/incoming is newer than any delete already folded into
            // `deletes.parquet`.
            format!(
                "SELECT m.* EXCLUDE (__gen, __rn) FROM ({deduped}) m \
                 WHERE NOT (m.__gen = 0 AND EXISTS (SELECT 1 FROM read_parquet('{delete_pattern}', union_by_name=true) d WHERE {}))",
                cond.join(" AND ")
            )
        }
    }
}

/// Merge SQL for one partition directory's `current/` files, for the
/// compactor's MAJOR pass.
///
/// Returns `None` when there is nothing to merge, which the caller treats as
/// "skip this partition" rather than an error.
pub fn partition_merge_sql(current_dir: &Path, keys: &[String]) -> Option<String> {
    let mut sources = Vec::new();
    for (name, generation) in [("base.parquet", 0u32), ("delta.parquet", 1)] {
        let p = current_dir.join(name);
        if p.exists() {
            sources.push(ReadSource {
                pattern: p.to_string_lossy().to_string(),
                generation,
            });
        }
    }
    if sources.is_empty() {
        return None;
    }
    let deletes = current_dir.join("deletes.parquet");
    let deletes = if deletes.exists() {
        Some(deletes.to_string_lossy().to_string())
    } else {
        None
    };
    // Single-partition read: the files already carry the partition column, so
    // deriving it again would duplicate it (and abort DuckDB).
    Some(merge_select_sql(&sources, deletes.as_deref(), keys, HivePartitioning::FilesOnly))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cv2-layout-{name}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn touch(p: &Path) {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, b"x").unwrap();
    }

    #[test]
    fn structure_scan_and_patterns() {
        let root = scratch("scan");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        touch(&table.join("slot_bucket=0").join("current").join("delta.parquet"));
        touch(&table.join("slot_bucket=0").join("incoming").join("a.parquet"));

        let s = scan_table_structure(&table);
        assert!(s.has_base && s.has_delta && s.has_incoming && !s.has_deletes);

        // low = base only; normal adds delta; high adds incoming.
        assert_eq!(read_patterns(&table, Freshness::Low, s).len(), 1);
        assert_eq!(read_patterns(&table, Freshness::Normal, s).len(), 2);
        assert_eq!(read_patterns(&table, Freshness::High, s).len(), 3);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn absent_classes_are_never_globbed() {
        // The correctness case: with no delta on disk, `normal` must not
        // emit a delta pattern, or read_parquet fails the whole call.
        let root = scratch("absent");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        let s = scan_table_structure(&table);
        let pats = read_patterns(&table, Freshness::Normal, s);
        assert_eq!(pats.len(), 1);
        assert!(!pats[0].contains("delta"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_class_present_in_only_some_partitions_is_excluded() {
        // The silent-row-loss regression: `*/current/delta.parquet` expands to
        // only the partitions that have a delta, and DuckDB does not consider a
        // partial glob match an error. Including the class when 3 of 4
        // partitions have it would count 3 partitions of delta against 4 of
        // base. Caught in the wild by tests/concurrent_safety.py as 150,000
        // rows where 200,000 was correct.
        let root = scratch("partial-class");
        let table = root.join("users");
        for p in 0..4 {
            let cur = table.join(format!("slot_bucket={p}")).join("current");
            touch(&cur.join("base.parquet"));
            // Only 3 of the 4 get a delta.
            if p < 3 {
                touch(&cur.join("delta.parquet"));
            }
        }

        let s = scan_table_structure(&table);
        assert!(s.has_base, "all four partitions have a base");
        assert!(
            !s.has_delta,
            "delta must be excluded while only 3 of 4 partitions have one"
        );

        let pats = read_patterns(&table, Freshness::Normal, s);
        assert_eq!(pats.len(), 1, "only the base pattern is safe here: {pats:?}");
        assert!(pats[0].contains("base.parquet"));

        // Once the fourth partition catches up, the class becomes usable.
        touch(&table.join("slot_bucket=3").join("current").join("delta.parquet"));
        let s = scan_table_structure(&table);
        assert!(s.has_delta, "delta is safe once every partition has one");
        assert_eq!(read_patterns(&table, Freshness::Normal, s).len(), 2);

        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn incoming_keeps_any_semantics() {
        // incoming/* is additive per partition, never a substitute for rows
        // counted elsewhere, so a partial match under-reports freshness rather
        // than losing committed rows -- and requiring universality would make
        // freshness=high useless in the common case where one partition happens
        // to have new files.
        let root = scratch("incoming-any");
        let table = root.join("users");
        for p in 0..3 {
            touch(&table.join(format!("slot_bucket={p}")).join("current").join("base.parquet"));
        }
        touch(&table.join("slot_bucket=0").join("incoming").join("new.parquet"));
        let s = scan_table_structure(&table);
        assert!(s.has_incoming, "one partition with incoming files is enough");
        assert_eq!(read_patterns(&table, Freshness::High, s).len(), 2);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn version_directories_are_not_counted_as_partitions() {
        // Universality is only satisfiable if the denominator counts partitions
        // and nothing else; a stray `v00001M` at table level must not make it
        // permanently unreachable.
        let root = scratch("denominator");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        std::fs::create_dir_all(table.join("v00001M")).unwrap();
        std::fs::create_dir_all(table.join("archived")).unwrap();
        let s = scan_table_structure(&table);
        assert!(s.has_base, "the non-partition directories must be ignored");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn delete_antijoin_only_when_deletes_exist() {
        let root = scratch("deletes");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        let sql = table_select_sql(&table, "users", Freshness::Normal).unwrap();
        assert!(!sql.contains("NOT EXISTS"));

        touch(&table.join("slot_bucket=0").join("current").join("deletes.parquet"));
        let sql = table_select_sql(&table, "users", Freshness::Normal).unwrap();
        assert!(sql.contains("EXISTS") && sql.contains("d.user_id = m.user_id"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn events_has_no_antijoin_even_with_deletes() {
        // events is append-only: a primary-key anti-join would be wrong,
        // not just wasteful.
        let root = scratch("events");
        let table = root.join("events");
        touch(&table.join("evt_day=1").join("current").join("base.parquet"));
        touch(&table.join("evt_day=1").join("current").join("deletes.parquet"));
        let sql = table_select_sql(&table, "events", Freshness::Normal).unwrap();
        assert!(!sql.contains("NOT EXISTS"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn empty_table_yields_no_sql() {
        let root = scratch("empty");
        let table = root.join("users");
        std::fs::create_dir_all(&table).unwrap();
        assert!(table_select_sql(&table, "users", Freshness::Normal).is_none());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn multi_generation_reads_deduplicate_by_key() {
        // Rule 1: base+delta must not double-count an updated key.
        let root = scratch("dedup");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        touch(&table.join("slot_bucket=0").join("current").join("delta.parquet"));
        let sql = table_select_sql(&table, "users", Freshness::Normal).unwrap();
        assert!(sql.contains("row_number() OVER (PARTITION BY user_id ORDER BY __gen DESC)"));
        assert!(sql.contains("__rn = 1"));
        // Internal columns must never leak to the caller's `SELECT *`.
        assert!(sql.contains("EXCLUDE (__gen, __rn)"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn deletes_apply_only_to_base_generation() {
        // Rule 2: a key deleted then re-inserted into delta must survive, so
        // the anti-join is gated on __gen = 0.
        let root = scratch("gen-gate");
        let table = root.join("users");
        let cur = table.join("slot_bucket=0").join("current");
        touch(&cur.join("base.parquet"));
        touch(&cur.join("delta.parquet"));
        touch(&cur.join("deletes.parquet"));
        let sql = table_select_sql(&table, "users", Freshness::Normal).unwrap();
        assert!(
            sql.contains("NOT (m.__gen = 0 AND EXISTS"),
            "deletes must be gated on generation, got: {sql}"
        );
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn single_generation_skips_the_window_function() {
        // The post-MAJOR steady state should not pay for a row_number().
        let root = scratch("fast-path");
        let table = root.join("users");
        touch(&table.join("slot_bucket=0").join("current").join("base.parquet"));
        let sql = table_select_sql(&table, "users", Freshness::Normal).unwrap();
        assert!(!sql.contains("row_number"), "unexpected window fn: {sql}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn append_only_table_never_dedups() {
        // events rows are legitimately identical; a dedup would delete data.
        let root = scratch("append");
        let table = root.join("events");
        let cur = table.join("evt_day=1").join("current");
        touch(&cur.join("base.parquet"));
        touch(&cur.join("delta.parquet"));
        let sql = table_select_sql(&table, "events", Freshness::Normal).unwrap();
        assert!(!sql.contains("row_number") && !sql.contains("__gen"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn partition_merge_matches_the_read_path() {
        // The compactor's MAJOR and the query server's view must be built by
        // the same rules; both go through merge_select_sql, so both must show
        // the dedup and the generation-gated delete.
        let root = scratch("major");
        let cur = root.join("plt=2").join("current");
        touch(&cur.join("base.parquet"));
        touch(&cur.join("delta.parquet"));
        touch(&cur.join("deletes.parquet"));
        let keys = default_primary_keys("installations");
        let sql = partition_merge_sql(&cur, &keys).unwrap();
        assert!(sql.contains("row_number() OVER (PARTITION BY iid"));
        assert!(sql.contains("NOT (m.__gen = 0 AND EXISTS"));
        // And nothing to merge yields None, not an empty query.
        assert!(partition_merge_sql(&root.join("nope"), &keys).is_none());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn discover_skips_dot_dirs() {
        let root = scratch("discover");
        let layout = TenantLayout::new(&root, "acme");
        std::fs::create_dir_all(layout.table_dir("users")).unwrap();
        std::fs::create_dir_all(layout.root.join(".hidden")).unwrap();
        assert_eq!(layout.discover_tables(), vec!["users".to_string()]);
        std::fs::remove_dir_all(&root).ok();
    }
}
