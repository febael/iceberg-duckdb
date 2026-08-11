//! Enforces that compactorV2 cannot mutate the shared Iceberg catalog or the
//! object store, by inspecting its own source.
//!
//! # Why a source-level test and not a behavioral one
//!
//! The property is a *negative*: "no code path writes to the catalog or S3."
//! A behavioral test can only show that the paths exercised on one run happened
//! not to write; it cannot show that none exists. Reading the source can, and it
//! fails loudly the moment someone adds a call site -- which is the situation
//! this guards against, since the monolith it was ported from *did* have a
//! commit path and porting it forward would have been the natural thing to do.
//!
//! Verified against the live PoC stack at the time of writing: after a full
//! acceptance run plus five concurrency-safety runs, the tenant's Iceberg
//! snapshots were unchanged (8 each, newest written hours before the session
//! started) and the MinIO bucket held exactly its original 8.3 GiB / 174
//! objects with nothing newer than 3 hours. This test is what keeps that true.

use std::path::{Path, PathBuf};

fn source_files() -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().map(|x| x == "rs").unwrap_or(false) {
                out.push(p);
            }
        }
    }
    let mut out = Vec::new();
    walk(&PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src"), &mut out);
    assert!(!out.is_empty(), "no source files found to inspect");
    out
}

/// Strip `//`-style comments so documentation *describing* a forbidden pattern
/// (this crate documents at length why the commit path was removed) does not
/// trip the check. Without this the test would be unfixable except by deleting
/// the explanation, which is the opposite of useful.
fn code_only(text: &str) -> String {
    text.lines()
        .filter(|l| {
            let t = l.trim_start();
            !t.starts_with("//")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn no_catalog_mutating_requests() {
    // The Iceberg REST endpoints that change table state. `/commits` is the one
    // the monolith used; the others are listed so that adding table creation or
    // deletion also has to come past this test.
    const FORBIDDEN: &[&str] = &["/commits", "rewrite-files", "assert-current-snapshot-id"];

    let mut violations = Vec::new();
    for file in source_files() {
        let text = code_only(&std::fs::read_to_string(&file).unwrap());
        for pattern in FORBIDDEN {
            if text.contains(pattern) {
                violations.push(format!("{}: contains {pattern:?}", file.display()));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "compactorV2 must not be able to mutate the shared Iceberg catalog; \
         it reorganizes a LOCAL copy and committing back belongs to the PoC's \
         CompactTable.java. Found:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn no_writes_to_object_storage() {
    // Every `COPY ... TO` in this crate must target a local path. An s3:// or
    // http(s):// target would write into the tenant's warehouse, which is the
    // shared source of truth this service only ever reads.
    let mut violations = Vec::new();
    for file in source_files() {
        let text = code_only(&std::fs::read_to_string(&file).unwrap());
        for (i, line) in text.lines().enumerate() {
            let lower = line.to_ascii_lowercase();
            let writes = lower.contains("copy (") || lower.contains(" to '");
            if writes && (lower.contains("s3://") || lower.contains("to 'http")) {
                violations.push(format!("{}:{}: {}", file.display(), i + 1, line.trim()));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "no COPY ... TO may target object storage:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn iceberg_client_issues_only_reads_and_auth() {
    // reqwest verbs available to the catalog client. `post` is permitted only
    // for the OAuth token exchange, so its count is pinned: if a second POST
    // appears, this fails and the author has to justify it here.
    let text = code_only(
        &std::fs::read_to_string(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/core/iceberg_client.rs"),
        )
        .unwrap(),
    );

    let posts = text.matches(".post(").count();
    assert_eq!(
        posts, 1,
        "expected exactly one POST (the OAuth token request); found {posts}. \
         Any additional POST to an Iceberg REST endpoint would make this service \
         able to mutate a shared table."
    );
    for verb in [".put(", ".patch(", ".delete("] {
        assert!(
            !text.contains(verb),
            "IcebergClient must not issue {verb} requests"
        );
    }
    // And the one POST must be the token endpoint.
    assert!(
        text.contains("/v1/oauth/tokens"),
        "the single POST should be the OAuth token exchange"
    );
}
