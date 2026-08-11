//! Library root for compactorV2.
//!
//! Two binaries share this crate:
//!
//! * `compactor` -- the global, always-on, multi-tenant sync + compaction
//!   service.
//! * `queryserver` -- the per-tenant query surface, in four run modes.
//!
//! They share `core`, and `core::layout` in particular: the on-disk layout is
//! the only coupling between them, and it is defined once rather than
//! reimplemented on each side.
//!
//! ## Relationship to the other implementations in this repo
//!
//! `compactor/` (C++) and `compactor_rust/` are monoliths: one process both
//! compacts and serves. This crate is the split from `compactorV2/SPEC.md`.
//! Neither of those is modified or replaced by this crate -- the version
//! directory layout is compatible, so a directory tree produced by
//! `compactor_rust --strategy v3.2` can be served by this query server, which
//! is how the two are compared.

pub mod core {
    pub mod config;
    pub mod iceberg_client;
    pub mod layout;
    pub mod memory;
    pub mod partition;
    pub mod query_engine;
    pub mod state;
    pub mod util;
}

pub mod compactor {
    pub mod api;
    pub mod registry;
    pub mod tenant;
}

pub mod queryserver {
    pub mod api;
    pub mod exec;
    pub mod flight;
    pub mod modes;
}
