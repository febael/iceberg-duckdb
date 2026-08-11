//! Multi-tenant registry and the scheduling loop.
//!
//! SPEC §1 asks for one always-on service managing all clients. The two
//! things that makes non-trivial are discovery (clients appear without a
//! restart) and fairness (100s of tenants, one machine).
//!
//! ## Discovery
//!
//! A tenant exists if `<data_root>/<client>/` exists. That's it. Registering
//! via the API creates the directory and a default QoS file; dropping a
//! directory in by hand works identically, because the registry rescans on an
//! interval. There is no separate tenant database to get out of sync with the
//! filesystem, which matters because the filesystem is already the contract
//! with the query server.
//!
//! ## Fairness
//!
//! One pass of the scheduler collects every tenant with work due, sorts by
//! (priority, staleness), and runs at most `tenant_concurrency` of them. The
//! sort key is deliberately two-part: priority alone would let a `high`
//! tenant with nothing to do keep a `low` tenant that has been waiting an
//! hour from ever running, and staleness alone would ignore the QoS field
//! that customers are paying for.
//!
//! Work is picked in the order SYNC -> MINOR -> MAJOR for a given tenant, and
//! only one phase runs per visit. That keeps a tenant with a huge MAJOR
//! pending from blocking its own (cheap, latency-critical) SYNC for the whole
//! rewrite, and it means a slow tenant yields the concurrency slot between
//! phases instead of holding it for the union of all three.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{RwLock, Semaphore};

use crate::core::config::{ServiceConfig, TenantQos};
use crate::core::iceberg_client::IcebergClient;
use crate::core::layout::TenantLayout;
use crate::core::query_engine::QueryEngine;
use crate::core::util::log;

use super::tenant::{TenantStatus, TenantWorker};

pub struct Registry {
    service: ServiceConfig,
    engine: Arc<QueryEngine>,
    iceberg: Arc<IcebergClient>,
    tenants: RwLock<HashMap<String, Arc<TenantWorker>>>,
    /// Caps how many tenants compact at once. A semaphore rather than a
    /// worker pool because the unit of work is a whole phase and phases vary
    /// by orders of magnitude in duration; a fixed pool would leave slots
    /// idle behind one long MAJOR.
    slots: Arc<Semaphore>,
}

impl Registry {
    pub fn new(
        service: ServiceConfig,
        engine: Arc<QueryEngine>,
        iceberg: Arc<IcebergClient>,
    ) -> Arc<Self> {
        let slots = Arc::new(Semaphore::new(service.compaction.tenant_concurrency.max(1)));
        Arc::new(Self {
            service,
            engine,
            iceberg,
            tenants: RwLock::new(HashMap::new()),
            slots,
        })
    }

    pub fn service(&self) -> &ServiceConfig {
        &self.service
    }

    /// Scan `data_root` and add any tenant directory not already known.
    /// Never removes: a directory that vanished mid-run is far more likely a
    /// transient mount problem than an intentional deregistration, and
    /// silently dropping a paying tenant's compaction is the worse error.
    pub async fn discover(&self) -> Vec<String> {
        let mut added = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.service.data_root) else {
            return added;
        };
        for entry in entries.flatten() {
            if !entry.path().is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            if self.tenants.read().await.contains_key(&name) {
                continue;
            }
            match self.load_tenant(&name).await {
                Ok(()) => added.push(name),
                Err(e) => log(&format!("[REGISTRY] {name}: could not register: {e}")),
            }
        }
        added
    }

    async fn load_tenant(&self, client: &str) -> Result<()> {
        let layout = TenantLayout::new(&self.service.data_root, client);
        // A malformed QoS file is fatal for that tenant only: better to
        // refuse it loudly than to compact it under defaults the customer
        // didn't ask for. Other tenants are unaffected.
        let qos = TenantQos::load(&layout.qos_file(), client)?;
        let worker = Arc::new(TenantWorker::new(
            client,
            self.service.clone(),
            qos,
            self.engine.clone(),
            self.iceberg.clone(),
        ));
        self.tenants
            .write()
            .await
            .insert(client.to_string(), worker);
        log(&format!("[REGISTRY] registered tenant {client}"));
        Ok(())
    }

    /// Create a tenant's directory and default QoS file, then register it.
    pub async fn register(&self, client: &str, qos: Option<TenantQos>) -> Result<()> {
        validate_client_name(client)?;
        let layout = TenantLayout::new(&self.service.data_root, client);
        std::fs::create_dir_all(&layout.root)?;
        let qos_path = layout.qos_file();
        if let Some(q) = qos {
            q.save(&qos_path)?;
        } else if !qos_path.exists() {
            TenantQos::new(client).save(&qos_path)?;
        }
        self.load_tenant(client).await
    }

    pub async fn get(&self, client: &str) -> Option<Arc<TenantWorker>> {
        self.tenants.read().await.get(client).cloned()
    }

    /// Get, registering on the fly if the directory exists but hasn't been
    /// picked up by a rescan yet. Avoids a confusing 404 in the window
    /// between `mkdir` and the next scan.
    pub async fn get_or_discover(&self, client: &str) -> Option<Arc<TenantWorker>> {
        if let Some(w) = self.get(client).await {
            return Some(w);
        }
        let layout = TenantLayout::new(&self.service.data_root, client);
        if layout.root.is_dir() && self.load_tenant(client).await.is_ok() {
            return self.get(client).await;
        }
        None
    }

    pub async fn list(&self) -> Vec<TenantStatus> {
        let tenants: Vec<Arc<TenantWorker>> =
            self.tenants.read().await.values().cloned().collect();
        let mut out: Vec<TenantStatus> = tenants.iter().map(|t| t.status()).collect();
        out.sort_by(|a, b| a.client.cmp(&b.client));
        out
    }

    /// One scheduling pass. Returns how many phases were started.
    async fn schedule_pass(&self) -> usize {
        let tenants: Vec<Arc<TenantWorker>> =
            self.tenants.read().await.values().cloned().collect();

        // (worker, phase) for everything with work due.
        let mut due: Vec<(Arc<TenantWorker>, Phase)> = Vec::new();
        for t in tenants {
            if t.status().busy {
                continue;
            }
            let phase = if t.sync_due() {
                Phase::Sync
            } else if t.major_due() {
                // MAJOR before MINOR when both are due: MINOR would only add
                // another delta that the MAJOR is about to fold in anyway.
                Phase::Major
            } else if t.minor_due() {
                Phase::Minor
            } else {
                continue;
            };
            due.push((t, phase));
        }

        if due.is_empty() {
            return 0;
        }

        // Priority first (high -> low), then staleness (oldest first).
        due.sort_by(|a, b| {
            let qa = a.0.qos();
            let qb = b.0.qos();
            qb.qos
                .priority
                .cmp(&qa.qos.priority)
                .then_with(|| a.0.status().last_sync_unix.cmp(&b.0.status().last_sync_unix))
        });

        let mut started = 0;
        for (worker, phase) in due {
            // try_acquire, not acquire: a full pass should not block waiting
            // for a slot, it should come back next tick with a re-sorted list.
            // Blocking here would freeze the priority ordering at the moment
            // the queue happened to be full.
            let Ok(permit) = self.slots.clone().try_acquire_owned() else {
                break;
            };
            started += 1;
            tokio::spawn(async move {
                let _permit = permit;
                let client = worker.client.clone();
                let result = match phase {
                    Phase::Sync => worker.run_sync().await.map(|_| ()),
                    Phase::Minor => worker.run_minor().await.map(|_| ()),
                    Phase::Major => worker.run_major().await.map(|_| ()),
                };
                if let Err(e) = result {
                    log(&format!("[SCHED] {client} {phase:?} failed: {e}"));
                }
            });
        }
        started
    }

    /// The always-on loop: rescan for new tenants, then schedule work.
    pub async fn run_forever(self: Arc<Self>) {
        let tick = Duration::from_secs(
            self.service
                .compaction
                .poll_interval_secs
                .min(self.service.compaction.registry_rescan_secs)
                .max(1),
        );
        let rescan_every = Duration::from_secs(self.service.compaction.registry_rescan_secs.max(1));
        let mut last_rescan = std::time::Instant::now();

        let added = self.discover().await;
        log(&format!(
            "[REGISTRY] initial scan of {}: {} tenants",
            self.service.data_root.display(),
            added.len()
        ));

        loop {
            if last_rescan.elapsed() >= rescan_every {
                let added = self.discover().await;
                if !added.is_empty() {
                    log(&format!("[REGISTRY] discovered: {}", added.join(", ")));
                }
                last_rescan = std::time::Instant::now();
            }
            self.schedule_pass().await;
            tokio::time::sleep(tick).await;
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    Sync,
    Minor,
    Major,
}

/// Client names become directory names and are interpolated into paths, so
/// they must not be able to escape `data_root` or collide with the service's
/// own dot-files. This is the only untrusted string in the admin API.
pub fn validate_client_name(client: &str) -> Result<()> {
    if client.is_empty() {
        anyhow::bail!("client name must not be empty");
    }
    if client.len() > 128 {
        anyhow::bail!("client name too long");
    }
    if client.starts_with('.') {
        anyhow::bail!("client name must not start with '.' (reserved for service files)");
    }
    if !client
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        anyhow::bail!(
            "client name must be ASCII alphanumeric, '-' or '_' (got {client:?}) - \
             it is used directly as a directory name"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_names_cannot_escape_the_data_root() {
        assert!(validate_client_name("hesabimstb").is_ok());
        assert!(validate_client_name("tenant-01_x").is_ok());
        assert!(validate_client_name("../etc").is_err());
        assert!(validate_client_name("a/b").is_err());
        assert!(validate_client_name(".qos_config").is_err());
        assert!(validate_client_name("").is_err());
        assert!(validate_client_name("a b").is_err());
    }
}
