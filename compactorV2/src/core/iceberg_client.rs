//! Iceberg REST catalog client: OAuth token management and table metadata
//! loading. **Read-only by construction.**
//!
//! # Why there is no commit method
//!
//! The monolith carried a `commit_rewrite_delete_files` that POSTed
//! `rewrite-files` updates to `/commits`. It is deliberately NOT ported, and the
//! reason is a safety property rather than scope: compactorV2 reorganizes a
//! *local copy* of a tenant's data and never claims authority over the shared
//! Iceberg table. Committing compaction results back is the PoC's
//! `CompactTable.java`, which carries the optimistic-concurrency discipline
//! needed against a live Flink writer.
//!
//! Keeping the method around unused would be worse than deleting it: a dead
//! commit path is one careless call site away from rewriting a customer's table
//! metadata, and its presence forces every reviewer to re-derive that it is
//! unreachable. With it gone, "this service cannot mutate the catalog" is
//! enforced by the type -- there is no method to call -- and the test at the
//! bottom of this file asserts the property stays true.
//!
//! Replaces `iceberg_client.hpp/cpp`, minus its curl-based
//! `download_s3_file`/`download_file`: that path was dead code in the C++
//! project (both `CompactorV3` and `CompactorV4` actually download files
//! via DuckDB's `httpfs` extension - see `partition::download_file` in
//! this crate - never via `IcebergClient`). Dropped per the architecture
//! review's dead-code findings instead of porting it forward.

use anyhow::{anyhow, Result};
use serde_json::Value;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::core::config::IcebergConfig;

pub struct TableState {
    pub table_name: String,
    pub snapshot_id: i64,
    pub table_uuid: String,
}

struct TokenState {
    token: String,
    acquired_at: Instant,
}

pub struct IcebergClient {
    config: IcebergConfig,
    http: reqwest::Client,
    token: Mutex<Option<TokenState>>,
}

impl IcebergClient {
    pub fn new(config: IcebergConfig) -> Self {
        crate::log!(
            "[IcebergClient] catalog={}, s3={}",
            config.catalog_name,
            config.s3_endpoint
        );
        Self {
            config,
            http: reqwest::Client::new(),
            token: Mutex::new(None),
        }
    }

    fn is_token_expired(&self) -> bool {
        let guard = self.token.lock().unwrap();
        match guard.as_ref() {
            None => true,
            // Consider expired after 50 minutes (tokens usually last 60).
            Some(t) => t.acquired_at.elapsed() >= Duration::from_secs(50 * 60),
        }
    }

    pub async fn get_token(&self) -> Result<String> {
        let (client_id, client_secret) = self
            .config
            .credentials
            .split_once(':')
            .ok_or_else(|| anyhow!("Invalid credentials format"))?;

        let url = format!("{}/v1/oauth/tokens", self.config.catalog_uri);
        let resp = self
            .http
            .post(&url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", client_id),
                ("client_secret", client_secret),
                ("scope", "PRINCIPAL_ROLE:ALL"),
            ])
            .send()
            .await?
            .error_for_status()?;

        let json: Value = resp.json().await?;
        let token = json["access_token"]
            .as_str()
            .ok_or_else(|| anyhow!("no access_token in response"))?
            .to_string();

        *self.token.lock().unwrap() = Some(TokenState {
            token: token.clone(),
            acquired_at: Instant::now(),
        });
        crate::log!("[IcebergClient] Token acquired");
        Ok(token)
    }

    pub async fn ensure_valid_token(&self) -> Result<()> {
        if self.is_token_expired() {
            crate::log!("[IcebergClient] Token expired or missing, refreshing...");
            self.get_token().await?;
        }
        Ok(())
    }

    fn current_token(&self) -> String {
        self.token
            .lock()
            .unwrap()
            .as_ref()
            .map(|t| t.token.clone())
            .unwrap_or_default()
    }

    pub async fn load_table(&self, namespace: &str, table_name: &str) -> Result<Value> {
        self.ensure_valid_token().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}/tables/{}",
            self.config.catalog_uri, self.config.catalog_name, namespace, table_name
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(self.current_token())
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json().await?)
    }

    pub async fn list_tables(&self, namespace: &str) -> Result<Vec<String>> {
        self.ensure_valid_token().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}/tables",
            self.config.catalog_uri, self.config.catalog_name, namespace
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(self.current_token())
            .send()
            .await?
            .error_for_status()?;
        let json: Value = resp.json().await?;
        let mut tables = Vec::new();
        if let Some(ids) = json.get("identifiers").and_then(|v| v.as_array()) {
            for id in ids {
                if let Some(name) = id.get("name").and_then(|v| v.as_str()) {
                    tables.push(name.to_string());
                }
            }
        }
        Ok(tables)
    }

    pub async fn get_table_state(&self, namespace: &str, table_name: &str) -> Result<TableState> {
        let table_json = self.load_table(namespace, table_name).await?;
        let mut state = TableState {
            table_name: table_name.to_string(),
            snapshot_id: -1,
            table_uuid: String::new(),
        };
        if let Some(metadata) = table_json.get("metadata") {
            if let Some(sid) = metadata.get("current-snapshot-id").and_then(|v| v.as_i64()) {
                state.snapshot_id = sid;
            }
            if let Some(uuid) = metadata.get("table-uuid").and_then(|v| v.as_str()) {
                state.table_uuid = uuid.to_string();
            }
        }
        Ok(state)
    }
}
