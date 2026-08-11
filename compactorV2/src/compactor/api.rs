//! Admin/control API for the compactor service (SPEC §1).
//!
//! ```text
//! GET  /health
//! GET  /clients                 list all tenants + status
//! POST /clients/{client}        register a tenant (body: optional QoS)
//! GET  /status/{client}
//! GET  /qos/{client}
//! PUT  /qos/{client}            replace a tenant's QoS
//! POST /sync/{client}           trigger a SYNC now
//! POST /compact/{client}        trigger MAJOR now (?phase=minor for MINOR)
//! ```
//!
//! There is deliberately no reload-notify endpoint here. SPEC §3 lists an
//! optional "compactor signals the query server to reload views" trigger, but
//! that arrow points the other way (compactor -> query server) and the
//! compactor has no business tracking which ephemeral query servers exist.
//! The query server owns that decision instead, via its own `POST /reload`
//! and its staleness check -- see `queryserver::api`.
//!
//! Triggers are **synchronous by default**: the request returns the phase's
//! own report. That's a deliberate choice for an operator API -- the whole
//! reason to hit `POST /compact` by hand is to find out what it did, and a
//! `202 Accepted` would force a second call to `GET /status` and a guess about
//! whether the numbers there are from this run. `?wait=false` is available for
//! the scripted case.

use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;

use crate::core::config::TenantQos;
use crate::core::util::log;

use super::registry::Registry;

#[derive(Clone)]
pub struct AdminState {
    pub registry: Arc<Registry>,
}

pub fn router(state: AdminState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/clients", get(list_clients))
        .route("/clients/:client", post(register_client))
        .route("/status/:client", get(status))
        .route("/qos/:client", get(get_qos).put(put_qos))
        .route("/sync/:client", post(sync))
        .route("/compact/:client", post(compact))
        .with_state(state)
}

async fn health(State(state): State<AdminState>) -> Json<serde_json::Value> {
    let tenants = state.registry.list().await;
    Json(json!({
        "status": "ok",
        "service": "compactor",
        "tenants": tenants.len(),
        "data_root": state.registry.service().data_root,
    }))
}

async fn list_clients(State(state): State<AdminState>) -> Json<serde_json::Value> {
    let tenants = state.registry.list().await;
    Json(json!({ "clients": tenants }))
}

#[derive(Deserialize)]
struct RegisterBody {
    #[serde(default)]
    qos: Option<TenantQos>,
}

async fn register_client(
    State(state): State<AdminState>,
    Path(client): Path<String>,
    body: Option<Json<RegisterBody>>,
) -> Response {
    let qos = body.and_then(|Json(b)| b.qos);
    match state.registry.register(&client, qos).await {
        Ok(()) => {
            log(&format!("[ADMIN] registered {client}"));
            match state.registry.get(&client).await {
                Some(w) => Json(json!({ "registered": client, "status": w.status() })).into_response(),
                None => Json(json!({ "registered": client })).into_response(),
            }
        }
        Err(e) => error(StatusCode::BAD_REQUEST, &e.to_string()),
    }
}

async fn status(State(state): State<AdminState>, Path(client): Path<String>) -> Response {
    match state.registry.get_or_discover(&client).await {
        Some(w) => Json(json!(w.status())).into_response(),
        None => not_found(&client),
    }
}

async fn get_qos(State(state): State<AdminState>, Path(client): Path<String>) -> Response {
    match state.registry.get_or_discover(&client).await {
        Some(w) => Json(json!(w.qos())).into_response(),
        None => not_found(&client),
    }
}

async fn put_qos(
    State(state): State<AdminState>,
    Path(client): Path<String>,
    Json(mut qos): Json<TenantQos>,
) -> Response {
    let Some(worker) = state.registry.get_or_discover(&client).await else {
        return not_found(&client);
    };
    // The path is authoritative over the body: a mismatch here would write a
    // QoS file whose `client` field names a different tenant, which then
    // reads back as that tenant's config after a restart.
    qos.client = client.clone();
    match worker.set_qos(qos) {
        Ok(()) => Json(json!({ "updated": client, "qos": worker.qos() })).into_response(),
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

#[derive(Deserialize)]
struct TriggerParams {
    /// `false` returns immediately and runs the phase in the background.
    #[serde(default = "default_wait")]
    wait: bool,
    /// For `/compact`: `major` (default) or `minor`.
    #[serde(default)]
    phase: Option<String>,
}

fn default_wait() -> bool {
    true
}

async fn sync(
    State(state): State<AdminState>,
    Path(client): Path<String>,
    Query(params): Query<TriggerParams>,
) -> Response {
    let Some(worker) = state.registry.get_or_discover(&client).await else {
        return not_found(&client);
    };
    if !params.wait {
        tokio::spawn(async move {
            let _ = worker.run_sync().await;
        });
        return Json(json!({ "started": "sync", "client": client })).into_response();
    }
    match worker.run_sync().await {
        Ok(report) => Json(json!({ "client": client, "sync": report })).into_response(),
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

async fn compact(
    State(state): State<AdminState>,
    Path(client): Path<String>,
    Query(params): Query<TriggerParams>,
) -> Response {
    let Some(worker) = state.registry.get_or_discover(&client).await else {
        return not_found(&client);
    };
    let minor = matches!(params.phase.as_deref(), Some("minor"));

    if !params.wait {
        tokio::spawn(async move {
            let _ = if minor {
                worker.run_minor().await
            } else {
                worker.run_major().await
            };
        });
        let phase = if minor { "minor" } else { "major" };
        return Json(json!({ "started": phase, "client": client })).into_response();
    }

    let result = if minor {
        worker.run_minor().await
    } else {
        worker.run_major().await
    };
    match result {
        Ok(report) => {
            let phase = if minor { "minor" } else { "major" };
            Json(json!({ "client": client, "phase": phase, "report": report })).into_response()
        }
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn not_found(client: &str) -> Response {
    error(
        StatusCode::NOT_FOUND,
        &format!(
            "unknown client {client:?} - register it with POST /clients/{client}, \
             or create <data_root>/{client}/ and wait for the next rescan"
        ),
    )
}

fn error(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}
