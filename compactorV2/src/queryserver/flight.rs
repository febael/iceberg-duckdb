//! Arrow Flight (gRPC) server for the query server.
//!
//! SPEC §2 step 4 lists the query server's job as "Listen for queries (HTTP +
//! Flight)", so this is a required interface, not an optional extra. It also
//! keeps the existing Python tooling working: `compactor/repl.py --flight` and
//! `compactor/benchmark.py` both speak Flight, and `benchmark.py`'s whole
//! purpose is comparing NDJSON against Flight for the *same* query, which needs
//! both transports on one server.
//!
//! ## Ticket convention
//!
//! The ticket is the raw SQL string as UTF-8 bytes, matching the C++ monolith
//! and `compactor_rust`. That is why `benchmark.py` can skip `GetFlightInfo`
//! and call `do_get` directly with the SQL, which it does deliberately to
//! measure time-to-first-batch without a round trip in front of it.
//!
//! ## Why this streams rather than collecting
//!
//! `do_get` pushes batches into the response stream as DuckDB produces them,
//! through a bounded channel, for the same reason the NDJSON path does: holding
//! the whole result set would add a second copy of it to the memory peak this
//! server exists to measure, and would let a slow client turn a big query into
//! unbounded memory. Flight's own encoder handles the schema/dictionary
//! framing.
//!
//! ## Relationship to the HTTP surface
//!
//! Both go through `exec::run_arrow`-style profiling, so a query's memory
//! profile is comparable across transports, and both share the same
//! `QueryGate`, so the concurrency limit is per *server*, not per protocol.
//! Without that sharing, a client could double the intended concurrency just by
//! using both ports.

use std::sync::atomic::Ordering;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, Ticket,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use crate::core::memory::{query_metrics_line, MemorySampler};
use crate::core::util::log;
use crate::queryserver::api::SharedState;
use crate::queryserver::exec::SAMPLE_INTERVAL;

pub struct FlightServerImpl {
    state: SharedState,
}

impl FlightServerImpl {
    pub fn new(state: SharedState) -> Self {
        Self { state }
    }

    fn sql_from_ticket(ticket: &[u8]) -> Result<String, Status> {
        String::from_utf8(ticket.to_vec())
            .map_err(|e| Status::invalid_argument(format!("ticket is not valid UTF-8 SQL: {e}")))
    }
}

type TonicStream<T> = BoxStream<'static, Result<T, Status>>;

#[tonic::async_trait]
impl FlightService for FlightServerImpl {
    type HandshakeStream = TonicStream<HandshakeResponse>;
    type ListFlightsStream = TonicStream<FlightInfo>;
    type DoGetStream = TonicStream<FlightData>;
    type DoPutStream = TonicStream<PutResult>;
    type DoActionStream = TonicStream<arrow_flight::Result>;
    type ListActionsStream = TonicStream<ActionType>;
    type DoExchangeStream = TonicStream<FlightData>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        // No auth on this surface (see the README's known gaps); a handshake
        // that pretended to authenticate would be worse than none.
        Err(Status::unimplemented("handshake not supported"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        // There is no catalog of pre-defined flights here: a "flight" is
        // whatever SQL the client sends, so an empty list is the honest answer.
        Ok(Response::new(futures::stream::empty().boxed()))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not supported"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let descriptor = request.into_inner();
        let sql = Self::sql_from_ticket(&descriptor.cmd)?;
        let state = self.state.clone();
        state.touch();

        // The schema is obtained with a LIMIT 0 wrapper rather than by running
        // the query and reading the first batch. Running it would mean paying
        // for the full query twice for any client that calls GetFlightInfo and
        // then DoGet -- which is the normal Flight sequence, and which the C++
        // monolith did do (its get_flight_info executed the whole query and
        // threw the rows away).
        let probe = format!("SELECT * FROM ({sql}) AS __schema_probe LIMIT 0");
        let surface = state.surface_snapshot();
        let schema = tokio::task::spawn_blocking(move || {
            surface
                .engine
                .stream_arrow(&probe, |_| Ok(()))
                .map(|stats| stats.schema)
        })
        .await
        .map_err(|e| Status::internal(format!("schema probe task failed: {e}")))?
        .map_err(|e| Status::internal(format!("schema probe failed: {e}")))?
        .ok_or_else(|| Status::internal("query produced no schema"))?;

        // `try_with_schema`, not `SchemaAsIpc -> data_header`. FlightInfo.schema
        // must hold the bare schema *flatbuffer*, whereas `FlightData`'s
        // `data_header` is a full IPC message with its own encapsulation prefix.
        // Putting the latter in the former is accepted silently by the Rust
        // side and then fails on the client with "Invalid flatbuffers message"
        // -- which is exactly what the C++ monolith and `compactor_rust` both
        // do, and is why `benchmark.py` skips `GetFlightInfo` entirely.
        // Confirmed against pyarrow: this constructor round-trips, that one
        // does not.
        let endpoint = arrow_flight::FlightEndpoint::new().with_ticket(Ticket {
            ticket: descriptor.cmd.clone(),
        });
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("encoding schema failed: {e}")))?
            .with_endpoint(endpoint)
            .with_descriptor(descriptor)
            // -1 rather than a guess: the row count is unknown without running
            // the query, and Flight defines -1 as "unknown". Reporting 0 would
            // make a client believe the result is empty.
            .with_total_records(-1)
            .with_total_bytes(-1)
            .with_ordered(false);

        Ok(Response::new(info))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<arrow_flight::SchemaResult>, Status> {
        // Reuses get_flight_info's schema probe, and therefore its correct
        // flatbuffer encoding: `SchemaResult.schema` has the same
        // bare-flatbuffer requirement as `FlightInfo.schema`.
        let info = self.get_flight_info(Request::new(request.into_inner())).await?;
        Ok(Response::new(arrow_flight::SchemaResult {
            schema: info.into_inner().schema,
        }))
    }

    async fn do_get(&self, request: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        let sql = Self::sql_from_ticket(&ticket.ticket)?;
        let state = self.state.clone();
        state.touch();

        // Same gate as HTTP, so the limit is per server rather than per
        // protocol. RESOURCE_EXHAUSTED is gRPC's 429.
        let permit = state.gate.try_enter().ok_or_else(|| {
            state.rejected.fetch_add(1, Ordering::Relaxed);
            Status::resource_exhausted(format!(
                "query concurrency limit reached (limit={}); this server is per-tenant by \
                 design, so run more servers rather than raising it",
                state.gate.limit()
            ))
        })?;

        state.queries.fetch_add(1, Ordering::Relaxed);
        log(&format!("[FLIGHT] do_get: {sql}"));

        let surface = state.surface_snapshot();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<arrow::record_batch::RecordBatch, Status>>(4);

        // A dedicated OS thread, not spawn_blocking: this holds the DuckDB
        // connection for the whole scan and uses blocking_send for
        // backpressure, neither of which belongs on a runtime worker.
        std::thread::spawn(move || {
            let _permit = permit;
            let engine = surface.engine.clone();
            let sampler =
                MemorySampler::start_with_probe(SAMPLE_INTERVAL, Some(engine.memory_probe()));
            let started = std::time::Instant::now();
            let mut rows = 0usize;

            let result = engine.stream_arrow(&sql, |batch| {
                rows += batch.num_rows();
                tx.blocking_send(Ok(batch)).map_err(|_| {
                    // Client hung up: abort the scan instead of finishing it
                    // into a dropped channel.
                    anyhow::anyhow!("client disconnected")
                })
            });

            let duration_ms = started.elapsed().as_millis();
            let profile = sampler.finish(None);
            state
                .peak_spike
                .fetch_max(profile.rss_spike().unwrap_or(0), Ordering::Relaxed);

            let status = if result.is_ok() { "ok" } else { "error" };
            log(&query_metrics_line(
                &surface.client,
                // Distinguished from the HTTP path in the metrics so a
                // transport comparison can be made from the log alone, which is
                // exactly what benchmark.py measures.
                &format!("{}+flight", surface.mode.as_str()),
                rows,
                duration_ms,
                surface.report.duration_ms,
                &profile,
                engine.memory_limit(),
                status,
            ));

            if let Err(e) = result {
                state.errors.fetch_add(1, Ordering::Relaxed);
                let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
            }
            state.touch();
        });

        let batch_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        let flight_stream = FlightDataEncoderBuilder::new()
            .build(batch_stream.map_err(|s| {
                // The encoder wants a FlightError; the gRPC message is preserved
                // so the client still sees the real cause rather than a generic
                // stream failure.
                arrow_flight::error::FlightError::ExternalError(Box::new(std::io::Error::other(
                    s.message().to_string(),
                )))
            }))
            .map_err(Status::from);

        Ok(Response::new(flight_stream.boxed()))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        // Read-only by design: writes belong to the compactor.
        Err(Status::unimplemented(
            "do_put not supported: the query server is read-only, writes go through the compactor",
        ))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action not supported"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Ok(Response::new(futures::stream::empty().boxed()))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not supported"))
    }
}

/// Serve Flight until `shutdown` fires, so it stops with the rest of the
/// process on an idle timeout or `POST /shutdown` rather than keeping a
/// scaled-to-zero pod alive.
pub async fn serve(
    state: SharedState,
    addr: std::net::SocketAddr,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    log(&format!("[FLIGHT] listening on {addr}"));
    Server::builder()
        .add_service(FlightServiceServer::new(FlightServerImpl::new(state)))
        .serve_with_shutdown(addr, async move {
            while shutdown.changed().await.is_ok() {
                if *shutdown.borrow() {
                    return;
                }
            }
        })
        .await?;
    Ok(())
}
