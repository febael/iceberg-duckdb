//! Arrow Flight server: exposes `DoGet`/`GetFlightInfo` so clients can
//! pull query results as native Arrow record batches over gRPC instead of
//! NDJSON. Replaces `flight_server.hpp/cpp`.
//!
//! The Flight ticket is just the raw SQL string (UTF-8 bytes), matching
//! the C++ implementation's convention.

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, Ticket,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::sync::Arc;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use crate::query_engine::QueryEngine;
use crate::util::log;

pub struct FlightServerImpl {
    engine: Arc<QueryEngine>,
}

impl FlightServerImpl {
    pub fn new(engine: Arc<QueryEngine>) -> Self {
        Self { engine }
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
        Err(Status::unimplemented("handshake not supported"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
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
        let sql = String::from_utf8(descriptor.cmd.to_vec())
            .map_err(|e| Status::invalid_argument(format!("bad SQL bytes: {e}")))?;

        let batches = self
            .engine
            .execute_arrow(&sql)
            .map_err(|e| Status::internal(e.to_string()))?;

        let schema = batches
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));

        let write_opts = arrow::ipc::writer::IpcWriteOptions::default();
        let ipc_schema = SchemaAsIpc::new(&schema, &write_opts);
        let flight_data: arrow_flight::FlightData = ipc_schema.into();

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo {
            schema: flight_data.data_header,
            flight_descriptor: Some(descriptor.clone()),
            endpoint: vec![arrow_flight::FlightEndpoint {
                ticket: Some(Ticket {
                    ticket: descriptor.cmd.clone(),
                }),
                location: vec![],
                expiration_time: None,
                app_metadata: Default::default(),
            }],
            total_records,
            total_bytes: -1,
            ordered: false,
            app_metadata: Default::default(),
        };

        Ok(Response::new(info))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<arrow_flight::SchemaResult>, Status> {
        let descriptor = request.into_inner();
        let sql = String::from_utf8(descriptor.cmd.to_vec())
            .map_err(|e| Status::invalid_argument(format!("bad SQL bytes: {e}")))?;

        let batches = self
            .engine
            .execute_arrow(&sql)
            .map_err(|e| Status::internal(e.to_string()))?;
        let schema = batches
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));

        let write_opts = arrow::ipc::writer::IpcWriteOptions::default();
        let ipc_schema = SchemaAsIpc::new(&schema, &write_opts);
        let flight_data: arrow_flight::FlightData = ipc_schema.into();

        Ok(Response::new(arrow_flight::SchemaResult {
            schema: flight_data.data_header,
        }))
    }

    async fn do_get(&self, request: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        let sql = String::from_utf8(ticket.ticket.to_vec())
            .map_err(|e| Status::invalid_argument(format!("bad SQL bytes: {e}")))?;

        log(&format!("[FLIGHT] do_get: {sql}"));

        let batches = self
            .engine
            .execute_arrow(&sql)
            .map_err(|e| Status::internal(e.to_string()))?;

        let schema = batches
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));

        let batch_stream = futures::stream::iter(batches.into_iter().map(Ok));
        let flight_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(Status::from);

        Ok(Response::new(flight_stream.boxed()))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put not supported"))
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

pub async fn serve(engine: Arc<QueryEngine>, addr: std::net::SocketAddr) -> anyhow::Result<()> {
    let service = FlightServerImpl::new(engine);
    log(&format!("[FLIGHT] Listening on {addr}"));
    Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve(addr)
        .await?;
    Ok(())
}
