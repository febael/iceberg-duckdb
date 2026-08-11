#include "flight_server.hpp"

#ifdef HAVE_ARROW
#include <arrow/api.h>
#include <arrow/flight/api.h>
#include <arrow/ipc/api.h>
#include <arrow/c/bridge.h>
#include "duckdb/common/arrow/result_arrow_wrapper.hpp"
#include <iostream>
#include <thread>

#define LOG(msg) do { std::cout << msg << std::endl; } while(0)

namespace compactor {

// Flight SQL-like service for DuckDB queries
class DuckDBFlightServer : public arrow::flight::FlightServerBase {
public:
    explicit DuckDBFlightServer(QueryEngine& engine) : engine_(engine) {}
    
    // List available "flights" (tables/queries)
    arrow::Status ListFlights(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::Criteria* criteria,
        std::unique_ptr<arrow::flight::FlightListing>* listings) override {
        
        // For now, return empty listing
        // Could list registered tables here
        std::vector<arrow::flight::FlightInfo> flights;
        *listings = std::make_unique<arrow::flight::SimpleFlightListing>(std::move(flights));
        return arrow::Status::OK();
    }
    
    // Get schema for a query
    arrow::Status GetSchema(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::FlightDescriptor& descriptor,
        std::unique_ptr<arrow::flight::SchemaResult>* schema) override {
        
        if (descriptor.type != arrow::flight::FlightDescriptor::CMD) {
            return arrow::Status::Invalid("Expected CMD descriptor with SQL query");
        }
        
        std::string sql = descriptor.cmd;
        
        try {
            // Execute query to get schema
            auto result = engine_.conn()->Query(sql);
            if (result->HasError()) {
                return arrow::Status::ExecutionError(result->GetError());
            }
            
            // Get Arrow schema via DuckDB wrapper
            auto wrapper = std::make_unique<duckdb::ResultArrowArrayStreamWrapper>(
                std::move(result), 1024);
            
            ArrowSchema c_schema;
            int rc = wrapper->stream.get_schema(&wrapper->stream, &c_schema);
            if (rc != 0) {
                return arrow::Status::ExecutionError("Failed to get schema");
            }
            
            auto schema_result = arrow::ImportSchema(&c_schema);
            if (!schema_result.ok()) {
                return schema_result.status();
            }
            
            // Serialize schema to IPC format
            auto ipc_schema = arrow::ipc::SerializeSchema(*schema_result.ValueUnsafe());
            if (!ipc_schema.ok()) {
                return ipc_schema.status();
            }
            
            *schema = std::make_unique<arrow::flight::SchemaResult>(
                ipc_schema.ValueUnsafe()->ToString());
            return arrow::Status::OK();
            
        } catch (const std::exception& e) {
            return arrow::Status::ExecutionError(e.what());
        }
    }
    
    // Execute query and get FlightInfo (metadata about result)
    arrow::Status GetFlightInfo(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::FlightDescriptor& descriptor,
        std::unique_ptr<arrow::flight::FlightInfo>* info) override {
        
        if (descriptor.type != arrow::flight::FlightDescriptor::CMD) {
            return arrow::Status::Invalid("Expected CMD descriptor with SQL query");
        }
        
        std::string sql = descriptor.cmd;
        
        try {
            auto result = engine_.conn()->Query(sql);
            if (result->HasError()) {
                return arrow::Status::ExecutionError(result->GetError());
            }
            
            auto wrapper = std::make_unique<duckdb::ResultArrowArrayStreamWrapper>(
                std::move(result), 1024);
            
            ArrowSchema c_schema;
            int rc = wrapper->stream.get_schema(&wrapper->stream, &c_schema);
            if (rc != 0) {
                return arrow::Status::ExecutionError("Failed to get schema");
            }
            
            auto schema_result = arrow::ImportSchema(&c_schema);
            if (!schema_result.ok()) {
                return schema_result.status();
            }
            auto schema = schema_result.ValueUnsafe();
            
            // Create ticket containing the SQL
            arrow::flight::Ticket ticket{sql};
            
            // Single endpoint (this server)
            std::vector<arrow::flight::FlightEndpoint> endpoints;
            arrow::flight::FlightEndpoint endpoint;
            endpoint.ticket = ticket;
            endpoints.push_back(endpoint);
            
            ARROW_ASSIGN_OR_RAISE(auto flight_info,
                arrow::flight::FlightInfo::Make(*schema, descriptor, endpoints, -1, -1));
            
            *info = std::make_unique<arrow::flight::FlightInfo>(std::move(flight_info));
            return arrow::Status::OK();
            
        } catch (const std::exception& e) {
            return arrow::Status::ExecutionError(e.what());
        }
    }
    
    // Stream query results
    arrow::Status DoGet(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::Ticket& ticket,
        std::unique_ptr<arrow::flight::FlightDataStream>* stream) override {
        
        std::string sql = ticket.ticket;
        LOG("[FLIGHT] DoGet: " << sql);
        
        // Debug: show table row counts for users/installations
        if (sql.find("users") != std::string::npos || sql.find("installations") != std::string::npos) {
            try {
                auto u_count = engine_.conn()->Query("SELECT COUNT(*) FROM users");
                auto i_count = engine_.conn()->Query("SELECT COUNT(*) FROM installations");
                int64_t users_rows = (u_count && !u_count->HasError() && u_count->RowCount() > 0) ? 
                    u_count->GetValue(0, 0).GetValue<int64_t>() : -1;
                int64_t inst_rows = (i_count && !i_count->HasError() && i_count->RowCount() > 0) ? 
                    i_count->GetValue(0, 0).GetValue<int64_t>() : -1;
                LOG("[FLIGHT] Table counts: users=" << users_rows << ", installations=" << inst_rows);
            } catch (...) {}
        }
        
        try {
            auto result = engine_.conn()->Query(sql);
            if (result->HasError()) {
                return arrow::Status::ExecutionError(result->GetError());
            }
            
            // Create Arrow stream wrapper
            auto wrapper = std::make_shared<duckdb::ResultArrowArrayStreamWrapper>(
                std::move(result), 1024);
            
            // Get schema
            ArrowSchema c_schema;
            int rc = wrapper->stream.get_schema(&wrapper->stream, &c_schema);
            if (rc != 0) {
                return arrow::Status::ExecutionError("Failed to get schema");
            }
            
            auto schema_result = arrow::ImportSchema(&c_schema);
            if (!schema_result.ok()) {
                return schema_result.status();
            }
            auto schema = schema_result.ValueUnsafe();
            
            // Create custom RecordBatchReader that pulls from DuckDB
            auto reader = std::make_shared<DuckDBRecordBatchReader>(wrapper, schema);
            
            *stream = std::make_unique<arrow::flight::RecordBatchStream>(reader);
            return arrow::Status::OK();
            
        } catch (const std::exception& e) {
            return arrow::Status::ExecutionError(e.what());
        }
    }
    
    // Execute action (e.g., run DDL)
    arrow::Status DoAction(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::Action& action,
        std::unique_ptr<arrow::flight::ResultStream>* result) override {
        
        if (action.type == "execute") {
            std::string sql(reinterpret_cast<const char*>(action.body->data()),
                           action.body->size());
            
            try {
                engine_.execute_statement(sql);
                
                std::vector<arrow::flight::Result> results;
                results.push_back(arrow::flight::Result{arrow::Buffer::FromString("OK")});
                *result = std::make_unique<arrow::flight::SimpleResultStream>(
                    std::move(results));
                return arrow::Status::OK();
                
            } catch (const std::exception& e) {
                return arrow::Status::ExecutionError(e.what());
            }
        }
        
        return arrow::Status::NotImplemented("Unknown action: " + action.type);
    }
    
private:
    QueryEngine& engine_;
    
    // RecordBatchReader that streams from DuckDB
    class DuckDBRecordBatchReader : public arrow::RecordBatchReader {
    public:
        DuckDBRecordBatchReader(
            std::shared_ptr<duckdb::ResultArrowArrayStreamWrapper> wrapper,
            std::shared_ptr<arrow::Schema> schema)
            : wrapper_(wrapper), schema_(schema) {}
        
        std::shared_ptr<arrow::Schema> schema() const override {
            return schema_;
        }
        
        arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* batch) override {
            ArrowArray c_array;
            int rc = wrapper_->stream.get_next(&wrapper_->stream, &c_array);
            
            if (rc != 0) {
                *batch = nullptr;
                LOG("[FLIGHT] Stream complete: " << rows_sent_ << " rows");
                return arrow::Status::OK();  // End of stream
            }
            
            if (c_array.release == nullptr) {
                *batch = nullptr;
                LOG("[FLIGHT] Stream complete: " << rows_sent_ << " rows");
                return arrow::Status::OK();  // End of stream
            }
            
            auto batch_result = arrow::ImportRecordBatch(&c_array, schema_);
            if (!batch_result.ok()) {
                if (c_array.release) c_array.release(&c_array);
                return batch_result.status();
            }
            
            *batch = batch_result.ValueUnsafe();
            rows_sent_ += (*batch)->num_rows();
            return arrow::Status::OK();
        }
        
    private:
        std::shared_ptr<duckdb::ResultArrowArrayStreamWrapper> wrapper_;
        std::shared_ptr<arrow::Schema> schema_;
        int64_t rows_sent_ = 0;
    };
};

struct FlightServer::Impl {
    QueryEngine& engine;
    ServerConfig config;
    std::unique_ptr<DuckDBFlightServer> server;
    std::thread server_thread;
    bool running = false;
    
    Impl(QueryEngine& e, const ServerConfig& c) : engine(e), config(c) {}
};

FlightServer::FlightServer(QueryEngine& engine, const ServerConfig& config)
    : impl_(std::make_unique<Impl>(engine, config)) {
    impl_->server = std::make_unique<DuckDBFlightServer>(engine);
}

FlightServer::~FlightServer() {
    stop();
}

void FlightServer::start() {
    auto location_result = arrow::flight::Location::ForGrpcTcp("0.0.0.0", impl_->config.flight_port);
    if (!location_result.ok()) {
        throw std::runtime_error("Failed to create Flight location: " + location_result.status().ToString());
    }
    auto location = location_result.ValueUnsafe();
    
    arrow::flight::FlightServerOptions options(location);
    
    auto status = impl_->server->Init(options);
    if (!status.ok()) {
        throw std::runtime_error("Failed to init Flight server: " + status.ToString());
    }
    
    std::cout << "Flight server listening on grpc://0.0.0.0:" << impl_->config.flight_port << std::endl;
    
    impl_->running = true;
    status = impl_->server->Serve();
    if (!status.ok() && impl_->running) {
        throw std::runtime_error("Flight server error: " + status.ToString());
    }
}

void FlightServer::stop() {
    impl_->running = false;
    if (impl_->server) {
        auto status = impl_->server->Shutdown();
        (void)status;  // Ignore shutdown errors
    }
}

int FlightServer::port() const {
    return impl_->config.flight_port;
}

} // namespace compactor

#else
// No Arrow - stub implementation

namespace compactor {

struct FlightServer::Impl {
    ServerConfig config;
    Impl(QueryEngine&, const ServerConfig& c) : config(c) {}
};

FlightServer::FlightServer(QueryEngine& engine, const ServerConfig& config)
    : impl_(std::make_unique<Impl>(engine, config)) {}

FlightServer::~FlightServer() = default;

void FlightServer::start() {
    throw std::runtime_error("Flight server requires Arrow C++ library. Recompile with HAVE_ARROW=1");
}

void FlightServer::stop() {}

int FlightServer::port() const { return impl_->config.flight_port; }

} // namespace compactor

#endif
