#include "api_server.hpp"
#include <httplib.h>
#include <nlohmann/json.hpp>
#include <iostream>
#include <fstream>
#include <sstream>
#include <mutex>
#include <regex>
#include <iomanip>
#include <chrono>

#ifdef HAVE_ARROW
#include <arrow/api.h>
#include <arrow/ipc/api.h>
#include <arrow/io/api.h>
#include <arrow/c/bridge.h>
#include "duckdb/common/arrow/result_arrow_wrapper.hpp"
#endif

namespace compactor {

// Simple logger that writes to both stdout and file
class Logger {
public:
    static Logger& instance() {
        static Logger logger;
        return logger;
    }
    
    void log(const std::string& msg) {
        std::lock_guard<std::mutex> lock(mutex_);
        std::cout << msg << std::endl;
        if (file_.is_open()) {
            file_ << now_str() << " " << msg << std::endl;
            file_.flush();
        }
    }
    
private:
    Logger() {
        file_.open("compactor.log", std::ios::app);
    }
    
    std::string now_str() {
        auto now = std::chrono::system_clock::now();
        auto time = std::chrono::system_clock::to_time_t(now);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()) % 1000;
        std::ostringstream ss;
        ss << std::put_time(std::localtime(&time), "%Y-%m-%d %H:%M:%S")
           << '.' << std::setfill('0') << std::setw(3) << ms.count();
        return ss.str();
    }
    
    std::ofstream file_;
    std::mutex mutex_;
};

#define LOG(msg) Logger::instance().log(msg)

// Table configurations for delete application
// Maps table name -> {primary_key_columns, partition_columns}
struct TableDeleteConfig {
    std::vector<std::string> primary_keys;
    std::vector<std::string> partition_keys;
};

// Known table configurations (should be loaded from config in production)
static std::map<std::string, TableDeleteConfig> table_configs = {
    {"users", {{"user_id", "slot_bucket"}, {}}},
    {"installations", {{"iid", "plt"}, {}}},
    {"events", {{"event_id"}, {}}}
};

// Rewrite query based on freshness level:
// - low: read only data files (fastest, may include deleted rows)
// - normal: apply positional deletes (balanced)
// - high: apply both positional and equality deletes (freshest, slowest)
std::string rewrite_query_for_freshness(const std::string& sql, const std::string& freshness) {
    // "low" freshness = no delete application, fastest
    if (freshness == "low") {
        return sql;
    }
    
    // For now, default to "low" behavior since applying deletes via _raw view is too slow
    // The _raw view does row_number() over all files which is O(all data)
    // TODO: Implement efficient delete application using materialized+bloom filter approach
    return sql;
}

// Rewrite query to use iceberg_scan for direct S3 access
// Replaces table names with iceberg_scan() calls
std::string rewrite_query_for_iceberg_source(const std::string& sql, 
                                              const std::string& s3_endpoint,
                                              const std::string& warehouse,
                                              const std::string& namespace_name) {
    std::string result = sql;
    
    // List of known tables (should come from config)
    std::vector<std::string> tables = {"users", "installations", "events"};
    
    for (const auto& table : tables) {
        // Match table name as standalone word (not part of another identifier)
        // Pattern: word boundary + table name + word boundary
        // Match patterns like "FROM users", "JOIN users", "users u", etc.
        std::regex table_regex(
            "(FROM|JOIN)\\s+" + table + "(\\s|$|,)",
            std::regex::icase);
        
        // Build iceberg_scan call
        std::string path = s3_endpoint;
        if (!warehouse.empty()) path += "/" + warehouse;
        if (!namespace_name.empty()) path += "/" + namespace_name;
        path += "/" + table;
        std::string iceberg_call = "iceberg_scan('" + path + "', allow_moved_paths=true)";
        
        // Replace with iceberg_scan maintaining the keyword
        std::string replacement = "$1 " + iceberg_call + "$2";
        result = std::regex_replace(result, table_regex, replacement);
    }
    
    return result;
}


struct ApiServer::Impl {
    httplib::Server server;
    QueryEngine& engine;
    ServerConfig config;
    
    Impl(QueryEngine& e, const ServerConfig& c) : engine(e), config(c) {}
};

ApiServer::ApiServer(QueryEngine& engine, const ServerConfig& config) 
    : impl_(std::make_unique<Impl>(engine, config)) {
    
    // Health check
    impl_->server.Get("/health", [](const httplib::Request&, httplib::Response& res) {
        res.set_content("ok", "text/plain");
    });
    
    // Cache stats
    impl_->server.Get("/cache/stats", [this](const httplib::Request&, httplib::Response& res) {
        nlohmann::json stats;
        stats["size"] = impl_->engine.cache().size();
        stats["hits"] = impl_->engine.cache().hits();
        stats["misses"] = impl_->engine.cache().misses();
        double hit_rate = 0;
        if (impl_->engine.cache().hits() + impl_->engine.cache().misses() > 0) {
            hit_rate = 100.0 * impl_->engine.cache().hits() / 
                       (impl_->engine.cache().hits() + impl_->engine.cache().misses());
        }
        stats["hit_rate_percent"] = hit_rate;
        res.set_content(stats.dump(), "application/json");
    });
    
    // Query analysis
    impl_->server.Post("/query/analyze", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            auto body = nlohmann::json::parse(req.body);
            std::string sql = body.value("sql", "");
            
            auto analysis = impl_->engine.analyze_streamability(sql);
            
            nlohmann::json response;
            response["sql"] = analysis.sql;
            response["is_streamable"] = analysis.is_streamable;
            response["warnings"] = warnings_to_json(analysis.warnings);
            
            res.set_content(response.dump(), "application/json");
        } catch (const std::exception& e) {
            nlohmann::json error;
            error["error"] = e.what();
            res.status = 400;
            res.set_content(error.dump(), "application/json");
        }
    });
    
    // Execute query - streaming NDJSON or Arrow
    impl_->server.Post("/query", [this](const httplib::Request& req, httplib::Response& res) {
        auto query_start = std::chrono::steady_clock::now();
        std::string sql;
        std::string format = "ndjson";
        std::string freshness = "normal";  // low, normal, high
        std::string source = "local";  // local or iceberg
        
        try {
            auto body = nlohmann::json::parse(req.body);
            sql = body.value("sql", "");
            format = body.value("format", "ndjson");
            freshness = body.value("freshness", "normal");
            source = body.value("source", "local");  // "local" or "iceberg"
        } catch (const std::exception& e) {
            nlohmann::json error;
            error["error"] = std::string("Invalid JSON: ") + e.what();
            res.status = 400;
            res.set_content(error.dump(), "application/json");
            return;
        }
        
        LOG("[QUERY] source=" + source + " " + sql);
        
        // If source=iceberg, rewrite table names to use iceberg_scan
        if (source == "iceberg") {
            // Hardcoded S3 endpoint/warehouse for now - should come from config
            sql = rewrite_query_for_iceberg_source(sql, 
                "s3://iceberg-warehouse",  // actual bucket name
                "hesabimstb",              // namespace is the folder
                "");                       // no extra path needed
            LOG("[QUERY]   Iceberg rewrite: " + sql);
        }
        
        // Rewrite query based on freshness level
        auto rewrite_start = std::chrono::steady_clock::now();
        sql = rewrite_query_for_freshness(sql, freshness);
        auto rewrite_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - rewrite_start).count();
        
        LOG("[QUERY]   Rewrite: " + std::to_string(rewrite_elapsed) + "ms, freshness=" + freshness + ", source=" + source);
        
        // Check Accept header
        if (req.has_header("Accept")) {
            std::string accept = req.get_header_value("Accept");
            if (accept.find("application/vnd.apache.arrow.stream") != std::string::npos ||
                accept.find("application/x-arrow") != std::string::npos) {
                format = "arrow";
            }
        }
        
        // Arrow format - streaming
        if (format == "arrow") {
#ifdef HAVE_ARROW
            try {
                auto result = impl_->engine.conn()->Query(sql);
                if (result->HasError()) {
                    throw std::runtime_error(result->GetError());
                }
                
                auto wrapper = std::make_shared<duckdb::ResultArrowArrayStreamWrapper>(
                    std::move(result), 1024);
                
                // Get schema
                ArrowSchema c_schema;
                int rc = wrapper->stream.get_schema(&wrapper->stream, &c_schema);
                if (rc != 0) {
                    throw std::runtime_error("Failed to get Arrow schema");
                }
                
                auto schema_result = arrow::ImportSchema(&c_schema);
                if (!schema_result.ok()) {
                    throw std::runtime_error(schema_result.status().ToString());
                }
                auto schema = schema_result.ValueUnsafe();
                
                res.set_header("Content-Type", "application/vnd.apache.arrow.stream");
                
                // Stream Arrow IPC using chunked transfer
                res.set_chunked_content_provider(
                    "application/vnd.apache.arrow.stream",
                    [wrapper, schema](size_t offset, httplib::DataSink& sink) {
                        // Create buffer for this batch
                        auto buffer_stream = arrow::io::BufferOutputStream::Create().ValueUnsafe();
                        auto writer = arrow::ipc::MakeStreamWriter(buffer_stream, schema).ValueUnsafe();
                        
                        // Fetch one batch
                        ArrowArray c_array;
                        int rc = wrapper->stream.get_next(&wrapper->stream, &c_array);
                        
                        if (rc != 0 || c_array.release == nullptr) {
                            // End of stream - write EOS marker
                            writer->Close().ok();
                            auto buf = buffer_stream->Finish().ValueUnsafe();
                            sink.write(reinterpret_cast<const char*>(buf->data()), buf->size());
                            sink.done();
                            return false;
                        }
                        
                        // Convert and write batch
                        auto batch_result = arrow::ImportRecordBatch(&c_array, schema);
                        if (batch_result.ok()) {
                            writer->WriteRecordBatch(*batch_result.ValueUnsafe()).ok();
                        }
                        
                        writer->Close().ok();
                        auto buf = buffer_stream->Finish().ValueUnsafe();
                        sink.write(reinterpret_cast<const char*>(buf->data()), buf->size());
                        return true;  // More batches to come
                    }
                );
            } catch (const std::exception& e) {
                nlohmann::json error;
                error["error"] = e.what();
                res.status = 500;
                res.set_content(error.dump(), "application/json");
            }
#else
            nlohmann::json error;
            error["error"] = "Arrow format requires Arrow C++ library";
            res.status = 501;
            res.set_content(error.dump(), "application/json");
#endif
            return;
        }
        
        // NDJSON streaming
        
        // Debug: show table row counts for users/installations
        if (sql.find("users") != std::string::npos || sql.find("installations") != std::string::npos) {
            try {
                auto u_count = impl_->engine.conn()->Query("SELECT COUNT(*) FROM users");
                auto i_count = impl_->engine.conn()->Query("SELECT COUNT(*) FROM installations");
                int64_t users_rows = (u_count && !u_count->HasError() && u_count->RowCount() > 0) ? 
                    u_count->GetValue(0, 0).GetValue<int64_t>() : -1;
                int64_t inst_rows = (i_count && !i_count->HasError() && i_count->RowCount() > 0) ? 
                    i_count->GetValue(0, 0).GetValue<int64_t>() : -1;
                LOG("[QUERY] Table counts: users=" + std::to_string(users_rows) + ", installations=" + std::to_string(inst_rows));
            } catch (...) {}
        }
        
        auto exec_start = std::chrono::steady_clock::now();
        auto cursor = impl_->engine.execute_streaming(sql);
        auto exec_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - exec_start).count();
        
        LOG("[QUERY]   Execute: " + std::to_string(exec_elapsed) + "ms");
        
        if (cursor->has_error()) {
            nlohmann::json error;
            error["error"] = cursor->error();
            res.status = 500;
            res.set_content(error.dump(), "application/json");
            return;
        }
        
        res.set_header("X-Streamable", cursor->is_streamable() ? "true" : "false");
        
        nlohmann::json meta;
        meta["_meta"]["streamable"] = cursor->is_streamable();
        meta["_meta"]["warnings"] = warnings_to_json(cursor->warnings());
        meta["_meta"]["columns"] = cursor->column_names();
        std::string meta_line = meta.dump() + "\n";
        
        auto cursor_ptr = std::make_shared<std::unique_ptr<QueryCursor>>(std::move(cursor));
        auto columns = (*cursor_ptr)->column_names();
        int ndjson_batch_size = impl_->config.ndjson_batch_size;
        
        auto total_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - query_start).count();
        LOG("[QUERY]   Streaming response ready: " + std::to_string(total_elapsed) + "ms total");
        
        struct StreamState {
            bool sent_meta = false;
            std::string meta_line;
            int rows_sent = 0;
            std::chrono::steady_clock::time_point stream_start;
        };
        auto state = std::make_shared<StreamState>();
        state->meta_line = std::move(meta_line);
        state->stream_start = std::chrono::steady_clock::now();
        
        res.set_chunked_content_provider(
            "application/x-ndjson",
            [cursor_ptr, columns, state, ndjson_batch_size](size_t offset, httplib::DataSink& sink) {
                if (!state->sent_meta) {
                    sink.write(state->meta_line.c_str(), state->meta_line.size());
                    state->sent_meta = true;
                }
                
                auto& cursor = *cursor_ptr;
                std::vector<nlohmann::json> row;
                
                int batch_count = 0;
                
                while (batch_count < ndjson_batch_size && cursor->next(row)) {
                    nlohmann::json row_obj;
                    for (size_t i = 0; i < row.size() && i < columns.size(); i++) {
                        row_obj[columns[i]] = row[i];
                    }
                    std::string line = row_obj.dump() + "\n";
                    sink.write(line.c_str(), line.size());
                    batch_count++;
                    state->rows_sent++;
                }
                
                if (batch_count == ndjson_batch_size) {
                    return true;
                }
                
                if (cursor->has_error()) {
                    nlohmann::json error;
                    error["_error"] = cursor->error();
                    std::string err_line = error.dump() + "\n";
                    sink.write(err_line.c_str(), err_line.size());
                }
                
                auto stream_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - state->stream_start).count();
                LOG("[QUERY]   Stream complete: " + std::to_string(state->rows_sent) + " rows in " + std::to_string(stream_elapsed) + "ms");
                
                sink.done();
                return false;
            }
        );
    });
}

ApiServer::~ApiServer() {
    stop();
}

void ApiServer::start() {
    LOG("Starting HTTP API server on port " + std::to_string(impl_->config.http_port));
    impl_->server.listen("0.0.0.0", impl_->config.http_port);
}

void ApiServer::stop() {
    impl_->server.stop();
}

} // namespace compactor
