#include "query_engine.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/arrow/result_arrow_wrapper.hpp"
#include <algorithm>
#include <cctype>
#include <sstream>
#include <iostream>
#include <fstream>
#include <functional>
#include <optional>

#ifdef HAVE_ARROW
#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <arrow/c/bridge.h>
#endif

namespace compactor {

std::string warning_to_string(StreamWarning w) {
    switch (w) {
        case StreamWarning::OrderByRequiresMaterialization:
            return "OrderByRequiresMaterialization";
        case StreamWarning::AggregationRequiresMaterialization:
            return "AggregationRequiresMaterialization";
        case StreamWarning::JoinMayRequireMaterialization:
            return "JoinMayRequireMaterialization";
        case StreamWarning::DistinctRequiresMaterialization:
            return "DistinctRequiresMaterialization";
        case StreamWarning::OffsetRequiresMaterialization:
            return "OffsetRequiresMaterialization";
        case StreamWarning::WindowFunctionRequiresMaterialization:
            return "WindowFunctionRequiresMaterialization";
        default:
            return "Unknown";
    }
}

nlohmann::json warnings_to_json(const std::vector<StreamWarning>& warnings) {
    nlohmann::json arr = nlohmann::json::array();
    for (auto w : warnings) {
        arr.push_back(warning_to_string(w));
    }
    return arr;
}

// ========== ExplainCache implementation ==========

ExplainCache::ExplainCache(const std::string& cache_path) 
    : cache_path_(cache_path) {
    if (!cache_path_.empty()) {
        load();
    }
}

ExplainCache::~ExplainCache() {
    if (!cache_path_.empty() && dirty_) {
        save();
    }
}

std::string ExplainCache::hash_sql(const std::string& sql) {
    // Simple hash for cache key - normalize whitespace first
    std::string normalized;
    bool in_space = false;
    for (char c : sql) {
        if (std::isspace(c)) {
            if (!in_space) {
                normalized += ' ';
                in_space = true;
            }
        } else {
            normalized += std::toupper(c);
            in_space = false;
        }
    }
    
    // Use std::hash
    std::hash<std::string> hasher;
    return std::to_string(hasher(normalized));
}

std::optional<StreamabilityAnalysis> ExplainCache::get(const std::string& sql) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::string key = hash_sql(sql);
    auto it = cache_.find(key);
    if (it != cache_.end()) {
        hits_++;
        return it->second;
    }
    misses_++;
    return std::nullopt;
}

void ExplainCache::put(const std::string& sql, const StreamabilityAnalysis& analysis) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::string key = hash_sql(sql);
    cache_[key] = analysis;
    dirty_ = true;
}

void ExplainCache::save() {
    if (cache_path_.empty()) return;
    
    std::lock_guard<std::mutex> lock(mutex_);
    
    try {
        nlohmann::json j;
        j["version"] = 1;
        j["entries"] = nlohmann::json::array();
        
        for (const auto& [key, analysis] : cache_) {
            nlohmann::json entry;
            entry["key"] = key;
            entry["sql"] = analysis.sql;
            entry["is_streamable"] = analysis.is_streamable;
            entry["warnings"] = nlohmann::json::array();
            for (auto w : analysis.warnings) {
                entry["warnings"].push_back(static_cast<int>(w));
            }
            j["entries"].push_back(entry);
        }
        
        std::ofstream f(cache_path_);
        f << j.dump(2);
        dirty_ = false;
        std::cout << "Saved EXPLAIN cache: " << cache_.size() << " entries" << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Failed to save EXPLAIN cache: " << e.what() << std::endl;
    }
}

void ExplainCache::load() {
    if (cache_path_.empty()) return;
    
    try {
        std::ifstream f(cache_path_);
        if (!f.good()) return;
        
        nlohmann::json j;
        f >> j;
        
        if (j.value("version", 0) != 1) {
            std::cerr << "EXPLAIN cache version mismatch, ignoring" << std::endl;
            return;
        }
        
        for (const auto& entry : j["entries"]) {
            StreamabilityAnalysis analysis;
            analysis.sql = entry["sql"];
            analysis.is_streamable = entry["is_streamable"];
            for (int w : entry["warnings"]) {
                analysis.warnings.push_back(static_cast<StreamWarning>(w));
            }
            cache_[entry["key"]] = analysis;
        }
        
        std::cout << "Loaded EXPLAIN cache: " << cache_.size() << " entries" << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Failed to load EXPLAIN cache: " << e.what() << std::endl;
    }
}

size_t ExplainCache::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return cache_.size();
}

// ========== QueryCursor implementation ==========

QueryCursor::QueryCursor(std::unique_ptr<duckdb::QueryResult> result,
                         std::vector<std::string> columns,
                         StreamabilityAnalysis analysis)
    : result_(std::move(result))
    , column_names_(std::move(columns))
    , analysis_(std::move(analysis)) {
    
    if (result_->HasError()) {
        has_error_ = true;
        error_msg_ = result_->GetError();
    }
}

QueryCursor::~QueryCursor() = default;

bool QueryCursor::fetch_next_chunk() {
    if (exhausted_ || has_error_) return false;
    
    try {
        current_chunk_ = result_->Fetch();
        if (!current_chunk_ || current_chunk_->size() == 0) {
            exhausted_ = true;
            return false;
        }
        chunk_row_ = 0;
        return true;
    } catch (const std::exception& e) {
        has_error_ = true;
        error_msg_ = e.what();
        return false;
    }
}

nlohmann::json QueryCursor::value_to_json(duckdb::Vector& vec, size_t row) {
    auto val = vec.GetValue(row);
    
    if (val.IsNull()) {
        return nullptr;
    }
    
    switch (vec.GetType().id()) {
        case duckdb::LogicalTypeId::BOOLEAN:
            return val.GetValue<bool>();
        case duckdb::LogicalTypeId::TINYINT:
        case duckdb::LogicalTypeId::SMALLINT:
        case duckdb::LogicalTypeId::INTEGER:
            return val.GetValue<int32_t>();
        case duckdb::LogicalTypeId::BIGINT:
            return val.GetValue<int64_t>();
        case duckdb::LogicalTypeId::FLOAT:
            return val.GetValue<float>();
        case duckdb::LogicalTypeId::DOUBLE:
            return val.GetValue<double>();
        default:
            return val.ToString();
    }
}

bool QueryCursor::next(std::vector<nlohmann::json>& row) {
    if (!current_chunk_ || chunk_row_ >= current_chunk_->size()) {
        if (!fetch_next_chunk()) {
            return false;
        }
    }
    
    row.clear();
    row.reserve(current_chunk_->ColumnCount());
    
    for (size_t col = 0; col < current_chunk_->ColumnCount(); col++) {
        row.push_back(value_to_json(current_chunk_->data[col], chunk_row_));
    }
    
    chunk_row_++;
    return true;
}

std::vector<uint8_t> QueryCursor::arrow_schema() {
    // Arrow schema handled via ResultArrowArrayStreamWrapper
    return {};
}

std::vector<uint8_t> QueryCursor::next_arrow_chunk() {
    // Arrow chunks handled via execute_arrow
    return {};
}

// ========== QueryEngine implementation ==========

QueryEngine::QueryEngine(const std::string& memory_limit, const std::string& cache_path)
    : cache_(cache_path) {
    duckdb::DBConfig config;
    db_ = std::make_unique<duckdb::DuckDB>(nullptr, &config);
    conn_ = std::make_unique<duckdb::Connection>(*db_);
    
    conn_->Query("SET enable_progress_bar = false");
    conn_->Query("SET threads = 4");
    conn_->Query("SET memory_limit = '" + memory_limit + "'");
    conn_->Query("SET temp_directory = './tmp'");  // Spill to disk when OOM
    conn_->Query("SET preserve_insertion_order = false");  // Allow streaming optimizations
    
    // Install and load required extensions
    conn_->Query("INSTALL httpfs");
    conn_->Query("LOAD httpfs");
    conn_->Query("INSTALL json");
    conn_->Query("LOAD json");
    
    // Avro extension for reading Iceberg manifest files
    auto avro_result = conn_->Query("INSTALL avro");
    if (avro_result->HasError()) {
        std::cerr << "Warning: Could not install avro extension: " << avro_result->GetError() << std::endl;
    } else {
        conn_->Query("LOAD avro");
        std::cout << "Avro extension loaded" << std::endl;
    }
}

QueryEngine::~QueryEngine() {
    // Cache saves automatically in destructor
}

void QueryEngine::configure_s3(const S3Config& config) {
    std::string endpoint = config.endpoint;
    if (endpoint.find("http://") == 0) {
        endpoint = endpoint.substr(7);
    } else if (endpoint.find("https://") == 0) {
        endpoint = endpoint.substr(8);
    }
    
    conn_->Query("SET s3_endpoint = '" + endpoint + "'");
    conn_->Query("SET s3_access_key_id = '" + config.access_key + "'");
    conn_->Query("SET s3_secret_access_key = '" + config.secret_key + "'");
    conn_->Query("SET s3_region = '" + config.region + "'");
    conn_->Query("SET s3_use_ssl = false");
    conn_->Query("SET s3_url_style = 'path'");
    
    std::cout << "S3 configured: endpoint=" << endpoint << std::endl;
}

static std::string to_upper(const std::string& s) {
    std::string result = s;
    std::transform(result.begin(), result.end(), result.begin(), ::toupper);
    return result;
}

StreamabilityAnalysis QueryEngine::analyze_with_explain(const std::string& sql) {
    // Check cache first
    auto cached = cache_.get(sql);
    if (cached) {
        return *cached;
    }
    
    StreamabilityAnalysis result;
    result.sql = sql;
    result.is_streamable = true;
    
    try {
        auto explain_result = conn_->Query("EXPLAIN " + sql);
        if (explain_result->HasError()) {
            // Fall back to simple text analysis
            std::string upper_sql = to_upper(sql);
            if (upper_sql.find("ORDER BY") != std::string::npos) {
                result.warnings.push_back(StreamWarning::OrderByRequiresMaterialization);
                result.is_streamable = false;
            }
            cache_.put(sql, result);
            return result;
        }
        
        std::string plan;
        while (auto chunk = explain_result->Fetch()) {
            if (chunk->size() > 0) {
                plan += chunk->data[1].GetValue(0).ToString();
            }
        }
        
        std::string upper_plan = to_upper(plan);
        
        // ORDER_BY is always blocking
        if (upper_plan.find("ORDER_BY") != std::string::npos) {
            result.warnings.push_back(StreamWarning::OrderByRequiresMaterialization);
            result.is_streamable = false;
        }
        
        // HASH_GROUP_BY requires full materialization
        if (upper_plan.find("HASH_GROUP_BY") != std::string::npos ||
            upper_plan.find("PERFECT_HASH_GROUP_BY") != std::string::npos) {
            result.warnings.push_back(StreamWarning::AggregationRequiresMaterialization);
            result.is_streamable = false;
        }
        
        // HASH_JOIN - warn only, still streamable after hash table build
        if (upper_plan.find("HASH_JOIN") != std::string::npos) {
            result.warnings.push_back(StreamWarning::JoinMayRequireMaterialization);
            // Still streamable
        }
        
        // DISTINCT
        if (upper_plan.find("DISTINCT") != std::string::npos) {
            result.warnings.push_back(StreamWarning::DistinctRequiresMaterialization);
            result.is_streamable = false;
        }
        
        // WINDOW functions
        if (upper_plan.find("WINDOW") != std::string::npos) {
            result.warnings.push_back(StreamWarning::WindowFunctionRequiresMaterialization);
            result.is_streamable = false;
        }
        
    } catch (const std::exception& e) {
        // Fallback
        std::string upper_sql = to_upper(sql);
        if (upper_sql.find("ORDER BY") != std::string::npos) {
            result.warnings.push_back(StreamWarning::OrderByRequiresMaterialization);
            result.is_streamable = false;
        }
        if (upper_sql.find("GROUP BY") != std::string::npos) {
            result.warnings.push_back(StreamWarning::AggregationRequiresMaterialization);
            result.is_streamable = false;
        }
    }
    
    // Cache the result
    cache_.put(sql, result);
    
    return result;
}

StreamabilityAnalysis QueryEngine::analyze_streamability(const std::string& sql) {
    return analyze_with_explain(sql);
}

std::unique_ptr<QueryCursor> QueryEngine::execute_streaming(const std::string& sql) {
    auto analysis = analyze_streamability(sql);
    
    auto query_result = conn_->Query(sql);
    
    std::vector<std::string> columns;
    for (size_t i = 0; i < query_result->ColumnCount(); i++) {
        columns.push_back(query_result->ColumnName(i));
    }
    
    return std::make_unique<QueryCursor>(
        std::move(query_result),
        std::move(columns),
        std::move(analysis)
    );
}

std::vector<uint8_t> QueryEngine::execute_arrow(const std::string& sql) {
    auto result = conn_->Query(sql);
    
    if (result->HasError()) {
        throw std::runtime_error(result->GetError());
    }
    
    // Use DuckDB's Arrow stream wrapper
    auto wrapper = std::make_unique<duckdb::ResultArrowArrayStreamWrapper>(
        std::move(result), 
        1024  // batch size
    );
    
#ifdef HAVE_ARROW
    // Full Arrow IPC implementation
    std::vector<uint8_t> buffer;
    
    // Get schema via C bridge
    ArrowSchema c_schema;
    int rc = wrapper->stream.get_schema(&wrapper->stream, &c_schema);
    if (rc != 0) {
        throw std::runtime_error("Failed to get Arrow schema");
    }
    
    // Import C schema to Arrow C++
    auto schema_result = arrow::ImportSchema(&c_schema);
    if (!schema_result.ok()) {
        throw std::runtime_error("Failed to import Arrow schema: " + schema_result.status().ToString());
    }
    auto schema = schema_result.ValueUnsafe();
    
    // Create output buffer
    auto sink = arrow::io::BufferOutputStream::Create().ValueUnsafe();
    auto writer = arrow::ipc::MakeStreamWriter(sink, schema).ValueUnsafe();
    
    // Write record batches
    while (true) {
        ArrowArray c_array;
        rc = wrapper->stream.get_next(&wrapper->stream, &c_array);
        if (rc != 0) break;
        if (c_array.release == nullptr) break;
        
        // Import C array to Arrow C++
        auto batch_result = arrow::ImportRecordBatch(&c_array, schema);
        if (!batch_result.ok()) {
            if (c_array.release) c_array.release(&c_array);
            continue;
        }
        auto batch = batch_result.ValueUnsafe();
        
        // Write batch to IPC stream
        auto status = writer->WriteRecordBatch(*batch);
        if (!status.ok()) {
            throw std::runtime_error("Failed to write record batch: " + status.ToString());
        }
    }
    
    // Close writer
    auto close_status = writer->Close();
    if (!close_status.ok()) {
        throw std::runtime_error("Failed to close Arrow writer: " + close_status.ToString());
    }
    
    // Get buffer
    auto finish_result = sink->Finish();
    if (!finish_result.ok()) {
        throw std::runtime_error("Failed to finish Arrow buffer: " + finish_result.status().ToString());
    }
    auto arrow_buffer = finish_result.ValueUnsafe();
    
    // Copy to vector
    buffer.assign(arrow_buffer->data(), arrow_buffer->data() + arrow_buffer->size());
    return buffer;
    
#else
    // Fallback: JSON metadata only (no real IPC)
    std::vector<uint8_t> buffer;
    
    ArrowSchema schema;
    int rc = wrapper->stream.get_schema(&wrapper->stream, &schema);
    if (rc != 0) {
        throw std::runtime_error("Failed to get Arrow schema");
    }
    
    nlohmann::json meta;
    meta["format"] = "arrow-metadata-only";
    meta["note"] = "Compile with Arrow C++ library for full IPC support";
    meta["n_fields"] = schema.n_children;
    meta["columns"] = nlohmann::json::array();
    
    for (int64_t i = 0; i < schema.n_children; i++) {
        meta["columns"].push_back({
            {"name", schema.children[i]->name},
            {"format", schema.children[i]->format}
        });
    }
    
    // Count rows
    size_t total_rows = 0;
    while (true) {
        ArrowArray array;
        rc = wrapper->stream.get_next(&wrapper->stream, &array);
        if (rc != 0) break;
        if (array.release == nullptr) break;
        total_rows += array.length;
        if (array.release) array.release(&array);
    }
    meta["total_rows"] = total_rows;
    
    std::string meta_str = meta.dump();
    uint32_t meta_size = meta_str.size();
    
    buffer.insert(buffer.end(), reinterpret_cast<uint8_t*>(&meta_size), 
                  reinterpret_cast<uint8_t*>(&meta_size) + 4);
    buffer.insert(buffer.end(), meta_str.begin(), meta_str.end());
    
    if (schema.release) schema.release(&schema);
    
    return buffer;
#endif
}

QueryResult QueryEngine::execute(const std::string& sql) {
    auto cursor = execute_streaming(sql);
    
    QueryResult result;
    result.column_names = cursor->column_names();
    result.warnings = cursor->warnings();
    result.is_streamable = cursor->is_streamable();
    
    if (cursor->has_error()) {
        throw std::runtime_error(cursor->error());
    }
    
    std::vector<nlohmann::json> row;
    while (cursor->next(row)) {
        result.rows.push_back(row);
    }
    
    if (cursor->has_error()) {
        throw std::runtime_error(cursor->error());
    }
    
    return result;
}

void QueryEngine::register_parquet(const std::string& view_name, const std::string& path) {
    std::string sql = "CREATE OR REPLACE VIEW " + view_name + 
                      " AS SELECT * FROM read_parquet('" + path + "')";
    execute_statement(sql);
}

void QueryEngine::register_parquet_files(const std::string& view_name, 
                                          const std::vector<std::string>& paths) {
    if (paths.empty()) return;
    
    std::ostringstream ss;
    ss << "CREATE OR REPLACE VIEW " << view_name << " AS SELECT * FROM read_parquet([";
    for (size_t i = 0; i < paths.size(); i++) {
        if (i > 0) ss << ", ";
        ss << "'" << paths[i] << "'";
    }
    ss << "])";
    execute_statement(ss.str());
}

void QueryEngine::execute_statement(const std::string& sql) {
    auto result = conn_->Query(sql);
    if (result->HasError()) {
        throw std::runtime_error(result->GetError());
    }
}

} // namespace compactor
