#pragma once

#include <string>
#include <vector>
#include <memory>
#include <functional>
#include <unordered_map>
#include <mutex>
#include <nlohmann/json.hpp>
#include "duckdb.hpp"

namespace compactor {

enum class StreamWarning {
    OrderByRequiresMaterialization,
    AggregationRequiresMaterialization,
    JoinMayRequireMaterialization,
    DistinctRequiresMaterialization,
    OffsetRequiresMaterialization,
    WindowFunctionRequiresMaterialization
};

struct StreamabilityAnalysis {
    std::string sql;
    bool is_streamable;
    std::vector<StreamWarning> warnings;
};

struct QueryResult {
    std::vector<std::string> column_names;
    std::vector<std::vector<nlohmann::json>> rows;
    std::vector<StreamWarning> warnings;
    bool is_streamable;
};

struct S3Config {
    std::string endpoint;
    std::string access_key;
    std::string secret_key;
    std::string region = "us-east-1";
};

// Output format for queries
enum class OutputFormat {
    NDJSON,     // Newline-delimited JSON (default, human readable)
    Arrow,      // Apache Arrow IPC stream (efficient, binary)
    ArrowFile   // Apache Arrow IPC file format
};

// EXPLAIN cache with disk persistence
class ExplainCache {
public:
    explicit ExplainCache(const std::string& cache_path = "");
    ~ExplainCache();
    
    // Get cached analysis, returns nullopt if not cached
    std::optional<StreamabilityAnalysis> get(const std::string& sql);
    
    // Store analysis in cache
    void put(const std::string& sql, const StreamabilityAnalysis& analysis);
    
    // Save cache to disk
    void save();
    
    // Cache stats
    size_t size() const;
    size_t hits() const { return hits_; }
    size_t misses() const { return misses_; }
    
private:
    std::string cache_path_;
    std::unordered_map<std::string, StreamabilityAnalysis> cache_;
    mutable std::mutex mutex_;
    size_t hits_ = 0;
    size_t misses_ = 0;
    bool dirty_ = false;
    
    void load();
    std::string hash_sql(const std::string& sql);
};

// Streaming cursor for lazy row fetching
class QueryCursor {
public:
    QueryCursor(std::unique_ptr<duckdb::QueryResult> result,
                std::vector<std::string> columns,
                StreamabilityAnalysis analysis);
    ~QueryCursor();
    
    // Get column names
    const std::vector<std::string>& column_names() const { return column_names_; }
    
    // Get streamability info
    bool is_streamable() const { return analysis_.is_streamable; }
    const std::vector<StreamWarning>& warnings() const { return analysis_.warnings; }
    
    // Fetch next row as JSON, returns false when done
    bool next(std::vector<nlohmann::json>& row);
    
    // Fetch next chunk as Arrow IPC buffer
    // Returns empty vector when done
    std::vector<uint8_t> next_arrow_chunk();
    
    // Get Arrow schema as IPC message
    std::vector<uint8_t> arrow_schema();
    
    // Check if cursor has error
    bool has_error() const { return has_error_; }
    const std::string& error() const { return error_msg_; }
    
    // Access underlying result for Arrow conversion
    duckdb::QueryResult* raw_result() { return result_.get(); }
    
private:
    std::unique_ptr<duckdb::QueryResult> result_;
    std::vector<std::string> column_names_;
    StreamabilityAnalysis analysis_;
    
    // Current chunk state
    std::unique_ptr<duckdb::DataChunk> current_chunk_;
    size_t chunk_row_ = 0;
    bool exhausted_ = false;
    bool has_error_ = false;
    std::string error_msg_;
    bool sent_schema_ = false;
    
    bool fetch_next_chunk();
    nlohmann::json value_to_json(duckdb::Vector& vec, size_t row);
};

class QueryEngine {
public:
    explicit QueryEngine(const std::string& memory_limit = "4GB",
                         const std::string& cache_path = "");
    ~QueryEngine();
    
    // Configure S3/MinIO access
    void configure_s3(const S3Config& config);
    
    // Analyze if query can be streamed (uses EXPLAIN with caching)
    StreamabilityAnalysis analyze_streamability(const std::string& sql);
    
    // Execute query and return results (collects all)
    QueryResult execute(const std::string& sql);
    
    // Execute query and return streaming cursor (lazy fetching)
    std::unique_ptr<QueryCursor> execute_streaming(const std::string& sql);
    
    // Execute and return Arrow IPC stream (full result)
    std::vector<uint8_t> execute_arrow(const std::string& sql);
    
    // Register parquet file(s) as view
    void register_parquet(const std::string& view_name, const std::string& path);
    void register_parquet_files(const std::string& view_name, const std::vector<std::string>& paths);
    
    // Execute DDL/DML
    void execute_statement(const std::string& sql);
    
    // Cache stats
    const ExplainCache& cache() const { return cache_; }
    
    // Access connection (for Flight server)
    duckdb::Connection* conn() { return conn_.get(); }
    
private:
    std::unique_ptr<duckdb::DuckDB> db_;
    std::unique_ptr<duckdb::Connection> conn_;
    ExplainCache cache_;
    
    // Parse EXPLAIN output for blocking operators
    StreamabilityAnalysis analyze_with_explain(const std::string& sql);
};

std::string warning_to_string(StreamWarning w);
nlohmann::json warnings_to_json(const std::vector<StreamWarning>& warnings);

} // namespace compactor
