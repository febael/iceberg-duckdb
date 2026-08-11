#pragma once

#include <string>
#include <vector>
#include <optional>

namespace compactor {

struct IcebergConfig {
    std::string catalog_uri;
    std::string warehouse;
    std::string catalog_name;
    std::string namespace_name;
    std::vector<std::string> tables;
    std::string credentials;  // user:password
    
    // S3/MinIO
    std::string s3_endpoint;
    std::string s3_region;
    std::string s3_access_key;
    std::string s3_secret_key;
};

struct CompactionConfig {
    int poll_interval_secs = 30;
    int minor_compaction_interval_secs = 300;
    int major_compaction_interval_secs = 3600;
    double delete_threshold_ratio = 0.15;
    int download_concurrency = 8;
};

struct QueryConfig {
    int max_concurrent_queries = 16;
    int query_timeout_secs = 300;
    std::string memory_limit = "4GB";
};

struct ServerConfig {
    int http_port = 8080;
    int flight_port = 8815;
    int ndjson_batch_size = 100;      // rows per chunk for NDJSON streaming
    int arrow_batch_size = 1024;       // rows per batch for Arrow streaming
};

struct AppConfig {
    std::string app_key;
    std::string storage_path;
    IcebergConfig iceberg;
    CompactionConfig compaction;
    QueryConfig query;
    ServerConfig server;
    
    static AppConfig load(const std::string& config_path, const std::string& app_key);
};

} // namespace compactor
