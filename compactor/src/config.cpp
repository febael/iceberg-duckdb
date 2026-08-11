#include "config.hpp"
#include <fstream>
#include <nlohmann/json.hpp>
#include <stdexcept>

namespace compactor {

AppConfig AppConfig::load(const std::string& config_path, const std::string& app_key) {
    AppConfig config;
    config.app_key = app_key;
    config.storage_path = "./data/" + app_key;
    
    std::ifstream file(config_path);
    if (!file.is_open()) {
        throw std::runtime_error("Cannot open config file: " + config_path);
    }
    
    nlohmann::json j;
    file >> j;
    
    // Iceberg config
    if (j.contains("iceberg")) {
        auto& ic = j["iceberg"];
        config.iceberg.catalog_uri = ic.value("catalog_uri", "http://localhost:8181/api/catalog");
        config.iceberg.warehouse = ic.value("warehouse", "poc_catalog");
        config.iceberg.catalog_name = ic.value("catalog_name", "poc_catalog");
        config.iceberg.namespace_name = ic.value("namespace", "default");
        config.iceberg.credentials = ic.value("credentials", "root:changeme");
        
        if (ic.contains("tables") && ic["tables"].is_array()) {
            for (const auto& t : ic["tables"]) {
                config.iceberg.tables.push_back(t.get<std::string>());
            }
        }
        
        config.iceberg.s3_endpoint = ic.value("s3_endpoint", "http://localhost:9000");
        config.iceberg.s3_region = ic.value("s3_region", "us-east-1");
        config.iceberg.s3_access_key = ic.value("s3_access_key", "minioadmin");
        config.iceberg.s3_secret_key = ic.value("s3_secret_key", "minioadmin");
    }
    
    // Compaction config
    if (j.contains("compaction")) {
        auto& cc = j["compaction"];
        config.compaction.poll_interval_secs = cc.value("poll_interval_secs", 30);
        config.compaction.minor_compaction_interval_secs = cc.value("minor_compaction_interval_secs", 300);
        config.compaction.major_compaction_interval_secs = cc.value("major_compaction_interval_secs", 3600);
        config.compaction.delete_threshold_ratio = cc.value("delete_threshold_ratio", 0.15);
        config.compaction.download_concurrency = cc.value("download_concurrency", 8);
    }
    
    // Query config
    if (j.contains("query")) {
        auto& qc = j["query"];
        config.query.max_concurrent_queries = qc.value("max_concurrent_queries", 16);
        config.query.query_timeout_secs = qc.value("query_timeout_secs", 300);
        config.query.memory_limit = qc.value("memory_limit", "4GB");
    }
    
    // Server config
    if (j.contains("server")) {
        auto& sc = j["server"];
        config.server.http_port = sc.value("http_port", 8080);
        config.server.flight_port = sc.value("flight_port", 8815);
        config.server.ndjson_batch_size = sc.value("ndjson_batch_size", 100);
        config.server.arrow_batch_size = sc.value("arrow_batch_size", 1024);
    }
    
    return config;
}

} // namespace compactor
