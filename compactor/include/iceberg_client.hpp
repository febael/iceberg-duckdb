#pragma once

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <nlohmann/json.hpp>
#include "config.hpp"

namespace compactor {

struct TableState {
    std::string table_name;
    int64_t snapshot_id;
    std::string table_uuid;
    std::vector<std::string> data_files;
    std::vector<std::string> delete_files;
};

// Delete file info for Iceberg commit
struct DeleteFileInfo {
    std::string file_path;
    std::string content;  // "POSITION_DELETES" or "EQUALITY_DELETES"
    int64_t record_count;
    int64_t file_size_bytes;
    int spec_id = 0;
};

// Simple HTTP client for Polaris REST API
class IcebergClient {
public:
    explicit IcebergClient(const IcebergConfig& config);
    ~IcebergClient();
    
    // Get OAuth2 token
    std::string get_token();
    
    // Ensure we have a valid (non-expired) token, refresh if needed
    void ensure_valid_token();
    
    // Load table metadata
    nlohmann::json load_table(const std::string& namespace_name, const std::string& table_name);
    
    // List tables in namespace
    std::vector<std::string> list_tables(const std::string& namespace_name);
    
    // Get current snapshot for table
    TableState get_table_state(const std::string& namespace_name, const std::string& table_name);
    
    // Download file from S3
    bool download_file(const std::string& s3_path, const std::string& local_path);
    
    // Commit table changes (rewrite delete files)
    // Returns true on success, false on failure (conflict, etc.)
    bool commit_rewrite_delete_files(
        const std::string& namespace_name,
        const std::string& table_name,
        const std::vector<DeleteFileInfo>& added_files,
        const std::vector<std::string>& removed_file_paths
    );
    
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace compactor
