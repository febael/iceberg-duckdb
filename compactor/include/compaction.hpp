#pragma once

#include <memory>
#include <thread>
#include <atomic>
#include <vector>
#include <string>
#include "config.hpp"
#include "query_engine.hpp"
#include "iceberg_client.hpp"
#include "storage.hpp"

namespace compactor {

// Result of a compaction operation that needs to be committed to Iceberg
struct CompactionResult {
    std::string table_name;
    std::string merged_file_path;           // Local path to merged file
    std::vector<std::string> source_files;  // Original files that were merged
    std::vector<std::string> archived_files; // Files moved to archive
    int64_t rows_before;
    int64_t rows_after;
    bool success;
};

class CompactionRunner {
public:
    CompactionRunner(
        const AppConfig& config,
        QueryEngine& engine,
        IcebergClient& iceberg,
        LocalStorage& storage
    );
    ~CompactionRunner();
    
    void start();
    void stop();
    
private:
    void poll_loop();
    void run_minor_compaction();
    void run_major_compaction_if_needed();
    void convert_equality_to_positional(const std::string& delete_file);
    
    // Iceberg commit operations
    bool upload_to_iceberg(const std::string& table, const std::string& local_file, std::string& s3_path);
    bool commit_compaction_to_iceberg(const CompactionResult& result);
    void cleanup_archived_files(const std::string& table);
    
    const AppConfig& config_;
    QueryEngine& engine_;
    IcebergClient& iceberg_;
    LocalStorage& storage_;
    
    std::atomic<bool> running_{false};
    std::thread poll_thread_;
    std::thread minor_thread_;
    std::thread major_thread_;
    
    // Pending compactions waiting for Iceberg commit
    std::vector<CompactionResult> pending_commits_;
};

} // namespace compactor
