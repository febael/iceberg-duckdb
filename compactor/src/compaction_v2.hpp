#pragma once

#include <string>
#include <vector>
#include <map>
#include <filesystem>
#include <atomic>
#include <thread>
#include <chrono>
#include "config.hpp"
#include "query_engine.hpp"
#include "iceberg_client.hpp"

namespace compactor {

// Partition info for a table
struct LocalPartition {
    std::string partition_key;      // e.g., "slot_bucket"
    std::string partition_value;    // e.g., "0"
    std::filesystem::path local_dir; // e.g., data/users/slot_bucket=0/
    
    int64_t base_rows = 0;
    int64_t delta_rows = 0;
    int64_t delete_rows = 0;
    int64_t query_rows = 0;         // base + delta - deletes
    
    std::chrono::system_clock::time_point last_materialized;
};

// Local table state
struct LocalTableState {
    std::string name;
    std::string partition_key;      // e.g., "slot_bucket" for users
    std::map<std::string, LocalPartition> partitions; // partition_value -> info
    
    int64_t iceberg_snapshot_id = -1;
    std::vector<std::string> pending_s3_files; // Files to download
};

class CompactorV2 {
public:
    CompactorV2(
        const AppConfig& config,
        QueryEngine& engine,
        IcebergClient& iceberg
    );
    ~CompactorV2();
    
    // Start background compaction threads
    void start();
    void stop();
    
    // Manual triggers (for testing)
    void run_sync();              // Download new files from S3
    void run_minor_compaction();  // Materialize .query.parquet
    void run_major_compaction();  // Merge delta into base + commit to Iceberg
    
private:
    // Sync: download new files from Iceberg
    void sync_table(const std::string& table_name);
    void download_partition_files(const std::string& table, const LocalPartition& partition,
                                   const std::vector<std::string>& s3_files);
    
    // Minor compaction: materialize per partition
    void materialize_partition(const std::string& table, LocalPartition& partition);
    
    // Major compaction: merge and commit
    void compact_partition(const std::string& table, LocalPartition& partition);
    void commit_to_iceberg(const std::string& table);
    
    // Helpers
    std::filesystem::path get_table_dir(const std::string& table);
    std::filesystem::path get_partition_dir(const std::string& table, const std::string& partition_value);
    void ensure_partition_dirs(const std::string& table, const std::string& partition_value);
    
    // Register DuckDB views for queries
    void register_query_views();
    
    const AppConfig& config_;
    QueryEngine& engine_;
    IcebergClient& iceberg_;
    
    std::map<std::string, LocalTableState> tables_;
    std::filesystem::path data_dir_;
    
    std::atomic<bool> running_{false};
    std::thread sync_thread_;
    std::thread minor_thread_;
    std::thread major_thread_;
};

} // namespace compactor
