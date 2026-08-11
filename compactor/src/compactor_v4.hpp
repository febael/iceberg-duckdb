#pragma once

#include "compactor_base.hpp"

namespace compactor {

// V4: DuckDB tables instead of views
// - Tables are the live query surface (indexed, deduplicated)
// - Parquet files are durability/checkpoint
// - MINOR: incremental DELETE + INSERT
// - MAJOR: export tables to new base.parquet

struct TableSchemaV4 {
    std::string name;
    std::string primary_key;           // e.g., "slot" for users, "iid" for installations
    std::string partition_key;         // e.g., "slot_bucket" for users, "plt" for installations
    std::vector<std::string> columns;  // All columns in order
    std::string join_key;              // For installations: "user_slot" to enable fast joins
};

struct PartitionV4 : public PartitionBase {
    // Stats
    int64_t base_rows = 0;
    int64_t delta_rows = 0;            // Rows added/updated since last MAJOR
    int64_t delete_rows = 0;           // Rows deleted since last MAJOR
};

struct TableV4 : public TableBase {
    TableSchemaV4 schema;
    std::map<std::string, PartitionV4> partitions;
    int64_t total_rows = 0;
};

class CompactorV4 {
public:
    CompactorV4(const AppConfig& config, QueryEngine& engine, IcebergClient& iceberg);
    ~CompactorV4();
    
    void start();
    void stop();
    
    // Manual triggers (for testing)
    void trigger_sync();
    void trigger_minor();
    void trigger_major();
    
    // Stats
    struct Stats {
        int64_t users_rows = 0;
        int64_t installations_rows = 0;
        int cold_count = 0;
        int sync_count = 0;
        int minor_count = 0;
        int major_count = 0;
        std::chrono::steady_clock::time_point last_major;
    };
    Stats get_stats() const;
    
private:
    // Initialization
    void cold_start();
    void create_tables();
    void load_from_parquet();
    void create_indexes();
    
    // Sync phase: download new files from Iceberg
    void run_sync();
    void sync_table(const std::string& table_name);
    
    // Minor phase: apply incremental changes
    void run_minor();
    void apply_incoming_data(const std::string& table_name, PartitionV4& partition);
    void apply_incoming_deletes(const std::string& table_name, PartitionV4& partition);
    
    // Major phase: export tables to parquet, reset deltas
    void run_major();
    void export_partition_to_parquet(const std::string& table_name, PartitionV4& partition);
    void cleanup_old_versions(PartitionV4& partition);
    
    // Helpers
    std::filesystem::path get_table_dir(const std::string& table_name);
    std::string get_duckdb_table_name(const std::string& table_name, const std::string& partition_value);
    
    // State persistence
    void save_state();
    void load_state();
    
    // Token refresh
    void ensure_valid_token();
    
    // Config
    AppConfig config_;
    struct {
        int sync_interval_secs = 30;
        int major_interval_secs = 3600;
        int major_row_threshold = 100000;
        float major_ratio_threshold = 0.1f;
    } compaction_config_;
    
    // State
    QueryEngine& engine_;
    IcebergClient& iceberg_;
    std::map<std::string, TableV4> tables_;
    
    // Threading
    std::atomic<bool> running_{false};
    std::thread sync_thread_;
    std::thread major_thread_;
    mutable std::shared_mutex tables_mutex_;
    std::mutex major_mutex_;
    
    // Stats
    std::atomic<int> cold_count_{0};
    std::atomic<int> sync_count_{0};
    std::atomic<int> minor_count_{0};
    std::atomic<int> major_count_{0};
    std::chrono::steady_clock::time_point last_major_;
    
    // Token management
    std::chrono::steady_clock::time_point token_obtained_at_;
};

} // namespace compactor
