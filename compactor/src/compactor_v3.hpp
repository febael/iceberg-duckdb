#pragma once

#include <string>
#include <vector>
#include <map>
#include <set>
#include <filesystem>
#include <atomic>
#include <thread>
#include <chrono>
#include <mutex>
#include "config.hpp"
#include "query_engine.hpp"
#include "iceberg_client.hpp"

namespace compactor {

// Freshness mode for query handling
enum class FreshnessMode {
    V3_1,  // Multiple views: users_low, users_normal, users_high
    V3_2,  // Query-time rewriting (no static views)
    V3_3   // Base view + UNION incoming at query time
};

// Configuration for compactor timing
struct CompactorConfig {
    int sync_interval_secs = 15;          // SYNC every 15 seconds
    int minor_after_syncs = 4;            // MINOR after every 4 SYNCs
    int major_interval_secs = 300;        // MAJOR every 5 minutes
    int recon_after_majors = 5;           // RECON after 5 MAJORs create new files
    double major_threshold_ratio = 0.10;  // MAJOR if small files > 10% of main file
};

// Partition state
struct Partition {
    std::string key;           // e.g., "slot_bucket"
    std::string value;         // e.g., "0"
    std::filesystem::path dir; // e.g., data/users/slot_bucket=0/
    
    // Version management: vXXXXXM (major) or vXXXXXmYYY (minor)
    int major_version = 0;     // 5-digit major version (after COLD/MAJOR)
    int minor_version = 0;     // 3-digit minor version (after MINOR), 0 = major version
    
    // File sizes
    int64_t main_file_bytes = 0;      // The big merged data file
    int64_t small_files_bytes = 0;    // Sum of unmerged small files
    int64_t delete_files_bytes = 0;   // Sum of delete files
    int64_t row_count = 0;
};

// Table state
struct Table {
    std::string name;
    std::string partition_key;
    std::vector<std::string> primary_keys;  // For delete matching
    int64_t last_synced_snapshot = -1;
    std::map<std::string, Partition> partitions;
    std::set<std::string> synced_files;  // Track files we've already downloaded
};

class CompactorV3 {
public:
    CompactorV3(const AppConfig& config, QueryEngine& engine, IcebergClient& iceberg, 
                FreshnessMode mode = FreshnessMode::V3_3);
    ~CompactorV3();
    
    void start();
    void stop();
    
    // Get freshness mode
    FreshnessMode mode() const { return mode_; }
    
    // Rewrite query for freshness (used by v3.2 and v3.3)
    std::string rewrite_for_freshness(const std::string& sql, const std::string& freshness);
    
    // Manual triggers for testing
    void trigger_sync();
    void trigger_minor();
    void trigger_major();
    void trigger_recon();
    
    // Query logging
    void log_query(const std::string& sql, int64_t ttfb_ms);
    
private:
    // Phase implementations
    void cold_start();
    void create_initial_base();
    void run_sync();
    void run_minor();
    void run_major();
    void run_recon();
    
    // Sync helpers
    void sync_table(const std::string& table_name);
    std::vector<std::string> get_new_files_from_iceberg(const std::string& table_name);
    void download_file(const std::string& s3_path, const std::filesystem::path& local_path);
    
    // Minor helpers
    void convert_equality_to_positional(const std::string& table, Partition& partition);
    void merge_small_files(const std::string& table, Partition& partition);
    
    // Major helpers
    bool should_run_major(const Partition& partition);
    void compact_partition(const std::string& table, Partition& partition);
    
    // Recon helpers
    void upload_to_iceberg(const std::string& table, const std::filesystem::path& local_file);
    void commit_to_iceberg(const std::string& table);
    void cleanup_archived(const std::string& table);
    
    // Utilities
    std::filesystem::path get_table_dir(const std::string& table);
    std::filesystem::path get_partition_dir(const std::string& table, const std::string& partition_value);
    std::pair<std::string, std::string> get_base_delta_patterns(const std::string& table_name);  // Returns (base_pattern, delta_pattern)
    void register_views();
    void register_views_v3_1();  // Multiple views per table
    void register_views_v3_2();  // No views (query-time rewriting)
    void register_views_v3_3();  // Base view + UNION at query time
    std::string format_bytes(int64_t bytes);
    std::string now_str();
    
    // Version management: vXXXXXM (major) or vXXXXXmYYY (minor)
    std::string format_version(int major, int minor);  // e.g., "v00001M" or "v00001m002"
    std::filesystem::path get_version_dir(Partition& partition, int major, int minor);
    std::filesystem::path get_current_dir(Partition& partition);
    void switch_to_major(Partition& partition, int major);
    void switch_to_minor(Partition& partition, int minor);
    void cleanup_old_majors(Partition& partition);
    void init_partition_version(Partition& partition);
    
    FreshnessMode mode_;
    const AppConfig& app_config_;
    CompactorConfig config_;
    QueryEngine& engine_;
    IcebergClient& iceberg_;
    
    std::map<std::string, Table> tables_;
    std::filesystem::path data_dir_;
    
    // Counters
    std::atomic<int> sync_count_{0};
    std::atomic<int> minor_count_{0};
    std::atomic<int> major_count_{0};
    std::atomic<int> recon_count_{0};
    std::atomic<int> query_count_{0};
    
    int syncs_since_minor_ = 0;
    int majors_with_new_files_ = 0;
    
    // Threading
    std::atomic<bool> running_{false};
    std::thread sync_thread_;
    std::thread major_thread_;
    std::mutex mutex_;
};

} // namespace compactor
