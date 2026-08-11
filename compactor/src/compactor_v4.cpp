#include "compactor_v4.hpp"
#include "compactor_base.hpp"
#include <duckdb.hpp>
#include <algorithm>
#include <aws/core/Aws.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/GetObjectRequest.h>

namespace compactor {

// ============================================================================
// CONSTRUCTOR / DESTRUCTOR
// ============================================================================

CompactorV4::CompactorV4(const AppConfig& config, QueryEngine& engine, IcebergClient& iceberg)
    : config_(config), engine_(engine), iceberg_(iceberg) {
    
    // Load compaction config
    compaction_config_.sync_interval_secs = config.compaction.poll_interval_secs;
    compaction_config_.major_interval_secs = config.compaction.major_compaction_interval_secs;
    
    // Define table schemas
    TableV4 users_table;
    users_table.schema = {
        .name = "users",
        .primary_key = "slot",
        .partition_key = "slot_bucket",
        .columns = {"slot", "user_id", "created_at", "updated_at"},  // Will be detected from parquet
        .join_key = ""
    };
    tables_["users"] = users_table;
    
    TableV4 installations_table;
    installations_table.schema = {
        .name = "installations",
        .primary_key = "iid",
        .partition_key = "plt",
        .columns = {"iid", "user_slot", "plt", "mnf", "dm", "av", "is_installed"},  // Will be detected
        .join_key = "user_slot"
    };
    tables_["installations"] = installations_table;
    
    // Note: We need user_slot in installations for fast joins
    // If not present, we'll add it during load
}

CompactorV4::~CompactorV4() {
    stop();
}

void CompactorV4::start() {
    running_ = true;
    
    // Cold start
    cold_start();
    
    // Start sync thread (SYNC + MINOR)
    sync_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(compaction_config_.sync_interval_secs));
            if (!running_) break;
            
            try {
                run_sync();
                run_minor();
            } catch (const std::exception& e) {
                LOG("[ERROR] Sync/Minor failed: " << e.what());
            }
        }
    });
    
    // Start major thread
    major_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(compaction_config_.major_interval_secs));
            if (!running_) break;
            
            try {
                run_major();
            } catch (const std::exception& e) {
                LOG("[ERROR] Major failed: " << e.what());
            }
        }
    });
}

void CompactorV4::stop() {
    running_ = false;
    if (sync_thread_.joinable()) sync_thread_.join();
    if (major_thread_.joinable()) major_thread_.join();
}

CompactorV4::Stats CompactorV4::get_stats() const {
    Stats s;
    s.cold_count = cold_count_;
    s.sync_count = sync_count_;
    s.minor_count = minor_count_;
    s.major_count = major_count_;
    s.last_major = last_major_;
    
    // Count rows from tables
    try {
        auto result = engine_.conn()->Query("SELECT COUNT(*) FROM users");
        if (result && !result->HasError() && result->RowCount() > 0) {
            s.users_rows = result->GetValue(0, 0).GetValue<int64_t>();
        }
        result = engine_.conn()->Query("SELECT COUNT(*) FROM installations");
        if (result && !result->HasError() && result->RowCount() > 0) {
            s.installations_rows = result->GetValue(0, 0).GetValue<int64_t>();
        }
    } catch (...) {}
    
    return s;
}

// ============================================================================
// COLD START
// ============================================================================

void CompactorV4::cold_start() {
    int count = ++cold_count_;
    LOG("\n[COLD-" << count << "] " << now_str() << " V4 Starting...");
    auto start = std::chrono::steady_clock::now();
    
    // Load state from previous run (synced_files, last_synced_snapshot)
    load_state();
    
    // Create DuckDB tables first
    create_tables();
    
    // Sync to get latest files from Iceberg (skips already synced)
    run_sync();
    
    // Load existing base.parquet files (if any from previous run)
    load_from_parquet();
    
    // Process any incoming files into tables
    run_minor();
    
    // Create indexes
    create_indexes();
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    auto stats = get_stats();
    LOG("[COLD-" << count << "] Complete in " << elapsed << "ms");
    LOG("[COLD-" << count << "]   users: " << stats.users_rows << " rows");
    LOG("[COLD-" << count << "]   installations: " << stats.installations_rows << " rows");
    
    // Schedule initial MAJOR only if MINOR processed new files (need to persist them)
    bool has_new_data = false;
    for (const auto& [table_name, table] : tables_) {
        for (const auto& [pval, partition] : table.partitions) {
            if (partition.delta_rows > 0) {
                has_new_data = true;
                break;
            }
        }
        if (has_new_data) break;
    }
    
    if (has_new_data) {
        LOG("[COLD-" << count << "]   Scheduling MAJOR to persist new data...");
        std::thread([this]() {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            run_major();
        }).detach();
    }
}

void CompactorV4::create_tables() {
    LOG("[COLD]   Creating tables...");
    
    // Tables will be created dynamically when loading first parquet file
    // This ensures schema matches the actual data
    // For now, just drop any existing tables to start fresh
    
    try {
        engine_.conn()->Query("DROP TABLE IF EXISTS users");
        engine_.conn()->Query("DROP TABLE IF EXISTS installations");
    } catch (...) {}
    
    LOG("[COLD]   Tables ready (will be created from parquet schema)");
}

void CompactorV4::load_from_parquet() {
    LOG("[COLD]   Loading data from parquet...");
    
    auto base_path = std::filesystem::path(config_.storage_path);
    
    for (auto& [table_name, table] : tables_) {
        auto table_dir = base_path / table_name;
        if (!std::filesystem::exists(table_dir)) {
            LOG("[COLD]   " << table_name << ": no data directory");
            continue;
        }
        
        // Discover partitions
        for (const auto& entry : std::filesystem::directory_iterator(table_dir)) {
            if (!entry.is_directory()) continue;
            
            std::string dir_name = entry.path().filename().string();
            auto eq_pos = dir_name.find('=');
            if (eq_pos == std::string::npos) continue;
            
            std::string partition_value = dir_name.substr(eq_pos + 1);
            
            PartitionV4 partition;
            partition.partition_value = partition_value;
            partition.dir = entry.path();
            ::compactor::init_partition_version(static_cast<PartitionBase&>(partition));
            
            table.partitions[partition_value] = partition;
        }
        
        // Load base.parquet from each partition
        int64_t total_loaded = 0;
        for (auto& [pval, partition] : table.partitions) {
            // Find base.parquet - check version directories first (v00001M, etc)
            std::filesystem::path base_file;
            for (const auto& subentry : std::filesystem::directory_iterator(partition.dir)) {
                if (subentry.is_directory()) {
                    std::string name = subentry.path().filename().string();
                    if (name.length() >= 6 && name[0] == 'v') {
                        auto candidate = subentry.path() / "base.parquet";
                        if (std::filesystem::exists(candidate)) {
                            base_file = candidate;
                            break;
                        }
                    }
                }
            }
            
            // Fallback to legacy flat structure
            if (base_file.empty()) {
                auto legacy = partition.dir / "base.parquet";
                if (std::filesystem::exists(legacy)) {
                    base_file = legacy;
                }
            }
            
            if (base_file.empty()) continue;
            
            try {
                // Check if table exists
                bool table_exists = false;
                try {
                    auto check = engine_.conn()->Query("SELECT 1 FROM " + table_name + " LIMIT 0");
                    table_exists = (check && !check->HasError());
                } catch (...) {}
                
                std::string sql;
                if (!table_exists) {
                    // Create table from parquet
                    sql = "CREATE TABLE " + table_name + " AS SELECT * FROM read_parquet('" + base_file.string() + "')";
                } else {
                    // Insert into existing table
                    sql = "INSERT INTO " + table_name + " SELECT * FROM read_parquet('" + base_file.string() + "')";
                }
                
                LOG("[COLD]   Loading " << base_file.string());
                auto result = engine_.conn()->Query(sql);
                if (result && result->HasError()) {
                    LOG("[COLD]   " << table_name << " error: " << result->GetError());
                } else {
                    // Count rows loaded
                    auto count_result = engine_.conn()->Query("SELECT COUNT(*) FROM read_parquet('" + base_file.string() + "')");
                    if (count_result && !count_result->HasError() && count_result->RowCount() > 0) {
                        int64_t rows = count_result->GetValue(0, 0).GetValue<int64_t>();
                        partition.base_rows = rows;
                        total_loaded += rows;
                    }
                }
            } catch (const std::exception& e) {
                LOG("[COLD]   " << table_name << "/" << pval << " load error: " << e.what());
            }
            
            // Also load delta.parquet if exists (in same directory as base.parquet)
            auto delta_file = base_file.parent_path() / "delta.parquet";
            if (std::filesystem::exists(delta_file)) {
                try {
                    std::string sql;
                    if (table_name == "users") {
                        sql = "INSERT OR REPLACE INTO users "
                              "SELECT slot, user_id, slot_bucket, created_at, updated_at "
                              "FROM read_parquet('" + delta_file.string() + "')";
                    } else {
                        sql = "INSERT OR REPLACE INTO installations "
                              "SELECT iid, user_id, user_slot, plt, mnf, dm, av, is_installed, created_at, updated_at "
                              "FROM read_parquet('" + delta_file.string() + "')";
                    }
                    engine_.conn()->Query(sql);
                } catch (...) {}
            }
        }
        
        LOG("[COLD]   " << table_name << ": loaded " << total_loaded << " rows from " << table.partitions.size() << " partitions");
        table.total_rows = total_loaded;
    }
}

void CompactorV4::create_indexes() {
    LOG("[COLD]   Creating indexes...");
    
    // Index on user_id for joins (both tables have this column from parquet)
    try {
        engine_.conn()->Query("CREATE INDEX IF NOT EXISTS idx_installations_user_id ON installations(user_id)");
        engine_.conn()->Query("CREATE INDEX IF NOT EXISTS idx_users_user_id ON users(user_id)");
    } catch (const std::exception& e) {
        LOG("[COLD]   Index creation error: " << e.what());
    }
    
    LOG("[COLD]   Indexes created");
}

// ============================================================================
// SYNC
// ============================================================================

void CompactorV4::run_sync() {
    int count = ++sync_count_;
    LOG("\n[SYNC-" << count << "] " << now_str() << " Starting...");
    auto start = std::chrono::steady_clock::now();
    
    ensure_valid_token();
    
    for (auto& [table_name, table] : tables_) {
        sync_table(table_name);
    }
    
    // Save state after sync (persists synced_files across restarts)
    save_state();
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    LOG("[SYNC-" << count << "] Complete in " << elapsed << "ms");
}

void CompactorV4::sync_table(const std::string& table_name) {
    auto& table = tables_[table_name];
    
    // Use base function to get new files from Iceberg
    auto sync_result = ::compactor::get_new_files_from_iceberg(
        engine_, iceberg_, config_.iceberg.namespace_name, table_name,
        table.last_synced_snapshot, table.synced_files);
    
    // Combine data and delete files
    std::vector<std::pair<std::string, bool>> new_files;  // path, is_delete
    for (const auto& f : sync_result.data_files) {
        new_files.push_back({f, false});
    }
    for (const auto& f : sync_result.delete_files) {
        new_files.push_back({f, true});
    }
    
    if (new_files.empty()) {
        LOG("[SYNC]   " << table_name << ": no new files");
        return;
    }
    
    LOG("[SYNC]   " << table_name << ": " << new_files.size() << " new files to download");
    
    auto table_dir = get_table_dir(table_name);
    
    // Progress tracking
    auto start_time = std::chrono::steady_clock::now();
    auto last_report = start_time;
    int files_downloaded = 0;
    int64_t total_bytes = 0;
    
    for (const auto& [s3_path, is_delete] : new_files) {
        // Parse partition value from path
        std::string partition_value = "default";
        auto partition_key = table.schema.partition_key;
        
        size_t pk_pos = s3_path.find(partition_key + "=");
        if (pk_pos != std::string::npos) {
            size_t start = pk_pos + partition_key.length() + 1;
            size_t end = s3_path.find('/', start);
            partition_value = s3_path.substr(start, end - start);
        }
        
        // Ensure partition exists
        if (table.partitions.find(partition_value) == table.partitions.end()) {
            PartitionV4 partition;
            partition.partition_value = partition_value;
            partition.dir = table_dir / (partition_key + "=" + partition_value);
            std::filesystem::create_directories(partition.dir);
            std::filesystem::create_directories(partition.dir / "incoming");
            std::filesystem::create_directories(partition.dir / "incoming_deletes");
            ::compactor::init_partition_version(static_cast<PartitionBase&>(partition));
            table.partitions[partition_value] = partition;
        }
        
        auto& partition = table.partitions[partition_value];
        
        // Download to incoming (delete files go to incoming_deletes)
        std::string filename = std::filesystem::path(s3_path).filename().string();
        auto local_path = is_delete 
            ? (partition.dir / "incoming_deletes" / filename)
            : (partition.dir / "incoming" / filename);
        
        // Skip if already downloaded (from previous run)
        if (file_exists_locally(partition.dir, filename, is_delete)) {
            table.synced_files.insert(s3_path);
            continue;
        }
        
        ::compactor::download_file(engine_, s3_path, local_path);
        table.synced_files.insert(s3_path);
        files_downloaded++;
        
        // Get file size
        if (std::filesystem::exists(local_path)) {
            total_bytes += std::filesystem::file_size(local_path);
        }
        
        // Progress report every 5 seconds
        auto now = std::chrono::steady_clock::now();
        auto since_last = std::chrono::duration_cast<std::chrono::seconds>(now - last_report).count();
        if (since_last >= 5) {
            LOG("[SYNC]   " << table_name << ": " << files_downloaded << "/" << new_files.size() 
                << " files (" << format_bytes(total_bytes) << ")");
            last_report = now;
        }
    }
    
    // Final report
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_time).count();
    double speed_mbps = elapsed > 0 ? (total_bytes / 1024.0 / 1024.0) / (elapsed / 1000.0) : 0;
    LOG("[SYNC]   " << table_name << ": complete - " << files_downloaded << " files, " 
        << format_bytes(total_bytes) << " in " << elapsed << "ms (" 
        << std::fixed << std::setprecision(1) << speed_mbps << " MB/s)");
}

// ============================================================================
// MINOR
// ============================================================================

void CompactorV4::run_minor() {
    // Check if MAJOR is running
    std::unique_lock<std::mutex> major_lock(major_mutex_, std::try_to_lock);
    if (!major_lock.owns_lock()) {
        LOG("[MINOR] Skipping - MAJOR in progress");
        return;
    }
    
    int count = ++minor_count_;
    LOG("\n[MINOR-" << count << "] " << now_str() << " Starting...");
    auto start = std::chrono::steady_clock::now();
    
    int partitions_updated = 0;
    int rows_inserted = 0;
    int rows_deleted = 0;
    
    for (auto& [table_name, table] : tables_) {
        for (auto& [pval, partition] : table.partitions) {
            auto incoming_dir = partition.dir / "incoming";
            auto incoming_deletes_dir = partition.dir / "incoming_deletes";
            
            bool has_incoming = std::filesystem::exists(incoming_dir) && 
                               !std::filesystem::is_empty(incoming_dir);
            bool has_deletes = std::filesystem::exists(incoming_deletes_dir) && 
                              !std::filesystem::is_empty(incoming_deletes_dir);
            
            if (!has_incoming && !has_deletes) continue;
            
            partitions_updated++;
            
            // Apply data changes
            if (has_incoming) {
                int inserted = 0;
                apply_incoming_data(table_name, partition);
                rows_inserted += inserted;
            }
            
            // Apply deletes
            if (has_deletes) {
                int deleted = 0;
                apply_incoming_deletes(table_name, partition);
                rows_deleted += deleted;
            }
        }
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    if (partitions_updated > 0) {
        LOG("[MINOR-" << count << "] Complete in " << elapsed << "ms");
        LOG("[MINOR-" << count << "]   " << partitions_updated << " partitions, +" 
            << rows_inserted << " rows, -" << rows_deleted << " rows");
    } else {
        LOG("[MINOR-" << count << "] No changes (" << elapsed << "ms)");
    }
}

void CompactorV4::apply_incoming_data(const std::string& table_name, PartitionV4& partition) {
    auto incoming_dir = partition.dir / "incoming";
    
    std::vector<std::filesystem::path> files;
    if (!std::filesystem::exists(incoming_dir)) return;
    
    for (const auto& entry : std::filesystem::directory_iterator(incoming_dir)) {
        if (entry.path().extension() == ".parquet") {
            files.push_back(entry.path());
        }
    }
    
    if (files.empty()) return;
    
    LOG("[MINOR]   " << table_name << "/" << partition.partition_value << ": " << files.size() << " files to load");
    
    int64_t rows_loaded = 0;
    bool table_exists = false;
    
    // Check if table exists
    try {
        auto check = engine_.conn()->Query("SELECT 1 FROM " + table_name + " LIMIT 0");
        table_exists = (check && !check->HasError());
    } catch (...) {
        table_exists = false;
    }
    
    for (const auto& file : files) {
        try {
            // First count rows in the parquet file
            auto count_before = engine_.conn()->Query("SELECT COUNT(*) FROM read_parquet('" + file.string() + "')");
            int64_t file_rows = 0;
            if (count_before && !count_before->HasError() && count_before->RowCount() > 0) {
                file_rows = count_before->GetValue(0, 0).GetValue<int64_t>();
            }
            
            std::string sql;
            if (!table_exists) {
                // Create table from first parquet file
                sql = "CREATE TABLE " + table_name + " AS SELECT * FROM read_parquet('" + file.string() + "')";
                auto result = engine_.conn()->Query(sql);
                if (result && result->HasError()) {
                    LOG("[MINOR]   " << table_name << " create error: " << result->GetError());
                    continue;
                }
                table_exists = true;
                rows_loaded += file_rows;
            } else {
                // Insert into existing table
                sql = "INSERT INTO " + table_name + " SELECT * FROM read_parquet('" + file.string() + "')";
                auto result = engine_.conn()->Query(sql);
                if (result && result->HasError()) {
                    LOG("[MINOR]   " << table_name << " insert error: " << result->GetError());
                } else {
                    rows_loaded += file_rows;
                }
            }
            
            // Delete the processed file
            std::filesystem::remove(file);
            
        } catch (const std::exception& e) {
            LOG("[MINOR]   " << table_name << " apply error: " << e.what());
        }
    }
    
    partition.delta_rows += rows_loaded;
    LOG("[MINOR]   " << table_name << "/" << partition.partition_value << ": loaded " << rows_loaded << " rows");
}

void CompactorV4::apply_incoming_deletes(const std::string& table_name, PartitionV4& partition) {
    auto incoming_deletes_dir = partition.dir / "incoming_deletes";
    
    std::vector<std::filesystem::path> files;
    for (const auto& entry : std::filesystem::directory_iterator(incoming_deletes_dir)) {
        if (entry.path().extension() == ".parquet") {
            files.push_back(entry.path());
        }
    }
    
    if (files.empty()) return;
    
    auto& table = tables_[table_name];
    std::string pk = table.schema.primary_key;
    
    for (const auto& file : files) {
        try {
            std::string sql = "DELETE FROM " + table_name + " WHERE " + pk + 
                             " IN (SELECT " + pk + " FROM read_parquet('" + file.string() + "'))";
            
            auto result = engine_.conn()->Query(sql);
            if (result && !result->HasError()) {
                partition.delete_rows += result->GetValue(0, 0).GetValue<int64_t>();
            }
            
            // Delete the processed file
            std::filesystem::remove(file);
            
        } catch (const std::exception& e) {
            LOG("[MINOR]   " << table_name << " delete error: " << e.what());
        }
    }
}

// ============================================================================
// MAJOR
// ============================================================================

void CompactorV4::run_major() {
    // Acquire exclusive lock
    std::lock_guard<std::mutex> major_lock(major_mutex_);
    
    int count = ++major_count_;
    LOG("\n[MAJOR-" << count << "] " << now_str() << " Starting...");
    auto start = std::chrono::steady_clock::now();
    
    int partitions_exported = 0;
    int64_t total_rows = 0;
    
    for (auto& [table_name, table] : tables_) {
        for (auto& [pval, partition] : table.partitions) {
            // Check if this partition needs MAJOR
            // (Either enough delta rows or enough time since last MAJOR)
            bool needs_major = partition.delta_rows > compaction_config_.major_row_threshold;
            if (partition.base_rows > 0) {
                float ratio = static_cast<float>(partition.delta_rows) / partition.base_rows;
                needs_major = needs_major || ratio > compaction_config_.major_ratio_threshold;
            }
            
            // For first MAJOR, always run
            if (major_count_ == 1) needs_major = true;
            
            if (!needs_major) continue;
            
            partitions_exported++;
            export_partition_to_parquet(table_name, partition);
            
            // Reset delta counters
            partition.base_rows = partition.base_rows + partition.delta_rows - partition.delete_rows;
            partition.delta_rows = 0;
            partition.delete_rows = 0;
            total_rows += partition.base_rows;
            
            // Cleanup old versions
            cleanup_old_versions(partition);
        }
    }
    
    last_major_ = std::chrono::steady_clock::now();
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    LOG("[MAJOR-" << count << "] Complete in " << elapsed << "ms");
    LOG("[MAJOR-" << count << "]   " << partitions_exported << " partitions, " << total_rows << " total rows");
}

void CompactorV4::export_partition_to_parquet(const std::string& table_name, PartitionV4& partition) {
    // Create new version directory
    int new_major = partition.major_version + 1;
    std::string new_version = format_version(new_major, 0);
    auto new_version_dir = partition.dir / new_version;
    std::filesystem::create_directories(new_version_dir);
    
    auto new_base_file = new_version_dir / "base.parquet";
    
    // Export table data for this partition
    auto& table = tables_[table_name];
    std::string partition_key = table.schema.partition_key;
    
    std::string sql = "COPY (SELECT * FROM " + table_name + 
                      " WHERE " + partition_key + " = " + partition.partition_value + 
                      ") TO '" + new_base_file.string() + "' (FORMAT PARQUET, COMPRESSION ZSTD)";
    
    try {
        auto result = engine_.conn()->Query(sql);
        if (result && !result->HasError()) {
            LOG("[MAJOR]   " << table_name << "/" << partition.partition_value 
                << ": exported to " << new_version);
        }
    } catch (const std::exception& e) {
        LOG("[MAJOR]   Export error: " << e.what());
        return;
    }
    
    // Update current symlink (use relative path so it's portable)
    auto current_link = partition.dir / "current";
    if (std::filesystem::exists(current_link) || std::filesystem::is_symlink(current_link)) {
        std::filesystem::remove(current_link);
    }
    std::filesystem::create_directory_symlink(new_version, current_link);
    
    // Update version
    partition.major_version = new_major;
    partition.minor_version = 0;
}

void CompactorV4::cleanup_old_versions(PartitionV4& partition) {
    // Keep last 5 versions
    const int keep_count = 5;
    
    std::vector<std::filesystem::path> versions;
    for (const auto& entry : std::filesystem::directory_iterator(partition.dir)) {
        if (entry.is_directory()) {
            std::string name = entry.path().filename().string();
            if (name.length() > 0 && name[0] == 'v') {
                versions.push_back(entry.path());
            }
        }
    }
    
    if (versions.size() <= keep_count) return;
    
    // Sort by name (older versions have smaller names)
    std::sort(versions.begin(), versions.end());
    
    // Remove oldest
    for (size_t i = 0; i < versions.size() - keep_count; i++) {
        std::filesystem::remove_all(versions[i]);
    }
}

// ============================================================================
// HELPERS
// ============================================================================

std::filesystem::path CompactorV4::get_table_dir(const std::string& table_name) {
    // storage_path already includes namespace (e.g., ./data/hesabimstb)
    return std::filesystem::path(config_.storage_path) / table_name;
}

std::string CompactorV4::get_duckdb_table_name(const std::string& table_name, const std::string& partition_value) {
    // We use single tables, not per-partition
    return table_name;
}

void CompactorV4::ensure_valid_token() {
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::minutes>(now - token_obtained_at_).count();
    
    // Refresh if token is older than 50 minutes (before 60 min expiry)
    if (elapsed >= 50 || token_obtained_at_ == std::chrono::steady_clock::time_point{}) {
        LOG("[TOKEN] Refreshing OAuth token...");
        iceberg_.ensure_valid_token();
        token_obtained_at_ = now;
    }
}

void CompactorV4::save_state() {
    auto state_file = std::filesystem::path(config_.storage_path) / ".compactor_state.json";
    
    nlohmann::json state;
    for (const auto& [table_name, table] : tables_) {
        nlohmann::json table_state;
        table_state["last_synced_snapshot"] = table.last_synced_snapshot;
        table_state["synced_files"] = nlohmann::json::array();
        for (const auto& f : table.synced_files) {
            table_state["synced_files"].push_back(f);
        }
        state[table_name] = table_state;
    }
    
    std::ofstream out(state_file);
    out << state.dump(2);
    LOG("[STATE] Saved state: " << tables_["users"].synced_files.size() << " user files, "
        << tables_["installations"].synced_files.size() << " installation files");
}

void CompactorV4::load_state() {
    auto state_file = std::filesystem::path(config_.storage_path) / ".compactor_state.json";
    
    if (!std::filesystem::exists(state_file)) {
        LOG("[STATE] No state file found");
        return;
    }
    
    try {
        std::ifstream in(state_file);
        nlohmann::json state = nlohmann::json::parse(in);
        
        for (auto& [table_name, table] : tables_) {
            if (state.contains(table_name)) {
                auto& ts = state[table_name];
                table.last_synced_snapshot = ts.value("last_synced_snapshot", (int64_t)-1);
                if (ts.contains("synced_files")) {
                    for (const auto& f : ts["synced_files"]) {
                        table.synced_files.insert(f.get<std::string>());
                    }
                }
            }
        }
        
        // Validate: if no base.parquet exists for any table, clear synced_files to force re-download
        auto base_path = std::filesystem::path(config_.storage_path);
        bool has_any_data = false;
        for (const auto& [table_name, table] : tables_) {
            auto table_dir = base_path / table_name;
            if (std::filesystem::exists(table_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(table_dir)) {
                    if (entry.is_directory()) {
                        // Check for base.parquet in any version directory (v00001M, etc)
                        for (const auto& subentry : std::filesystem::directory_iterator(entry.path())) {
                            if (subentry.is_directory()) {
                                auto base_file = subentry.path() / "base.parquet";
                                if (std::filesystem::exists(base_file)) {
                                    has_any_data = true;
                                    break;
                                }
                            }
                        }
                        // Also check legacy flat structure
                        auto legacy_base = entry.path() / "base.parquet";
                        auto incoming = entry.path() / "incoming";
                        if (std::filesystem::exists(legacy_base) ||
                            (std::filesystem::exists(incoming) && !std::filesystem::is_empty(incoming))) {
                            has_any_data = true;
                        }
                        if (has_any_data) break;
                    }
                }
            }
            if (has_any_data) break;
        }
        
        if (!has_any_data && !tables_["users"].synced_files.empty()) {
            LOG("[STATE] No local data found but state claims files synced - clearing state");
            for (auto& [table_name, table] : tables_) {
                table.synced_files.clear();
                table.last_synced_snapshot = -1;
            }
            return;
        }
        
        LOG("[STATE] Loaded state: " << tables_["users"].synced_files.size() << " user files, "
            << tables_["installations"].synced_files.size() << " installation files");
    } catch (const std::exception& e) {
        LOG("[STATE] Error loading state: " << e.what());
    }
}

// Manual triggers
void CompactorV4::trigger_sync() { run_sync(); }
void CompactorV4::trigger_minor() { run_minor(); }
void CompactorV4::trigger_major() { run_major(); }

} // namespace compactor
