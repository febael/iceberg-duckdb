#include "compactor_v3.hpp"
#include <iostream>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <regex>

namespace compactor {

// Simple logger that writes to both stdout and file
static std::ofstream g_log_file;
static std::mutex g_log_mutex;

static void log_init() {
    static bool initialized = false;
    if (!initialized) {
        g_log_file.open("compactor.log", std::ios::app);
        initialized = true;
    }
}

static void log_msg(const std::string& msg) {
    log_init();
    std::lock_guard<std::mutex> lock(g_log_mutex);
    std::cout << msg << std::endl;
    if (g_log_file.is_open()) {
        auto now = std::chrono::system_clock::now();
        auto time = std::chrono::system_clock::to_time_t(now);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()) % 1000;
        g_log_file << std::put_time(std::localtime(&time), "%Y-%m-%d %H:%M:%S")
                   << '.' << std::setfill('0') << std::setw(3) << ms.count()
                   << " " << msg << std::endl;
        g_log_file.flush();
    }
}

#define LOG(x) do { std::ostringstream _ss; _ss << x; log_msg(_ss.str()); } while(0)

// ============================================================================
// UTILITIES
// ============================================================================

std::string CompactorV3::now_str() {
    auto now = std::chrono::system_clock::now();
    auto time = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()) % 1000;
    
    std::ostringstream ss;
    ss << std::put_time(std::localtime(&time), "%H:%M:%S")
       << '.' << std::setfill('0') << std::setw(3) << ms.count();
    return ss.str();
}

std::string CompactorV3::format_bytes(int64_t bytes) {
    const char* units[] = {"B", "KB", "MB", "GB", "TB"};
    int unit = 0;
    double size = static_cast<double>(bytes);
    
    while (size >= 1024 && unit < 4) {
        size /= 1024;
        unit++;
    }
    
    std::ostringstream ss;
    ss << std::fixed << std::setprecision(1) << size << " " << units[unit];
    return ss.str();
}

std::filesystem::path CompactorV3::get_table_dir(const std::string& table) {
    return data_dir_ / table;
}

std::filesystem::path CompactorV3::get_partition_dir(const std::string& table, const std::string& partition_value) {
    auto& tbl = tables_[table];
    return data_dir_ / table / (tbl.partition_key + "=" + partition_value);
}

// ============================================================================
// VERSION MANAGEMENT
// ============================================================================

std::string CompactorV3::format_version(int major, int minor) {
    std::ostringstream ss;
    ss << "v" << std::setw(5) << std::setfill('0') << major;
    if (minor == 0) {
        ss << "M";  // Major version: v00001M
    } else {
        ss << "m" << std::setw(3) << std::setfill('0') << minor;  // Minor: v00001m001
    }
    return ss.str();
}

std::filesystem::path CompactorV3::get_version_dir(Partition& partition, int major, int minor) {
    return partition.dir / format_version(major, minor);
}

std::filesystem::path CompactorV3::get_current_dir(Partition& partition) {
    return partition.dir / "current";
}

void CompactorV3::switch_to_major(Partition& partition, int major) {
    auto current_link = get_current_dir(partition);
    auto version_name = format_version(major, 0);
    
    // Remove existing symlink if present
    if (std::filesystem::is_symlink(current_link)) {
        std::filesystem::remove(current_link);
    }
    
    // Create symlink: current -> vXXXXXM
    std::filesystem::create_directory_symlink(version_name, current_link);
    
    partition.major_version = major;
    partition.minor_version = 0;
    LOG("[VERSION] " << partition.dir.filename().string() << ": switched to " << version_name);
}

void CompactorV3::switch_to_minor(Partition& partition, int minor) {
    auto current_link = get_current_dir(partition);
    auto version_name = format_version(partition.major_version, minor);
    
    // Remove existing symlink if present
    if (std::filesystem::is_symlink(current_link)) {
        std::filesystem::remove(current_link);
    }
    
    // Create symlink: current -> vXXXXXmYYY
    std::filesystem::create_directory_symlink(version_name, current_link);
    
    partition.minor_version = minor;
    LOG("[VERSION] " << partition.dir.filename().string() << ": switched to " << version_name);
}

void CompactorV3::cleanup_old_majors(Partition& partition) {
    // Delete all versions from previous major versions
    // Current major is partition.major_version, delete anything with major < that
    std::regex version_regex("v(\\d{5})(M|m\\d{3})");
    
    for (const auto& entry : std::filesystem::directory_iterator(partition.dir)) {
        if (!entry.is_directory()) continue;
        std::string name = entry.path().filename().string();
        std::smatch match;
        if (std::regex_match(name, match, version_regex)) {
            int major = std::stoi(match[1].str());
            if (major < partition.major_version) {
                try {
                    std::filesystem::remove_all(entry.path());
                    LOG("[VERSION] Deleted " << name);
                } catch (...) {}
            }
        }
    }
}

void CompactorV3::init_partition_version(Partition& partition) {
    auto current_link = get_current_dir(partition);
    std::regex version_regex("v(\\d{5})(M|m(\\d{3}))");
    
    if (std::filesystem::is_symlink(current_link)) {
        // Read existing symlink to get current version
        auto target = std::filesystem::read_symlink(current_link);
        std::string target_name = target.filename().string();
        std::smatch match;
        if (std::regex_match(target_name, match, version_regex)) {
            partition.major_version = std::stoi(match[1].str());
            if (match[2].str() == "M") {
                partition.minor_version = 0;
            } else {
                partition.minor_version = std::stoi(match[3].str());
            }
            return;
        }
    }
    
    // No valid symlink - find highest existing version
    int max_major = 0, max_minor = 0;
    if (std::filesystem::exists(partition.dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(partition.dir)) {
            if (!entry.is_directory()) continue;
            std::string name = entry.path().filename().string();
            std::smatch match;
            if (std::regex_match(name, match, version_regex)) {
                int major = std::stoi(match[1].str());
                int minor = (match[2].str() == "M") ? 0 : std::stoi(match[3].str());
                if (major > max_major || (major == max_major && minor > max_minor)) {
                    max_major = major;
                    max_minor = minor;
                }
            }
        }
    }
    partition.major_version = max_major;
    partition.minor_version = max_minor;
}

// ============================================================================
// CONSTRUCTOR / DESTRUCTOR
// ============================================================================

CompactorV3::CompactorV3(const AppConfig& config, QueryEngine& engine, IcebergClient& iceberg, FreshnessMode mode)
    : mode_(mode), app_config_(config), engine_(engine), iceberg_(iceberg) {
    
    data_dir_ = std::filesystem::path("./data") / config.iceberg.namespace_name;
    std::filesystem::create_directories(data_dir_);
    
    // Load config from app_config
    config_.sync_interval_secs = config.compaction.poll_interval_secs;
    config_.major_interval_secs = config.compaction.major_compaction_interval_secs;
    config_.major_threshold_ratio = config.compaction.delete_threshold_ratio;
    
    // Initialize tables
    for (const auto& table_name : config.iceberg.tables) {
        tables_[table_name] = Table{.name = table_name};
    }
    
    LOG("[CompactorV3] Mode: " << (mode == FreshnessMode::V3_1 ? "v3.1 (multiple views)" :
                                   mode == FreshnessMode::V3_2 ? "v3.2 (query-time rewrite)" :
                                   "v3.3 (view + UNION)"));
}

CompactorV3::~CompactorV3() {
    stop();
}

// ============================================================================
// START / STOP
// ============================================================================

void CompactorV3::start() {
    running_ = true;
    
    // COLD start
    cold_start();
    
    // SYNC thread
    sync_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(config_.sync_interval_secs));
            if (running_) {
                run_sync();
                
                // Check if MINOR should run
                syncs_since_minor_++;
                if (syncs_since_minor_ >= config_.minor_after_syncs) {
                    run_minor();
                    syncs_since_minor_ = 0;
                }
            }
        }
    });
    
    // MAJOR thread
    major_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(config_.major_interval_secs));
            if (running_) {
                run_major();
            }
        }
    });
}

void CompactorV3::stop() {
    running_ = false;
    if (sync_thread_.joinable()) sync_thread_.join();
    if (major_thread_.joinable()) major_thread_.join();
}

// ============================================================================
// COLD START
// ============================================================================

void CompactorV3::cold_start() {
    LOG("[COLD] " << now_str() << " Starting..." );
    auto start = std::chrono::steady_clock::now();
    
    // Get partition keys from Iceberg metadata
    for (auto& [table_name, table] : tables_) {
        try {
            auto table_json = iceberg_.load_table(app_config_.iceberg.namespace_name, table_name);
            if (table_json.contains("metadata")) {
                auto& metadata = table_json["metadata"];
                if (metadata.contains("partition-specs")) {
                    for (const auto& spec : metadata["partition-specs"]) {
                        if (spec.contains("fields") && !spec["fields"].empty()) {
                            table.partition_key = spec["fields"][0].value("name", "");
                            LOG("[COLD]   " << table_name << ": partition_key=" << table.partition_key );
                            break;
                        }
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG("[COLD]   " << table_name << ": error loading metadata: " << e.what() );
        }
    }
    
    // Initial sync
    run_sync();
    
    // Create initial base.parquet from all incoming files
    create_initial_base();
    
    // Register views
    register_views();
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    LOG("[COLD] " << now_str() << " Complete in " << elapsed << "ms" );
}

void CompactorV3::create_initial_base() {
    LOG("[COLD]   Creating initial base files...");
    
    for (auto& [table_name, table] : tables_) {
        for (auto& [partition_value, partition] : table.partitions) {
            // Initialize version tracking
            init_partition_version(partition);
            
            auto incoming_dir = partition.dir / "incoming";
            
            // Check if we already have a versioned base
            auto current_dir = get_current_dir(partition);
            if (std::filesystem::exists(current_dir / "base.parquet")) {
                continue;
            }
            
            // Check for legacy flat base.parquet at partition root
            auto legacy_base = partition.dir / "base.parquet";
            auto legacy_delta = partition.dir / "delta.parquet";
            bool has_legacy = std::filesystem::exists(legacy_base);
            
            // Collect incoming files
            std::vector<std::filesystem::path> incoming_files;
            if (std::filesystem::exists(incoming_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(incoming_dir)) {
                    if (entry.path().extension() == ".parquet") {
                        incoming_files.push_back(entry.path());
                    }
                }
            }
            
            if (incoming_files.empty() && !has_legacy) {
                continue;
            }
            
            // Create new major version directory (COLD = major version)
            int new_major = partition.major_version + 1;
            auto version_dir = get_version_dir(partition, new_major, 0);
            std::filesystem::create_directories(version_dir);
            
            try {
                auto base_file = version_dir / "base.parquet";
                
                if (has_legacy && incoming_files.empty()) {
                    // Just move legacy base to versioned structure
                    std::filesystem::rename(legacy_base, base_file);
                    LOG("[COLD]   " << table_name << "/" << table.partition_key << "=" << partition_value 
                        << ": migrated legacy base.parquet -> " << format_version(new_major, 0));
                } else if (has_legacy) {
                    // Merge legacy base + incoming into new versioned base
                    std::string file_list = "'" + legacy_base.string() + "'";
                    for (const auto& f : incoming_files) {
                        file_list += ", '" + f.string() + "'";
                    }
                    
                    auto tmp_file = version_dir / ".base_tmp.parquet";
                    std::string sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                                      "TO '" + tmp_file.string() + "' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)";
                    engine_.execute_statement(sql);
                    std::filesystem::rename(tmp_file, base_file);
                    
                    // Remove legacy base (now merged)
                    std::filesystem::remove(legacy_base);
                    
                    // Move incoming to archived
                    auto archived_dir = partition.dir / "archived";
                    std::filesystem::create_directories(archived_dir);
                    for (const auto& f : incoming_files) {
                        std::filesystem::rename(f, archived_dir / f.filename());
                    }
                    
                    LOG("[COLD]   " << table_name << "/" << table.partition_key << "=" << partition_value 
                        << ": merged legacy + " << incoming_files.size() << " files -> " << format_version(new_major, 0));
                } else {
                    // No legacy, just merge incoming files
                    std::string file_list;
                    for (size_t i = 0; i < incoming_files.size(); i++) {
                        if (i > 0) file_list += ", ";
                        file_list += "'" + incoming_files[i].string() + "'";
                    }
                    
                    auto tmp_file = version_dir / ".base_tmp.parquet";
                    std::string sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                                      "TO '" + tmp_file.string() + "' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)";
                    engine_.execute_statement(sql);
                    std::filesystem::rename(tmp_file, base_file);
                    
                    // Move incoming to archived
                    auto archived_dir = partition.dir / "archived";
                    std::filesystem::create_directories(archived_dir);
                    for (const auto& f : incoming_files) {
                        std::filesystem::rename(f, archived_dir / f.filename());
                    }
                    
                    LOG("[COLD]   " << table_name << "/" << table.partition_key << "=" << partition_value 
                        << ": " << incoming_files.size() << " files -> " << format_version(new_major, 0));
                }
                
                // Also migrate legacy delta if exists
                if (std::filesystem::exists(legacy_delta)) {
                    std::filesystem::rename(legacy_delta, version_dir / "delta.parquet");
                }
                
                // Switch to new major version (atomic symlink update)
                switch_to_major(partition, new_major);
                
                int64_t base_size = std::filesystem::file_size(base_file);
                LOG("[COLD]   " << table_name << "/" << table.partition_key << "=" << partition_value 
                    << ": base " << format_bytes(base_size));
            } catch (const std::exception& e) {
                LOG("[COLD]   ERROR creating base for " << table_name << "/" << partition_value << ": " << e.what());
                // Clean up failed version dir
                std::filesystem::remove_all(version_dir);
            }
        }
    }
}

// ============================================================================
// SYNC
// ============================================================================

void CompactorV3::run_sync() {
    int count = ++sync_count_;
    LOG("\n[SYNC-" << count << "] " << now_str() << " Starting..." );
    auto start = std::chrono::steady_clock::now();
    
    int total_files = 0;
    int64_t total_bytes = 0;
    
    for (auto& [table_name, table] : tables_) {
        try {
            auto new_files = get_new_files_from_iceberg(table_name);
            
            if (new_files.empty()) {
                continue;
            }
            
            for (const auto& s3_path : new_files) {
                // Extract partition value from path
                std::string partition_value = "default";
                std::regex partition_regex(table.partition_key + "=([^/]+)");
                std::smatch match;
                if (std::regex_search(s3_path, match, partition_regex)) {
                    partition_value = match[1].str();
                }
                
                // Ensure partition exists
                auto partition_dir = get_partition_dir(table_name, partition_value);
                auto incoming_dir = partition_dir / "incoming";
                auto incoming_deletes_dir = partition_dir / "incoming_deletes";
                std::filesystem::create_directories(incoming_dir);
                std::filesystem::create_directories(incoming_deletes_dir);
                
                if (table.partitions.find(partition_value) == table.partitions.end()) {
                    table.partitions[partition_value] = Partition{
                        .key = table.partition_key,
                        .value = partition_value,
                        .dir = partition_dir
                    };
                }
                
                // Determine if this is a delete file
                bool is_delete_file = s3_path.find("-deletes-") != std::string::npos ||
                                      s3_path.find("delete") != std::string::npos;
                
                // Download file to appropriate directory
                std::string filename = std::filesystem::path(s3_path).filename().string();
                auto local_path = is_delete_file ? (incoming_deletes_dir / filename) : (incoming_dir / filename);
                
                // Skip if already downloaded (from previous run)
                // Check both incoming and archived directories
                auto archived_path = partition_dir / "archived" / filename;
                if (std::filesystem::exists(local_path) || std::filesystem::exists(archived_path)) {
                    table.synced_files.insert(s3_path);
                    continue;
                }
                
                try {
                    auto dl_start = std::chrono::steady_clock::now();
                    download_file(s3_path, local_path);
                    auto dl_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - dl_start).count();
                    
                    int64_t file_size = std::filesystem::file_size(local_path);
                    total_files++;
                    total_bytes += file_size;
                    
                    std::string file_type = is_delete_file ? "delete" : "data";
                    LOG("[SYNC-" << count << "]   " << file_type << " " << table_name << "/" 
                              << table.partition_key << "=" << partition_value << "/" << filename 
                              << " (" << format_bytes(file_size) << ", " << dl_elapsed << "ms)" );
                    
                    // Track as synced
                    table.synced_files.insert(s3_path);
                    
                } catch (const std::exception& e) {
                    LOG("[SYNC-" << count << "]   ERROR: " << filename << ": " << e.what() );
                }
            }
        } catch (const std::exception& e) {
            LOG("[SYNC-" << count << "]   ERROR " << table_name << ": " << e.what() );
        }
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    LOG("[SYNC-" << count << "] " << now_str() << " Complete: " 
              << total_files << " files, " << format_bytes(total_bytes) << " in " << elapsed << "ms" );
}

std::vector<std::string> CompactorV3::get_new_files_from_iceberg(const std::string& table_name) {
    std::vector<std::string> new_files;
    auto& table = tables_[table_name];
    
    auto table_json = iceberg_.load_table(app_config_.iceberg.namespace_name, table_name);
    if (!table_json.contains("metadata")) {
        LOG("[SYNC]   " << table_name << ": no metadata in response");
        return new_files;
    }
    
    auto& metadata = table_json["metadata"];
    
    // Get current snapshot
    int64_t snapshot_id = -1;
    if (metadata.contains("current-snapshot-id") && !metadata["current-snapshot-id"].is_null()) {
        snapshot_id = metadata["current-snapshot-id"].get<int64_t>();
    }
    
    if (snapshot_id < 0) {
        LOG("[SYNC]   " << table_name << ": no snapshot");
        return new_files;
    }
    
    // Skip if already synced this snapshot
    if (snapshot_id == table.last_synced_snapshot) {
        return new_files;
    }
    
    LOG("[SYNC]   " << table_name << ": syncing snapshot " << snapshot_id);
    
    // Find manifest list
    std::string manifest_list_path;
    if (metadata.contains("snapshots")) {
        for (const auto& snap : metadata["snapshots"]) {
            if (snap.value("snapshot-id", (int64_t)0) == snapshot_id) {
                manifest_list_path = snap.value("manifest-list", "");
                break;
            }
        }
    }
    
    if (manifest_list_path.empty()) {
        LOG("[SYNC]   " << table_name << ": no manifest-list path");
        return new_files;
    }
    
    LOG("[SYNC]     manifest-list: " << manifest_list_path);
    
    // Read manifest list
    std::vector<std::string> manifest_paths;
    bool is_avro = manifest_list_path.find(".avro") != std::string::npos;
    std::string read_func = is_avro ? "read_avro" : "read_parquet";
    
    try {
        std::string sql = "SELECT manifest_path FROM " + read_func + "('" + manifest_list_path + "')";
        LOG("[SYNC]     SQL: " << sql);
        auto result = engine_.execute(sql);
        for (const auto& row : result.rows) {
            if (!row.empty() && row[0].is_string()) {
                manifest_paths.push_back(row[0].get<std::string>());
            }
        }
        LOG("[SYNC]     found " << manifest_paths.size() << " manifests");
    } catch (const std::exception& e) {
        LOG("[SYNC]     manifest list read ERROR: " << e.what());
        return new_files;
    }
    
    // Read each manifest to get file paths (data and delete files)
    for (const auto& manifest_path : manifest_paths) {
        bool is_avro_manifest = manifest_path.find(".avro") != std::string::npos;
        std::string func = is_avro_manifest ? "read_avro" : "read_parquet";
        
        try {
            // Get file path from manifest - content is inside data_file struct
            std::string sql = "SELECT data_file.file_path FROM " + func + "('" + manifest_path + "')";
            auto result = engine_.execute(sql);
            
            for (const auto& row : result.rows) {
                if (!row.empty() && row[0].is_string()) {
                    std::string file_path = row[0].get<std::string>();
                    
                    // Skip if already synced
                    if (table.synced_files.find(file_path) == table.synced_files.end()) {
                        new_files.push_back(file_path);
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG("[SYNC]     manifest read ERROR " << manifest_path << ": " << e.what());
            continue;
        }
    }
    
    LOG("[SYNC]     found " << new_files.size() << " new files to sync");
    
    // Update last synced snapshot
    table.last_synced_snapshot = snapshot_id;
    
    return new_files;
}

void CompactorV3::download_file(const std::string& s3_path, const std::filesystem::path& local_path) {
    std::string sql = "COPY (SELECT * FROM read_parquet('" + s3_path + "')) "
                      "TO '" + local_path.string() + "' (FORMAT PARQUET)";
    engine_.execute_statement(sql);
}

// ============================================================================
// MINOR
// ============================================================================

void CompactorV3::run_minor() {
    int count = ++minor_count_;
    LOG("\n[MINOR-" << count << "] " << now_str() << " Starting..." );
    auto start = std::chrono::steady_clock::now();
    
    int partitions_processed = 0;
    int files_merged = 0;
    
    for (auto& [table_name, table] : tables_) {
        for (auto& [partition_value, partition] : table.partitions) {
            auto incoming_dir = partition.dir / "incoming";
            auto incoming_deletes_dir = partition.dir / "incoming_deletes";
            
            // Count incoming data files
            std::vector<std::filesystem::path> incoming_files;
            if (std::filesystem::exists(incoming_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(incoming_dir)) {
                    if (entry.path().extension() == ".parquet") {
                        incoming_files.push_back(entry.path());
                    }
                }
            }
            
            // Count incoming delete files
            std::vector<std::filesystem::path> incoming_delete_files;
            if (std::filesystem::exists(incoming_deletes_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(incoming_deletes_dir)) {
                    if (entry.path().extension() == ".parquet") {
                        incoming_delete_files.push_back(entry.path());
                    }
                }
            }
            
            if (incoming_files.empty() && incoming_delete_files.empty()) {
                continue;
            }
            
            partitions_processed++;
            
            // Create new minor version directory
            int new_minor = partition.minor_version + 1;
            auto new_version_dir = get_version_dir(partition, partition.major_version, new_minor);
            auto current_dir = get_current_dir(partition);
            std::filesystem::create_directories(new_version_dir);
            
            try {
                // Symlink base.parquet from current version (avoid copying large file)
                auto current_base = current_dir / "base.parquet";
                auto new_base = new_version_dir / "base.parquet";
                if (std::filesystem::exists(current_base)) {
                    // Resolve to actual file (may already be a symlink)
                    auto actual_base = std::filesystem::canonical(current_base);
                    // Create relative symlink
                    auto relative_path = std::filesystem::relative(actual_base, new_version_dir);
                    std::filesystem::create_symlink(relative_path, new_base);
                }
                
                // Build list of all files to merge (existing delta + incoming)
                std::vector<std::string> all_files;
                auto current_delta = current_dir / "delta.parquet";
                if (std::filesystem::exists(current_delta)) {
                    all_files.push_back(current_delta.string());
                }
                for (const auto& f : incoming_files) {
                    all_files.push_back(f.string());
                }
                
                auto new_delta = new_version_dir / "delta.parquet";
                auto tmp_file = new_version_dir / ".delta_tmp.parquet";
                
                // Single read_parquet with array - streams without loading all into memory
                std::string file_list;
                for (size_t i = 0; i < all_files.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += "'" + all_files[i] + "'";
                }
                
                std::string sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                                  "TO '" + tmp_file.string() + "' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)";
                
                engine_.execute_statement(sql);
                std::filesystem::rename(tmp_file, new_delta);
                
                // Archive incoming files
                auto archived_dir = partition.dir / "archived";
                std::filesystem::create_directories(archived_dir);
                
                for (const auto& f : incoming_files) {
                    std::filesystem::rename(f, archived_dir / f.filename());
                    files_merged++;
                }
                
                // Handle delete files - copy and merge into new version
                auto current_deletes = current_dir / "deletes.parquet";
                auto new_deletes = new_version_dir / "deletes.parquet";
                
                if (!incoming_delete_files.empty()) {
                    std::vector<std::string> all_delete_files;
                    if (std::filesystem::exists(current_deletes)) {
                        all_delete_files.push_back(current_deletes.string());
                    }
                    for (const auto& f : incoming_delete_files) {
                        all_delete_files.push_back(f.string());
                    }
                    
                    std::string delete_file_list;
                    for (size_t i = 0; i < all_delete_files.size(); i++) {
                        if (i > 0) delete_file_list += ", ";
                        delete_file_list += "'" + all_delete_files[i] + "'";
                    }
                    
                    auto tmp_deletes = new_version_dir / ".deletes_tmp.parquet";
                    std::string delete_sql = "COPY (SELECT * FROM read_parquet([" + delete_file_list + "], union_by_name=true)) "
                                              "TO '" + tmp_deletes.string() + "' (FORMAT PARQUET)";
                    engine_.execute_statement(delete_sql);
                    std::filesystem::rename(tmp_deletes, new_deletes);
                    
                    // Archive delete files
                    auto archived_deletes_dir = partition.dir / "archived_deletes";
                    std::filesystem::create_directories(archived_deletes_dir);
                    for (const auto& f : incoming_delete_files) {
                        std::filesystem::rename(f, archived_deletes_dir / f.filename());
                    }
                } else if (std::filesystem::exists(current_deletes)) {
                    // No new deletes, symlink to existing
                    auto actual_deletes = std::filesystem::canonical(current_deletes);
                    auto relative_path = std::filesystem::relative(actual_deletes, new_version_dir);
                    std::filesystem::create_symlink(relative_path, new_deletes);
                }
                
                // Switch to new minor version (atomic symlink update)
                switch_to_minor(partition, new_minor);
                
                // Get row count
                auto count_result = engine_.execute("SELECT count(*) FROM read_parquet('" + new_delta.string() + "')");
                int64_t rows = count_result.rows[0][0].get<int64_t>();
                int64_t size = std::filesystem::file_size(new_delta);
                
                LOG("[MINOR-" << count << "]   " << table_name << "/" 
                          << table.partition_key << "=" << partition_value 
                          << ": " << format_version(partition.major_version, new_minor) << " - merged " << incoming_files.size() << " files -> " 
                          << rows << " rows (" << format_bytes(size) << ")" );
                
            } catch (const std::exception& e) {
                LOG("[MINOR-" << count << "]   ERROR " << table_name << "/" << partition_value 
                          << ": " << e.what() );
                // Clean up failed version dir
                std::filesystem::remove_all(new_version_dir);
            }
        }
    }
    
    syncs_since_minor_ = 0;
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    LOG("[MINOR-" << count << "] Complete: " << partitions_processed << " partitions, " 
              << files_merged << " files merged in " << elapsed << "ms" );
}

// ============================================================================
// MAJOR
// ============================================================================

void CompactorV3::run_major() {
    int count = ++major_count_;
    LOG("\n[MAJOR-" << count << "] " << now_str() << " Starting..." );
    auto start = std::chrono::steady_clock::now();
    
    int partitions_compacted = 0;
    bool created_new_files = false;
    
    for (auto& [table_name, table] : tables_) {
        for (auto& [partition_value, partition] : table.partitions) {
            auto current_dir = get_current_dir(partition);
            auto current_base = current_dir / "base.parquet";
            auto current_delta = current_dir / "delta.parquet";
            
            if (!std::filesystem::exists(current_delta)) {
                continue;
            }
            
            int64_t delta_size = std::filesystem::file_size(current_delta);
            int64_t base_size = std::filesystem::exists(current_base) ? 
                               std::filesystem::file_size(current_base) : 0;
            
            // Check threshold: delta > 10% of base (or base doesn't exist)
            bool should_compact = (base_size == 0) || 
                                  (static_cast<double>(delta_size) / base_size > config_.major_threshold_ratio);
            
            if (!should_compact) {
                continue;
            }
            
            LOG("[MAJOR-" << count << "]   " << table_name << "/" 
                      << table.partition_key << "=" << partition_value 
                      << ": delta=" << format_bytes(delta_size) 
                      << ", base=" << format_bytes(base_size) << " -> compacting" );
            
            // Create new major version directory
            int new_major = partition.major_version + 1;
            auto new_version_dir = get_version_dir(partition, new_major, 0);
            std::filesystem::create_directories(new_version_dir);
            
            try {
                auto new_base = new_version_dir / "base.parquet";
                auto tmp_base = new_version_dir / ".base_tmp.parquet";
                auto current_deletes = current_dir / "deletes.parquet";
                bool has_deletes = std::filesystem::exists(current_deletes);
                
                // Build source file list
                std::string file_list;
                if (std::filesystem::exists(current_base)) {
                    file_list = "'" + current_base.string() + "', '" + current_delta.string() + "'";
                } else {
                    file_list = "'" + current_delta.string() + "'";
                }
                
                std::string sql;
                if (has_deletes) {
                    // Get primary key for anti-join
                    std::string pk = "user_id";  // default
                    if (table_name == "installations") pk = "iid";
                    else if (table_name == "events") pk = "event_id";
                    
                    // Merge base + delta, excluding deleted records
                    sql = "COPY (SELECT base.* FROM read_parquet([" + file_list + "], union_by_name=true) base "
                          "WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + current_deletes.string() + "') d "
                          "WHERE d." + pk + " = base." + pk + ")) "
                          "TO '" + tmp_base.string() + "' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)";
                } else {
                    sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                          "TO '" + tmp_base.string() + "' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)";
                }
                
                engine_.execute_statement(sql);
                std::filesystem::rename(tmp_base, new_base);
                
                // Note: deletes are now applied, no need to carry forward deletes.parquet
                // It will be recreated if new deletes come in
                
                // Switch to new major version (atomic symlink update)
                switch_to_major(partition, new_major);
                
                // Cleanup all old major versions
                cleanup_old_majors(partition);
                
                int64_t new_size = std::filesystem::file_size(new_base);
                auto count_result = engine_.execute("SELECT count(*) FROM read_parquet('" + new_base.string() + "')");
                int64_t rows = count_result.rows[0][0].get<int64_t>();
                
                LOG("[MAJOR-" << count << "]   " << table_name << "/" 
                          << table.partition_key << "=" << partition_value 
                          << ": " << format_version(new_major, 0) << " - compacted to " << rows << " rows (" << format_bytes(new_size) << ")" );
                
                partitions_compacted++;
                created_new_files = true;
                
            } catch (const std::exception& e) {
                LOG("[MAJOR-" << count << "]   ERROR: " << e.what() );
                // Clean up failed version dir
                std::filesystem::remove_all(new_version_dir);
            }
        }
    }
    
    // Check if RECON should run
    if (created_new_files) {
        majors_with_new_files_++;
        if (majors_with_new_files_ >= config_.recon_after_majors) {
            run_recon();
            majors_with_new_files_ = 0;
        }
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    LOG("[MAJOR-" << count << "] " << now_str() << " Complete: " 
              << partitions_compacted << " partitions compacted in " << elapsed << "ms" );
}

// ============================================================================
// RECON
// ============================================================================

void CompactorV3::run_recon() {
    int count = ++recon_count_;
    LOG("\n[RECON-" << count << "] " << now_str() << " Starting..." );
    auto start = std::chrono::steady_clock::now();
    
    int files_uploaded = 0;
    int files_cleaned = 0;
    
    for (auto& [table_name, table] : tables_) {
        // TODO: Upload base.parquet files to S3
        // TODO: Commit to Iceberg catalog
        // TODO: Clean up archived files
        
        for (auto& [partition_value, partition] : table.partitions) {
            auto archived_dir = partition.dir / "archived";
            
            if (std::filesystem::exists(archived_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(archived_dir)) {
                    std::filesystem::remove(entry.path());
                    files_cleaned++;
                }
            }
        }
        
        LOG("[RECON-" << count << "]   " << table_name << ": cleaned " << files_cleaned << " archived files" );
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    
    LOG("[RECON-" << count << "] " << now_str() << " Complete: " 
              << files_uploaded << " uploaded, " << files_cleaned << " cleaned in " << elapsed << "ms" );
}

// ============================================================================
// QUERY LOGGING
// ============================================================================

void CompactorV3::log_query(const std::string& sql, int64_t ttfb_ms) {
    int count = ++query_count_;
    LOG("[QUERY-" << count << "] " << now_str() << " ttfb=" << ttfb_ms << "ms\n" << sql );
}
    
// ============================================================================
// VIEWS
// ============================================================================

// Helper: detect if we're using versioned (current/) or legacy (flat) structure
std::pair<std::string, std::string> CompactorV3::get_base_delta_patterns(const std::string& table_name) {
    auto table_dir = get_table_dir(table_name);
    
    // Check if versioned structure exists (any partition has current/ symlink)
    bool has_versioned = false;
    if (std::filesystem::exists(table_dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(table_dir)) {
            if (entry.is_directory()) {
                auto current_link = entry.path() / "current";
                if (std::filesystem::exists(current_link)) {
                    has_versioned = true;
                    break;
                }
            }
        }
    }
    
    if (has_versioned) {
        // New versioned structure: */current/base.parquet
        return {
            (table_dir / "*" / "current" / "base.parquet").string(),
            (table_dir / "*" / "current" / "delta.parquet").string()
        };
    } else {
        // Legacy flat structure: */base.parquet
        return {
            (table_dir / "*" / "base.parquet").string(),
            (table_dir / "*" / "delta.parquet").string()
        };
    }
}

void CompactorV3::register_views() {
    switch (mode_) {
        case FreshnessMode::V3_1:
            register_views_v3_1();
            break;
        case FreshnessMode::V3_2:
            register_views_v3_2();
            break;
        case FreshnessMode::V3_3:
        default:
            register_views_v3_3();
            break;
    }
}

// V3.1: Multiple views per table (users_low, users_normal, users_high)
void CompactorV3::register_views_v3_1() {
    for (const auto& [table_name, table] : tables_) {
        auto table_dir = get_table_dir(table_name);
        
        // Use current/ symlink for versioned access
        std::string base_pattern = (table_dir / "*" / "current" / "base.parquet").string();
        std::string delta_pattern = (table_dir / "*" / "current" / "delta.parquet").string();
        std::string incoming_pattern = (table_dir / "*" / "incoming" / "*.parquet").string();
        
        // Check what exists
        bool has_base = false, has_delta = false;
        if (std::filesystem::exists(table_dir)) {
            for (const auto& entry : std::filesystem::recursive_directory_iterator(table_dir)) {
                if (entry.path().filename() == "base.parquet" &&
                    entry.path().parent_path().filename() != "incoming") has_base = true;
                if (entry.path().filename() == "delta.parquet" &&
                    entry.path().parent_path().filename() != "incoming") has_delta = true;
            }
        }
        
        try {
            // _low: base only
            if (has_base) {
                std::string sql = "CREATE OR REPLACE VIEW " + table_name + "_low AS "
                                 "SELECT * FROM read_parquet('" + base_pattern + "', hive_partitioning=true)";
                engine_.execute_statement(sql);
            }
            
            // _normal (and default): base + delta
            std::vector<std::string> normal_patterns;
            if (has_base) normal_patterns.push_back("'" + base_pattern + "'");
            if (has_delta) normal_patterns.push_back("'" + delta_pattern + "'");
            
            if (!normal_patterns.empty()) {
                std::string file_list;
                for (size_t i = 0; i < normal_patterns.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += normal_patterns[i];
                }
                std::string sql = "CREATE OR REPLACE VIEW " + table_name + "_normal AS "
                                 "SELECT * FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true)";
                engine_.execute_statement(sql);
                
                // Default view = normal
                sql = "CREATE OR REPLACE VIEW " + table_name + " AS SELECT * FROM " + table_name + "_normal";
                engine_.execute_statement(sql);
            }
            
            // _high: base + delta + incoming
            std::vector<std::string> high_patterns = normal_patterns;
            high_patterns.push_back("'" + incoming_pattern + "'");
            
            {
                std::string file_list;
                for (size_t i = 0; i < high_patterns.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += high_patterns[i];
                }
                std::string sql = "CREATE OR REPLACE VIEW " + table_name + "_high AS "
                                 "SELECT * FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true)";
                engine_.execute_statement(sql);
            }
            
            LOG("[VIEW v3.1] " << table_name << " -> _low, _normal, _high (using current/)");
        } catch (const std::exception& e) {
            LOG("[VIEW v3.1] ERROR " << table_name << ": " << e.what());
        }
    }
}

// V3.2: Create base views for normal freshness (rewrite_for_freshness adds incoming for high)
void CompactorV3::register_views_v3_2() {
    for (auto& [table_name, table] : tables_) {
        auto table_dir = get_table_dir(table_name);
        auto [base_pattern, delta_pattern] = get_base_delta_patterns(table_name);
        std::string deletes_pattern = (table_dir / "*" / "current" / "deletes.parquet").string();
        
        // Ensure primary keys are set
        if (table.primary_keys.empty()) {
            if (table_name == "users") table.primary_keys = {"user_id"};
            else if (table_name == "installations") table.primary_keys = {"iid"};
            else if (table_name == "events") table.primary_keys = {"event_id"};
            else table.primary_keys = {"id"};
        }
        
        // Check what exists
        std::vector<std::string> patterns;
        bool has_base = false, has_delta = false, has_deletes = false;
        if (std::filesystem::exists(table_dir)) {
            for (const auto& entry : std::filesystem::recursive_directory_iterator(table_dir)) {
                auto parent = entry.path().parent_path().filename().string();
                if (parent == "incoming") continue;
                if (entry.path().filename() == "base.parquet") has_base = true;
                if (entry.path().filename() == "delta.parquet") has_delta = true;
                if (entry.path().filename() == "deletes.parquet") has_deletes = true;
            }
        }
        if (has_base) patterns.push_back("'" + base_pattern + "'");
        if (has_delta) patterns.push_back("'" + delta_pattern + "'");
        
        if (!patterns.empty()) {
            try {
                std::string file_list;
                for (size_t i = 0; i < patterns.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += patterns[i];
                }
                
                std::string sql;
                if (has_deletes) {
                    // Build anti-join condition on primary keys
                    std::string join_cond;
                    for (size_t i = 0; i < table.primary_keys.size(); i++) {
                        if (i > 0) join_cond += " AND ";
                        join_cond += "d." + table.primary_keys[i] + " = base." + table.primary_keys[i];
                    }
                    
                    sql = "CREATE OR REPLACE VIEW " + table_name + " AS "
                          "SELECT base.* FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true) base "
                          "WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + deletes_pattern + "', union_by_name=true) d WHERE " + join_cond + ")";
                } else {
                    sql = "CREATE OR REPLACE VIEW " + table_name + " AS "
                          "SELECT * FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true)";
                }
                
                engine_.execute_statement(sql);
                LOG("[VIEW v3.2] " << table_name << " -> " << base_pattern << (has_deletes ? " (with delete filter)" : ""));
            } catch (const std::exception& e) {
                LOG("[VIEW v3.2] ERROR " << table_name << ": " << e.what());
            }
        }
    }
}

// V3.3: Base view for normal, UNION incoming at query time for high
void CompactorV3::register_views_v3_3() {
    for (auto& [table_name, table] : tables_) {
        auto table_dir = get_table_dir(table_name);
        auto [base_pattern, delta_pattern] = get_base_delta_patterns(table_name);
        std::string deletes_pattern = (table_dir / "*" / "current" / "deletes.parquet").string();
        
        // Ensure primary keys are set
        if (table.primary_keys.empty()) {
            if (table_name == "users") table.primary_keys = {"user_id"};
            else if (table_name == "installations") table.primary_keys = {"iid"};
            else if (table_name == "events") table.primary_keys = {"event_id"};
            else table.primary_keys = {"id"};
        }
        
        // Check what exists
        std::vector<std::string> patterns;
        bool has_base = false, has_delta = false, has_deletes = false;
        if (std::filesystem::exists(table_dir)) {
            for (const auto& entry : std::filesystem::recursive_directory_iterator(table_dir)) {
                auto parent = entry.path().parent_path().filename().string();
                if (parent == "incoming") continue;
                if (entry.path().filename() == "base.parquet") has_base = true;
                if (entry.path().filename() == "delta.parquet") has_delta = true;
                if (entry.path().filename() == "deletes.parquet") has_deletes = true;
            }
        }
        if (has_base) patterns.push_back("'" + base_pattern + "'");
        if (has_delta) patterns.push_back("'" + delta_pattern + "'");
        
        if (!patterns.empty()) {
            try {
                std::string file_list;
                for (size_t i = 0; i < patterns.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += patterns[i];
                }
                
                std::string sql;
                if (has_deletes) {
                    // Build anti-join condition on primary keys
                    std::string join_cond;
                    for (size_t i = 0; i < table.primary_keys.size(); i++) {
                        if (i > 0) join_cond += " AND ";
                        join_cond += "d." + table.primary_keys[i] + " = base." + table.primary_keys[i];
                    }
                    
                    sql = "CREATE OR REPLACE VIEW " + table_name + " AS "
                          "SELECT base.* FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true) base "
                          "WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + deletes_pattern + "', union_by_name=true) d WHERE " + join_cond + ")";
                } else {
                    sql = "CREATE OR REPLACE VIEW " + table_name + " AS "
                          "SELECT * FROM read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true)";
                }
                
                engine_.execute_statement(sql);
                LOG("[VIEW v3.3] " << table_name << " -> " << base_pattern << (has_deletes ? " (with delete filter)" : ""));
            } catch (const std::exception& e) {
                LOG("[VIEW v3.3] ERROR " << table_name << ": " << e.what());
            }
        }
    }
}

// Rewrite query for freshness level (used by v3.1 and v3.2/v3.3)
std::string CompactorV3::rewrite_for_freshness(const std::string& sql, const std::string& freshness) {
    if (mode_ == FreshnessMode::V3_1) {
        // V3.1: Replace table names with suffixed versions
        std::string result = sql;
        std::string suffix = (freshness == "low") ? "_low" : 
                            (freshness == "high") ? "_high" : "_normal";
        
        for (const auto& [table_name, _] : tables_) {
            std::regex table_regex("\\b" + table_name + "\\b(?!_)");
            result = std::regex_replace(result, table_regex, table_name + suffix);
        }
        return result;
    }
    else if (mode_ == FreshnessMode::V3_2) {
        // V3.2: Replace table names with read_parquet calls (using current/ symlink)
        std::string result = sql;
        
        for (const auto& [table_name, _] : tables_) {
            auto table_dir = get_table_dir(table_name);
            std::string base_pattern = (table_dir / "*" / "current" / "base.parquet").string();
            std::string delta_pattern = (table_dir / "*" / "current" / "delta.parquet").string();
            std::string incoming_pattern = (table_dir / "*" / "incoming" / "*.parquet").string();
            
            std::vector<std::string> patterns;
            if (freshness != "low") {
                // normal and high include base + delta
                patterns.push_back("'" + base_pattern + "'");
                patterns.push_back("'" + delta_pattern + "'");
            } else {
                // low = base only
                patterns.push_back("'" + base_pattern + "'");
            }
            if (freshness == "high") {
                patterns.push_back("'" + incoming_pattern + "'");
            }
            
            std::string file_list;
            for (size_t i = 0; i < patterns.size(); i++) {
                if (i > 0) file_list += ", ";
                file_list += patterns[i];
            }
            std::string replacement = "read_parquet([" + file_list + "], hive_partitioning=true, union_by_name=true)";
            
            std::regex table_regex("(FROM|JOIN)\\s+" + table_name + "(\\s|$|,)", std::regex::icase);
            result = std::regex_replace(result, table_regex, "$1 " + replacement + "$2");
        }
        return result;
    }
    else { // V3_3
        // V3.3: For high, add UNION ALL with incoming; otherwise use view as-is
        if (freshness == "high") {
            std::string result = sql;
            for (const auto& [table_name, _] : tables_) {
                auto table_dir = get_table_dir(table_name);
                std::string incoming_pattern = (table_dir / "*" / "incoming" / "*.parquet").string();
                
                // Replace "FROM table" with "(SELECT * FROM table UNION ALL SELECT * FROM read_parquet(...))"
                std::regex table_regex("FROM\\s+" + table_name + "(\\s|$)", std::regex::icase);
                std::string replacement = "FROM (SELECT * FROM " + table_name + 
                    " UNION ALL SELECT * FROM read_parquet('" + incoming_pattern + 
                    "', hive_partitioning=true)) AS " + table_name + "$1";
                result = std::regex_replace(result, table_regex, replacement);
            }
            return result;
        }
        // low and normal use the view directly
        return sql;
    }
}

// ============================================================================
// MANUAL TRIGGERS
// ============================================================================

void CompactorV3::trigger_sync() { run_sync(); }
void CompactorV3::trigger_minor() { run_minor(); }
void CompactorV3::trigger_major() { run_major(); }
void CompactorV3::trigger_recon() { run_recon(); }

} // namespace compactor
