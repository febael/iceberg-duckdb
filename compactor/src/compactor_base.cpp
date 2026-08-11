#include "compactor_base.hpp"
#include <iostream>

namespace compactor {

// ============================================================================
// LOGGING
// ============================================================================

Logger& Logger::instance() {
    static Logger instance;
    return instance;
}

Logger::Logger() {
    log_file_.open("compactor.log", std::ios::app);
}

void Logger::log(const std::string& msg) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    // Console
    std::cout << msg << std::endl;
    
    // File with timestamp
    if (log_file_.is_open()) {
        auto now = std::chrono::system_clock::now();
        auto time = std::chrono::system_clock::to_time_t(now);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()) % 1000;
        log_file_ << std::put_time(std::localtime(&time), "%Y-%m-%d %H:%M:%S")
                  << '.' << std::setfill('0') << std::setw(3) << ms.count()
                  << " " << msg << std::endl;
        log_file_.flush();
    }
}

// ============================================================================
// UTILITIES
// ============================================================================

std::string now_str() {
    auto now = std::chrono::system_clock::now();
    auto time = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()) % 1000;
    
    std::ostringstream ss;
    ss << std::put_time(std::localtime(&time), "%H:%M:%S")
       << '.' << std::setfill('0') << std::setw(3) << ms.count();
    return ss.str();
}

std::string format_bytes(int64_t bytes) {
    const char* units[] = {"B", "KB", "MB", "GB", "TB"};
    int unit = 0;
    double size = static_cast<double>(bytes);
    
    while (size >= 1024 && unit < 4) {
        size /= 1024;
        unit++;
    }
    
    std::ostringstream ss;
    ss << std::fixed << std::setprecision(2) << size << " " << units[unit];
    return ss.str();
}

// ============================================================================
// VERSION MANAGEMENT
// ============================================================================

std::string format_version(int major, int minor) {
    std::ostringstream ss;
    ss << "v" << std::setw(5) << std::setfill('0') << major;
    if (minor == 0) {
        ss << "M";  // Major version: v00001M
    } else {
        ss << "m" << std::setw(3) << std::setfill('0') << minor;  // Minor: v00001m001
    }
    return ss.str();
}

std::pair<int, int> parse_version(const std::string& name) {
    std::regex version_regex("v(\\d{5})(M|m(\\d{3}))");
    std::smatch match;
    if (std::regex_match(name, match, version_regex)) {
        int major = std::stoi(match[1].str());
        int minor = (match[2].str() == "M") ? 0 : std::stoi(match[3].str());
        return {major, minor};
    }
    return {0, 0};
}

// ============================================================================
// PARTITION
// ============================================================================

void init_partition_version(PartitionBase& partition) {
    auto current_link = get_current_dir(partition);
    
    if (std::filesystem::is_symlink(current_link)) {
        auto target = std::filesystem::read_symlink(current_link);
        std::string target_name = target.filename().string();
        auto [major, minor] = parse_version(target_name);
        if (major > 0) {
            partition.major_version = major;
            partition.minor_version = minor;
            return;
        }
    }
    
    // No valid symlink - find highest existing version
    int max_major = 0, max_minor = 0;
    if (std::filesystem::exists(partition.dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(partition.dir)) {
            if (!entry.is_directory()) continue;
            std::string name = entry.path().filename().string();
            auto [major, minor] = parse_version(name);
            if (major > max_major || (major == max_major && minor > max_minor)) {
                max_major = major;
                max_minor = minor;
            }
        }
    }
    partition.major_version = max_major;
    partition.minor_version = max_minor;
}

std::filesystem::path get_version_dir(const PartitionBase& partition, int major, int minor) {
    return partition.dir / format_version(major, minor);
}

std::filesystem::path get_current_dir(const PartitionBase& partition) {
    return partition.dir / "current";
}

void switch_to_major(PartitionBase& partition, int major) {
    auto current_link = get_current_dir(partition);
    auto version_name = format_version(major, 0);
    
    if (std::filesystem::is_symlink(current_link)) {
        std::filesystem::remove(current_link);
    }
    
    std::filesystem::create_directory_symlink(version_name, current_link);
    partition.major_version = major;
    partition.minor_version = 0;
    LOG("[VERSION] " << partition.dir.filename().string() << ": switched to " << version_name);
}

void switch_to_minor(PartitionBase& partition, int minor) {
    auto current_link = get_current_dir(partition);
    auto version_name = format_version(partition.major_version, minor);
    
    if (std::filesystem::is_symlink(current_link)) {
        std::filesystem::remove(current_link);
    }
    
    std::filesystem::create_directory_symlink(version_name, current_link);
    partition.minor_version = minor;
    LOG("[VERSION] " << partition.dir.filename().string() << ": switched to " << version_name);
}

void cleanup_old_majors(PartitionBase& partition) {
    for (const auto& entry : std::filesystem::directory_iterator(partition.dir)) {
        if (!entry.is_directory()) continue;
        std::string name = entry.path().filename().string();
        auto [major, minor] = parse_version(name);
        if (major > 0 && major < partition.major_version) {
            try {
                std::filesystem::remove_all(entry.path());
                LOG("[VERSION] Deleted " << name);
            } catch (...) {}
        }
    }
}

// ============================================================================
// ICEBERG SYNC
// ============================================================================

IcebergSyncResult get_new_files_from_iceberg(
    QueryEngine& engine,
    IcebergClient& iceberg,
    const std::string& namespace_name,
    const std::string& table_name,
    int64_t& last_synced_snapshot,
    const std::set<std::string>& synced_files) {
    
    IcebergSyncResult result;
    
    try {
        auto table_json = iceberg.load_table(namespace_name, table_name);
        if (!table_json.contains("metadata")) {
            LOG("[SYNC]   " << table_name << ": no metadata in response");
            return result;
        }
        
        auto& metadata = table_json["metadata"];
        int64_t snapshot_id = metadata.value("current-snapshot-id", (int64_t)-1);
        
        if (snapshot_id == -1) {
            return result;
        }
        
        if (snapshot_id == last_synced_snapshot) {
            return result;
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
            return result;
        }
        
        LOG("[SYNC]     manifest-list: " << manifest_list_path);
        
        // Read manifest list
        std::vector<std::string> manifest_paths;
        bool is_avro = manifest_list_path.find(".avro") != std::string::npos;
        std::string read_func = is_avro ? "read_avro" : "read_parquet";
        
        try {
            std::string sql = "SELECT manifest_path FROM " + read_func + "('" + manifest_list_path + "')";
            LOG("[SYNC]     SQL: " << sql);
            auto query_result = engine.execute(sql);
            for (const auto& row : query_result.rows) {
                if (!row.empty() && row[0].is_string()) {
                    manifest_paths.push_back(row[0].get<std::string>());
                }
            }
            LOG("[SYNC]     found " << manifest_paths.size() << " manifests");
        } catch (const std::exception& e) {
            LOG("[SYNC]     manifest list read ERROR: " << e.what());
            return result;
        }
        
        // Read each manifest
        for (const auto& manifest_path : manifest_paths) {
            bool is_avro_manifest = manifest_path.find(".avro") != std::string::npos;
            std::string func = is_avro_manifest ? "read_avro" : "read_parquet";
            
            try {
                std::string sql = "SELECT data_file.file_path FROM " + func + "('" + manifest_path + "')";
                auto query_result = engine.execute(sql);
                
                for (const auto& row : query_result.rows) {
                    if (!row.empty() && row[0].is_string()) {
                        std::string file_path = row[0].get<std::string>();
                        
                        if (synced_files.find(file_path) == synced_files.end()) {
                            bool is_delete = file_path.find("delete") != std::string::npos ||
                                           file_path.find("equality") != std::string::npos;
                            if (is_delete) {
                                result.delete_files.push_back(file_path);
                            } else {
                                result.data_files.push_back(file_path);
                            }
                        }
                    }
                }
            } catch (const std::exception& e) {
                LOG("[SYNC]     manifest read ERROR " << manifest_path << ": " << e.what());
                continue;
            }
        }
        
        LOG("[SYNC]     found " << result.data_files.size() << " data files, " 
            << result.delete_files.size() << " delete files");
        
        last_synced_snapshot = snapshot_id;
        
    } catch (const std::exception& e) {
        LOG("[SYNC]   " << table_name << " ERROR: " << e.what());
    }
    
    return result;
}

void download_file(QueryEngine& engine, const std::string& s3_path, const std::filesystem::path& local_path) {
    std::string sql = "COPY (SELECT * FROM read_parquet('" + s3_path + "')) "
                      "TO '" + local_path.string() + "' (FORMAT PARQUET)";
    engine.execute_statement(sql);
}

bool file_exists_locally(
    const std::filesystem::path& partition_dir,
    const std::string& filename,
    bool is_delete_file) {
    
    // Check incoming
    auto incoming = is_delete_file 
        ? partition_dir / "incoming_deletes" / filename
        : partition_dir / "incoming" / filename;
    if (std::filesystem::exists(incoming)) return true;
    
    // Check archived
    auto archived = partition_dir / "archived" / filename;
    if (std::filesystem::exists(archived)) return true;
    
    return false;
}

} // namespace compactor
