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
#include <shared_mutex>
#include <fstream>
#include <sstream>
#include <iomanip>
#include <regex>
#include "config.hpp"
#include "query_engine.hpp"
#include "iceberg_client.hpp"

namespace compactor {

// ============================================================================
// LOGGING
// ============================================================================

class Logger {
public:
    static Logger& instance();
    void log(const std::string& msg);
    
private:
    Logger();
    std::ofstream log_file_;
    std::mutex mutex_;
};

#define LOG(x) do { std::ostringstream _ss; _ss << x; ::compactor::Logger::instance().log(_ss.str()); } while(0)

// ============================================================================
// UTILITIES
// ============================================================================

// Current time as HH:MM:SS.mmm
std::string now_str();

// Format bytes as "1.23 GB"
std::string format_bytes(int64_t bytes);

// ============================================================================
// VERSION MANAGEMENT
// ============================================================================

// Format version string: v00001M (major) or v00001m001 (minor)
std::string format_version(int major, int minor);

// Parse version from directory name, returns {major, minor}
std::pair<int, int> parse_version(const std::string& name);

// ============================================================================
// PARTITION (shared between V3/V4)
// ============================================================================

struct PartitionBase {
    std::string partition_value;
    std::filesystem::path dir;
    int major_version = 1;
    int minor_version = 0;
};

// Initialize partition version from existing directories
void init_partition_version(PartitionBase& partition);

// Get version directory path
std::filesystem::path get_version_dir(const PartitionBase& partition, int major, int minor);

// Get current symlink path
std::filesystem::path get_current_dir(const PartitionBase& partition);

// Switch symlink to major/minor version
void switch_to_major(PartitionBase& partition, int major);
void switch_to_minor(PartitionBase& partition, int minor);

// Delete old major version directories
void cleanup_old_majors(PartitionBase& partition);

// ============================================================================
// TABLE STATE (shared between V3/V4)
// ============================================================================

struct TableBase {
    std::string name;
    std::string partition_key;
    int64_t last_synced_snapshot = -1;
    std::set<std::string> synced_files;  // S3 paths already downloaded
};

// ============================================================================
// ICEBERG SYNC
// ============================================================================

struct IcebergSyncResult {
    std::vector<std::string> data_files;
    std::vector<std::string> delete_files;
};

// Get new files from Iceberg metadata
// Returns files not in synced_files set
IcebergSyncResult get_new_files_from_iceberg(
    QueryEngine& engine,
    IcebergClient& iceberg,
    const std::string& namespace_name,
    const std::string& table_name,
    int64_t& last_synced_snapshot,
    const std::set<std::string>& synced_files);

// Download file from S3 to local path
void download_file(QueryEngine& engine, const std::string& s3_path, const std::filesystem::path& local_path);

// Check if file already exists locally (incoming or archived)
bool file_exists_locally(
    const std::filesystem::path& partition_dir,
    const std::string& filename,
    bool is_delete_file);

} // namespace compactor
