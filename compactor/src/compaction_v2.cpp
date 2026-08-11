#include "compaction_v2.hpp"
#include <iostream>
#include <fstream>
#include <set>
#include <regex>

namespace compactor {

CompactorV2::CompactorV2(
    const AppConfig& config,
    QueryEngine& engine,
    IcebergClient& iceberg
) : config_(config), engine_(engine), iceberg_(iceberg) {
    data_dir_ = std::filesystem::path("./data") / config_.iceberg.namespace_name / "data";
    std::filesystem::create_directories(data_dir_);
    
    // Initialize table states with partition keys
    // TODO: Read from Iceberg metadata instead of hardcoding
    tables_["users"] = LocalTableState{.name = "users", .partition_key = "slot_bucket"};
    tables_["events"] = LocalTableState{.name = "events", .partition_key = "evt_day"};
    tables_["installations"] = LocalTableState{.name = "installations", .partition_key = "plt"};
    
    std::cout << "[CompactorV2] Initialized, data_dir=" << data_dir_ << std::endl;
}

CompactorV2::~CompactorV2() {
    stop();
}

void CompactorV2::start() {
    running_ = true;
    
    // Initial sync
    run_sync();
    run_minor_compaction();
    register_query_views();
    
    // Background threads
    sync_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(config_.compaction.poll_interval_secs));
            if (running_) {
                run_sync();
                run_minor_compaction();
            }
        }
    });
    
    major_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(config_.compaction.major_compaction_interval_secs));
            if (running_) {
                run_major_compaction();
            }
        }
    });
}

void CompactorV2::stop() {
    running_ = false;
    if (sync_thread_.joinable()) sync_thread_.join();
    if (minor_thread_.joinable()) minor_thread_.join();
    if (major_thread_.joinable()) major_thread_.join();
}

std::filesystem::path CompactorV2::get_table_dir(const std::string& table) {
    return data_dir_ / table;
}

std::filesystem::path CompactorV2::get_partition_dir(const std::string& table, const std::string& partition_value) {
    auto& state = tables_[table];
    return data_dir_ / table / (state.partition_key + "=" + partition_value);
}

void CompactorV2::ensure_partition_dirs(const std::string& table, const std::string& partition_value) {
    auto partition_dir = get_partition_dir(table, partition_value);
    std::filesystem::create_directories(partition_dir);
    std::filesystem::create_directories(partition_dir.parent_path() / "deletes" / 
                                         (tables_[table].partition_key + "=" + partition_value));
}

// ============================================================================
// SYNC: Download files from S3, organized by partition
// ============================================================================

void CompactorV2::run_sync() {
    auto start = std::chrono::steady_clock::now();
    std::cout << "\n[Sync] Starting..." << std::endl;
    
    for (const auto& table_name : config_.iceberg.tables) {
        sync_table(table_name);
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    std::cout << "[Sync] Complete in " << elapsed << "ms" << std::endl;
}

void CompactorV2::sync_table(const std::string& table_name) {
    std::cout << "[Sync] Table: " << table_name << std::endl;
    
    auto& state = tables_[table_name];
    
    try {
        // Get table metadata from Iceberg
        auto table_json = iceberg_.load_table(config_.iceberg.namespace_name, table_name);
        
        if (!table_json.contains("metadata")) {
            std::cerr << "[Sync]   No metadata" << std::endl;
            return;
        }
        
        auto& metadata = table_json["metadata"];
        std::string location = metadata.value("location", "");
        
        // Get partition spec to find partition key
        if (metadata.contains("partition-specs")) {
            for (const auto& spec : metadata["partition-specs"]) {
                if (spec.contains("fields") && !spec["fields"].empty()) {
                    state.partition_key = spec["fields"][0].value("name", "");
                    break;
                }
            }
        }
        
        // Find current snapshot
        int64_t snapshot_id = -1;
        if (metadata.contains("current-snapshot-id") && !metadata["current-snapshot-id"].is_null()) {
            snapshot_id = metadata["current-snapshot-id"].get<int64_t>();
        }
        
        if (snapshot_id < 0) {
            std::cout << "[Sync]   No snapshot" << std::endl;
            return;
        }
        
        // Skip if already synced this snapshot
        if (snapshot_id == state.iceberg_snapshot_id) {
            std::cout << "[Sync]   Already at snapshot " << snapshot_id << ", skipping" << std::endl;
            return;
        }
        
        std::cout << "[Sync]   Snapshot " << state.iceberg_snapshot_id << " -> " << snapshot_id << std::endl;
        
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
            std::cout << "[Sync]   No manifest list" << std::endl;
            return;
        }
        
        // Parse manifests to find files
        std::map<std::string, std::vector<std::string>> partition_data_files;  // partition_value -> [s3_paths]
        std::map<std::string, std::vector<std::string>> partition_delete_files;
        
        // Read manifest list
        std::vector<std::string> manifest_paths;
        std::map<std::string, int> manifest_content;
        
        bool is_avro = manifest_list_path.find(".avro") != std::string::npos;
        std::string read_func = is_avro ? "read_avro" : "read_parquet";
        
        try {
            std::string sql = "SELECT manifest_path, content FROM " + read_func + "('" + manifest_list_path + "')";
            auto result = engine_.execute(sql);
            for (const auto& row : result.rows) {
                if (row.size() >= 2 && row[0].is_string()) {
                    std::string path = row[0].get<std::string>();
                    int content = row[1].is_number() ? row[1].get<int>() : 0;
                    manifest_paths.push_back(path);
                    manifest_content[path] = content;
                }
            }
        } catch (const std::exception& e) {
            std::cerr << "[Sync]   Manifest list error: " << e.what() << std::endl;
            return;
        }
        
        std::cout << "[Sync]   " << manifest_paths.size() << " manifests" << std::endl;
        
        // Read each manifest
        for (const auto& manifest_path : manifest_paths) {
            int content_type = manifest_content[manifest_path];
            bool is_avro_manifest = manifest_path.find(".avro") != std::string::npos;
            std::string func = is_avro_manifest ? "read_avro" : "read_parquet";
            
            try {
                // Extract file path and partition info
                std::string sql = "SELECT data_file.file_path, data_file.content, "
                                  "data_file.partition FROM " + func + "('" + manifest_path + "')";
                auto result = engine_.execute(sql);
                
                for (const auto& row : result.rows) {
                    if (row.empty() || !row[0].is_string()) continue;
                    
                    std::string file_path = row[0].get<std::string>();
                    int file_content = (row.size() > 1 && row[1].is_number()) ? row[1].get<int>() : content_type;
                    
                    // Extract partition value from file path or partition column
                    std::string partition_value = "default";
                    
                    // Try to extract from path: .../slot_bucket=0/file.parquet
                    std::regex partition_regex(state.partition_key + "=([^/]+)");
                    std::smatch match;
                    if (std::regex_search(file_path, match, partition_regex)) {
                        partition_value = match[1].str();
                    } else if (row.size() > 2 && row[2].is_object()) {
                        // Try partition column in manifest
                        auto part = row[2];
                        if (part.contains(state.partition_key)) {
                            partition_value = std::to_string(part[state.partition_key].get<int64_t>());
                        }
                    }
                    
                    // Classify: 0=data, 1=positional delete, 2=equality delete
                    if (file_content == 0) {
                        partition_data_files[partition_value].push_back(file_path);
                    } else {
                        partition_delete_files[partition_value].push_back(file_path);
                    }
                }
            } catch (const std::exception& e) {
                std::cerr << "[Sync]   Manifest error: " << e.what() << std::endl;
            }
        }
        
        // Download files per partition
        int total_downloaded = 0;
        for (auto& [partition_value, files] : partition_data_files) {
            ensure_partition_dirs(table_name, partition_value);
            auto partition_dir = get_partition_dir(table_name, partition_value);
            
            // Track existing files
            std::set<std::string> existing;
            if (std::filesystem::exists(partition_dir)) {
                for (const auto& entry : std::filesystem::directory_iterator(partition_dir)) {
                    if (entry.path().extension() == ".parquet" && entry.path().filename().string()[0] != '.') {
                        existing.insert(entry.path().filename().string());
                    }
                }
            }
            
            // Download new data files to delta
            std::filesystem::path delta_file = partition_dir / "delta.parquet";
            std::vector<std::string> new_files;
            
            for (const auto& s3_path : files) {
                std::string filename = std::filesystem::path(s3_path).filename().string();
                if (existing.find(filename) == existing.end()) {
                    new_files.push_back(s3_path);
                }
            }
            
            if (!new_files.empty()) {
                std::cout << "[Sync]   " << table_name << "/" << state.partition_key << "=" << partition_value 
                          << ": " << new_files.size() << " new data files" << std::endl;
                
                // For first sync (no delta yet): batch all files into delta
                // For incremental sync: append to staging directory for minor compaction to handle
                
                if (!std::filesystem::exists(delta_file)) {
                    // First sync: create delta from all files
                    try {
                        std::string file_list;
                        for (size_t i = 0; i < new_files.size(); i++) {
                            if (i > 0) file_list += ", ";
                            file_list += "'" + new_files[i] + "'";
                        }
                        
                        std::string sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                                          "TO '" + delta_file.string() + "' (FORMAT PARQUET)";
                        engine_.execute_statement(sql);
                        total_downloaded += new_files.size();
                        std::cout << "[Sync]   " << table_name << "/" << state.partition_key << "=" << partition_value 
                                  << ": created delta with " << new_files.size() << " files" << std::endl;
                    } catch (const std::exception& e) {
                        std::cerr << "[Sync]   Delta create error: " << e.what() << std::endl;
                    }
                } else {
                    // Incremental sync: download to staging directory
                    auto staging_dir = partition_dir / "staging";
                    std::filesystem::create_directories(staging_dir);
                    
                    for (const auto& s3_file : new_files) {
                        try {
                            std::string filename = std::filesystem::path(s3_file).filename().string();
                            std::string local_path = (staging_dir / filename).string();
                            
                            std::string sql = "COPY (SELECT * FROM read_parquet('" + s3_file + "')) "
                                             "TO '" + local_path + "' (FORMAT PARQUET)";
                            engine_.execute_statement(sql);
                            total_downloaded++;
                        } catch (const std::exception& e) {
                            std::cerr << "[Sync]   File download error: " << e.what() << std::endl;
                        }
                    }
                    std::cout << "[Sync]   " << table_name << "/" << state.partition_key << "=" << partition_value 
                              << ": staged " << new_files.size() << " files" << std::endl;
                }
            }
            
            // Update partition state
            if (state.partitions.find(partition_value) == state.partitions.end()) {
                state.partitions[partition_value] = LocalPartition{
                    .partition_key = state.partition_key,
                    .partition_value = partition_value,
                    .local_dir = partition_dir
                };
            }
        }
        
        // Download delete files
        for (auto& [partition_value, files] : partition_delete_files) {
            auto delete_dir = get_table_dir(table_name) / "deletes" / (state.partition_key + "=" + partition_value);
            std::filesystem::create_directories(delete_dir);
            
            std::filesystem::path merged_deletes = delete_dir / "merged.parquet";
            
            // Check what's already merged
            std::set<std::string> existing;
            // For simplicity, we'll re-merge all delete files each time
            // In production, track which files are already merged
            
            if (!files.empty()) {
                std::cout << "[Sync]   " << table_name << "/" << state.partition_key << "=" << partition_value 
                          << ": " << files.size() << " delete files" << std::endl;
                
                try {
                    std::string file_list;
                    for (size_t i = 0; i < files.size(); i++) {
                        if (i > 0) file_list += ", ";
                        file_list += "'" + files[i] + "'";
                    }
                    
                    std::string sql = "COPY (SELECT DISTINCT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                                     "TO '" + merged_deletes.string() + "' (FORMAT PARQUET)";
                    engine_.execute_statement(sql);
                } catch (const std::exception& e) {
                    std::cerr << "[Sync]   Delete merge error: " << e.what() << std::endl;
                }
            }
        }
        
        std::cout << "[Sync]   " << table_name << ": " << total_downloaded << " files downloaded" << std::endl;
        
        // Update snapshot ID after successful sync
        state.iceberg_snapshot_id = snapshot_id;
        
    } catch (const std::exception& e) {
        std::cerr << "[Sync]   Error: " << e.what() << std::endl;
    }
}

// ============================================================================
// MINOR COMPACTION: Materialize .query.parquet per partition
// ============================================================================

void CompactorV2::run_minor_compaction() {
    auto start = std::chrono::steady_clock::now();
    std::cout << "\n[Minor] Starting materialization..." << std::endl;
    
    for (auto& [table_name, state] : tables_) {
        for (auto& [partition_value, partition] : state.partitions) {
            materialize_partition(table_name, partition);
        }
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    std::cout << "[Minor] Complete in " << elapsed << "ms" << std::endl;
}

void CompactorV2::materialize_partition(const std::string& table, LocalPartition& partition) {
    auto partition_dir = partition.local_dir;
    auto base_file = partition_dir / "base.parquet";
    auto delta_file = partition_dir / "delta.parquet";
    auto query_file = partition_dir / ".query.parquet";
    auto staging_dir = partition_dir / "staging";
    
    // First: merge any staging files into delta
    if (std::filesystem::exists(staging_dir) && !std::filesystem::is_empty(staging_dir)) {
        std::vector<std::string> staging_files;
        for (const auto& entry : std::filesystem::directory_iterator(staging_dir)) {
            if (entry.path().extension() == ".parquet") {
                staging_files.push_back(entry.path().string());
            }
        }
        
        if (!staging_files.empty()) {
            try {
                std::string file_list;
                for (size_t i = 0; i < staging_files.size(); i++) {
                    if (i > 0) file_list += ", ";
                    file_list += "'" + staging_files[i] + "'";
                }
                
                std::string tmp = (partition_dir / ".delta_tmp.parquet").string();
                std::string sql;
                
                if (std::filesystem::exists(delta_file)) {
                    sql = "COPY (SELECT * FROM read_parquet('" + delta_file.string() + "') "
                          "UNION ALL SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                          "TO '" + tmp + "' (FORMAT PARQUET)";
                } else {
                    sql = "COPY (SELECT * FROM read_parquet([" + file_list + "], union_by_name=true)) "
                          "TO '" + tmp + "' (FORMAT PARQUET)";
                }
                
                engine_.execute_statement(sql);
                
                if (std::filesystem::exists(delta_file)) {
                    std::filesystem::remove(delta_file);
                }
                std::filesystem::rename(tmp, delta_file);
                
                // Clear staging
                for (const auto& f : staging_files) {
                    std::filesystem::remove(f);
                }
            } catch (const std::exception& e) {
                std::cerr << "[Minor]   Staging merge error: " << e.what() << std::endl;
            }
        }
    }
    
    // Skip if no source files
    if (!std::filesystem::exists(base_file) && !std::filesystem::exists(delta_file)) {
        return;
    }
    
    // Skip if .query.parquet is newer than both sources
    if (std::filesystem::exists(query_file)) {
        auto query_time = std::filesystem::last_write_time(query_file);
        bool needs_update = false;
        
        if (std::filesystem::exists(base_file) && 
            std::filesystem::last_write_time(base_file) > query_time) {
            needs_update = true;
        }
        if (std::filesystem::exists(delta_file) && 
            std::filesystem::last_write_time(delta_file) > query_time) {
            needs_update = true;
        }
        
        if (!needs_update) {
            return; // Already up to date
        }
    }
    
    auto& state = tables_[table];
    auto delete_dir = get_table_dir(table) / "deletes" / (state.partition_key + "=" + partition.partition_value);
    auto merged_deletes = delete_dir / "merged.parquet";
    
    // Build source: base + delta
    std::vector<std::string> sources;
    if (std::filesystem::exists(base_file)) sources.push_back(base_file.string());
    if (std::filesystem::exists(delta_file)) sources.push_back(delta_file.string());
    
    if (sources.empty()) {
        return; // Nothing to materialize
    }
    
    try {
        std::string source_sql;
        if (sources.size() == 1) {
            source_sql = "SELECT * FROM read_parquet('" + sources[0] + "')";
        } else {
            source_sql = "SELECT * FROM read_parquet(['" + sources[0] + "', '" + sources[1] + "'], union_by_name=true)";
        }
        
        std::string sql;
        if (std::filesystem::exists(merged_deletes)) {
            // Apply deletes using anti-join on primary key
            // For users: (user_id, slot_bucket), for installations: (iid, plt)
            std::string pk_cols;
            if (table == "users") {
                pk_cols = "d.user_id = del.user_id AND d.slot_bucket = del.slot_bucket";
            } else if (table == "installations") {
                pk_cols = "d.iid = del.iid AND d.plt = del.plt";
            } else if (table == "events") {
                // Events are append-only, no deletes
                pk_cols = "";
            }
            
            if (!pk_cols.empty()) {
                sql = "COPY (SELECT d.* FROM (" + source_sql + ") d "
                      "WHERE NOT EXISTS (SELECT 1 FROM read_parquet('" + merged_deletes.string() + "') del "
                      "WHERE " + pk_cols + ")) TO '" + query_file.string() + "' (FORMAT PARQUET)";
            } else {
                sql = "COPY (" + source_sql + ") TO '" + query_file.string() + "' (FORMAT PARQUET)";
            }
        } else {
            sql = "COPY (" + source_sql + ") TO '" + query_file.string() + "' (FORMAT PARQUET)";
        }
        
        auto mat_start = std::chrono::steady_clock::now();
        engine_.execute_statement(sql);
        auto mat_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - mat_start).count();
        
        // Update row counts
        auto count_result = engine_.execute("SELECT count(*) FROM read_parquet('" + query_file.string() + "')");
        if (!count_result.rows.empty()) {
            partition.query_rows = count_result.rows[0][0].get<int64_t>();
        }
        
        partition.last_materialized = std::chrono::system_clock::now();
        
        std::cout << "[Minor]   " << table << "/" << state.partition_key << "=" << partition.partition_value 
                  << ": " << partition.query_rows << " rows in " << mat_elapsed << "ms" << std::endl;
                  
    } catch (const std::exception& e) {
        std::cerr << "[Minor]   " << table << "/" << partition.partition_value << " error: " << e.what() << std::endl;
    }
}

// ============================================================================
// MAJOR COMPACTION: Merge delta into base, commit to Iceberg
// ============================================================================

void CompactorV2::run_major_compaction() {
    auto start = std::chrono::steady_clock::now();
    std::cout << "\n[Major] Starting..." << std::endl;
    
    for (auto& [table_name, state] : tables_) {
        for (auto& [partition_value, partition] : state.partitions) {
            compact_partition(table_name, partition);
        }
        // Commit all partitions to Iceberg
        commit_to_iceberg(table_name);
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    std::cout << "[Major] Complete in " << elapsed << "ms" << std::endl;
}

void CompactorV2::compact_partition(const std::string& table, LocalPartition& partition) {
    auto partition_dir = partition.local_dir;
    auto base_file = partition_dir / "base.parquet";
    auto delta_file = partition_dir / "delta.parquet";
    
    if (!std::filesystem::exists(delta_file)) {
        return; // Nothing to merge
    }
    
    try {
        auto new_base = partition_dir / ".base_new.parquet";
        
        std::string sql;
        if (std::filesystem::exists(base_file)) {
            sql = "COPY (SELECT * FROM read_parquet(['" + base_file.string() + "', '" + delta_file.string() + "'], union_by_name=true)) "
                  "TO '" + new_base.string() + "' (FORMAT PARQUET)";
        } else {
            sql = "COPY (SELECT * FROM read_parquet('" + delta_file.string() + "')) "
                  "TO '" + new_base.string() + "' (FORMAT PARQUET)";
        }
        
        engine_.execute_statement(sql);
        
        // Atomic replace
        if (std::filesystem::exists(base_file)) {
            std::filesystem::remove(base_file);
        }
        std::filesystem::rename(new_base, base_file);
        std::filesystem::remove(delta_file);
        
        // Update row count
        auto count_result = engine_.execute("SELECT count(*) FROM read_parquet('" + base_file.string() + "')");
        if (!count_result.rows.empty()) {
            partition.base_rows = count_result.rows[0][0].get<int64_t>();
        }
        partition.delta_rows = 0;
        
        auto& state = tables_[table];
        std::cout << "[Major]   " << table << "/" << state.partition_key << "=" << partition.partition_value 
                  << ": merged to " << partition.base_rows << " rows" << std::endl;
                  
    } catch (const std::exception& e) {
        std::cerr << "[Major]   " << table << "/" << partition.partition_value << " error: " << e.what() << std::endl;
    }
}

void CompactorV2::commit_to_iceberg(const std::string& table) {
    // TODO: Upload merged files to S3 and commit to Iceberg catalog
    std::cout << "[Major]   " << table << ": Iceberg commit (TODO)" << std::endl;
}

// ============================================================================
// QUERY VIEWS: Register DuckDB views for fast queries
// ============================================================================

void CompactorV2::register_query_views() {
    std::cout << "\n[Views] Registering query views..." << std::endl;
    
    for (const auto& [table_name, state] : tables_) {
        auto table_dir = get_table_dir(table_name);
        
        // Pattern: data/{table}/*/.query.parquet (all partitions)
        std::string pattern = (table_dir / "*" / ".query.parquet").string();
        
        // Check if any .query.parquet files exist
        bool has_files = false;
        if (std::filesystem::exists(table_dir)) {
            for (const auto& entry : std::filesystem::recursive_directory_iterator(table_dir)) {
                if (entry.path().filename() == ".query.parquet") {
                    has_files = true;
                    break;
                }
            }
        }
        
        if (!has_files) {
            std::cout << "[Views]   " << table_name << ": no data yet" << std::endl;
            continue;
        }
        
        try {
            std::string sql = "CREATE OR REPLACE VIEW " + table_name + " AS "
                             "SELECT * FROM read_parquet('" + pattern + "', hive_partitioning=true)";
            engine_.execute_statement(sql);
            std::cout << "[Views]   " << table_name << " -> " << pattern << std::endl;
        } catch (const std::exception& e) {
            std::cerr << "[Views]   " << table_name << " error: " << e.what() << std::endl;
        }
    }
}

} // namespace compactor
