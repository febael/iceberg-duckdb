#include "compaction.hpp"
#include <chrono>
#include <iostream>
#include <filesystem>
#include <set>
#include <map>

namespace compactor {

CompactionRunner::CompactionRunner(
    const AppConfig& config,
    QueryEngine& engine,
    IcebergClient& iceberg,
    LocalStorage& storage
) : config_(config), engine_(engine), iceberg_(iceberg), storage_(storage) {}

CompactionRunner::~CompactionRunner() {
    stop();
}

void CompactionRunner::start() {
    running_ = true;
    
    // Initial sync
    poll_loop();
    
    poll_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(
                std::chrono::seconds(config_.compaction.poll_interval_secs)
            );
            if (running_) {
                poll_loop();
            }
        }
    });
    
    minor_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(
                std::chrono::seconds(config_.compaction.minor_compaction_interval_secs)
            );
            if (running_) {
                run_minor_compaction();
            }
        }
    });
    
    major_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(
                std::chrono::seconds(config_.compaction.major_compaction_interval_secs)
            );
            if (running_) {
                run_major_compaction_if_needed();
            }
        }
    });
}

void CompactionRunner::stop() {
    running_ = false;
    
    if (poll_thread_.joinable()) poll_thread_.join();
    if (minor_thread_.joinable()) minor_thread_.join();
    if (major_thread_.joinable()) major_thread_.join();
}

void CompactionRunner::poll_loop() {
    std::cout << "\n[Poll] Checking for new delete files..." << std::endl;
    auto poll_start = std::chrono::steady_clock::now();
    
    try {
        for (const auto& table : config_.iceberg.tables) {
            std::cout << "[Poll] Table: " << table << std::endl;
            auto table_start = std::chrono::steady_clock::now();
            
            // Get table metadata from Iceberg
            auto table_json = iceberg_.load_table(config_.iceberg.namespace_name, table);
            
            if (!table_json.contains("metadata")) {
                std::cerr << "[Poll] No metadata for table " << table << std::endl;
                continue;
            }
            
            auto& metadata = table_json["metadata"];
            std::string location = metadata.value("location", "");
            
            if (location.empty()) {
                std::cerr << "[Poll] No location for table " << table << std::endl;
                continue;
            }
            
            // Create local directories
            std::filesystem::path table_dir = storage_.base_path() / "data" / table;
            std::filesystem::path delete_dir = table_dir / "deletes";
            std::filesystem::create_directories(delete_dir);
            
            // Parse Iceberg manifests to find delete files (much faster than checking each file)
            std::vector<std::string> s3_delete_files;
            std::vector<std::string> positional_deletes;
            std::vector<std::string> equality_deletes;
            int total_data_files = 0;
            
            try {
                // Find current snapshot
                int64_t current_snapshot_id = -1;
                if (metadata.contains("current-snapshot-id") && !metadata["current-snapshot-id"].is_null()) {
                    current_snapshot_id = metadata["current-snapshot-id"].get<int64_t>();
                }
                
                if (current_snapshot_id < 0) {
                    std::cout << "[Poll]   No current snapshot" << std::endl;
                    continue;
                }
                
                // Find the snapshot's manifest list
                std::string manifest_list_path;
                if (metadata.contains("snapshots")) {
                    for (const auto& snap : metadata["snapshots"]) {
                        if (snap.value("snapshot-id", (int64_t)0) == current_snapshot_id) {
                            manifest_list_path = snap.value("manifest-list", "");
                            break;
                        }
                    }
                }
                
                if (manifest_list_path.empty()) {
                    std::cout << "[Poll]   No manifest list found" << std::endl;
                    continue;
                }
                
                std::cout << "[Poll]   Manifest list: " << manifest_list_path << std::endl;
                
                // Read manifest list - check if it's avro or parquet
                bool is_avro_list = manifest_list_path.size() > 5 && 
                                    manifest_list_path.substr(manifest_list_path.size() - 5) == ".avro";
                
                std::vector<std::string> manifest_paths;
                std::map<std::string, int> manifest_content; // 0=data, 1=deletes
                
                auto read_manifest_list = [&](const std::string& sql) -> bool {
                    try {
                        auto manifest_result = engine_.execute(sql);
                        for (const auto& row : manifest_result.rows) {
                            if (row.size() >= 2 && row[0].is_string()) {
                                std::string path = row[0].get<std::string>();
                                int content = row[1].is_number() ? row[1].get<int>() : 0;
                                manifest_paths.push_back(path);
                                manifest_content[path] = content;
                            }
                        }
                        return !manifest_paths.empty();
                    } catch (const std::exception& e) {
                        std::cout << "[Poll]   Manifest list read failed: " << e.what() << std::endl;
                        return false;
                    }
                };
                
                if (is_avro_list) {
                    std::string avro_sql = "SELECT manifest_path, content FROM read_avro('" + manifest_list_path + "')";
                    read_manifest_list(avro_sql);
                } else {
                    std::string parquet_sql = "SELECT manifest_path, content FROM read_parquet('" + manifest_list_path + "', union_by_name=true)";
                    if (!read_manifest_list(parquet_sql)) {
                        std::string avro_sql = "SELECT manifest_path, content FROM read_avro('" + manifest_list_path + "')";
                        read_manifest_list(avro_sql);
                    }
                }
                
                std::cout << "[Poll]   Found " << manifest_paths.size() << " manifests" << std::endl;
                
                // Read each manifest to get file entries
                for (const auto& manifest_path : manifest_paths) {
                    int content_type = manifest_content[manifest_path];
                    bool is_avro = manifest_path.size() > 5 && 
                                   manifest_path.substr(manifest_path.size() - 5) == ".avro";
                    
                    auto read_manifest = [&](const std::string& sql) -> bool {
                        try {
                            auto files_result = engine_.execute(sql);
                            for (const auto& row : files_result.rows) {
                                if (!row.empty() && row[0].is_string()) {
                                    std::string file_path = row[0].get<std::string>();
                                    int file_content = (row.size() > 1 && row[1].is_number()) ? row[1].get<int>() : content_type;
                                    
                                    // content: 0 = data, 1 = positional delete, 2 = equality delete
                                    if (file_content == 0) {
                                        total_data_files++;
                                    } else if (file_content == 1) {
                                        positional_deletes.push_back(file_path);
                                        s3_delete_files.push_back(file_path);
                                    } else if (file_content == 2) {
                                        equality_deletes.push_back(file_path);
                                        s3_delete_files.push_back(file_path);
                                    }
                                }
                            }
                            return true;
                        } catch (const std::exception& e) {
                            std::cout << "[Poll]   Manifest read failed: " << e.what() << std::endl;
                            return false;
                        }
                    };
                    
                    if (is_avro) {
                        // Avro file - read directly with avro reader
                        std::string avro_sql = "SELECT data_file.file_path, data_file.content FROM read_avro('" + manifest_path + "')";
                        read_manifest(avro_sql);
                    } else {
                        // Try parquet first, then avro
                        std::string parquet_sql = "SELECT data_file.file_path, data_file.content FROM read_parquet('" + manifest_path + "', union_by_name=true)";
                        if (!read_manifest(parquet_sql)) {
                            std::string avro_sql = "SELECT data_file.file_path, data_file.content FROM read_avro('" + manifest_path + "')";
                            read_manifest(avro_sql);
                        }
                    }
                }
                
                // If manifest parsing failed or yielded nothing, fall back to schema detection
                if (s3_delete_files.empty() && manifest_paths.empty()) {
                    std::cout << "[Poll]   Manifest parsing failed, falling back to schema detection..." << std::endl;
                    
                    std::string all_pattern = location + "/data/**/*.parquet";
                    std::string sql = "SELECT file FROM glob('" + all_pattern + "')";
                    auto result = engine_.execute(sql);
                    
                    for (const auto& row : result.rows) {
                        if (!row.empty() && row[0].is_string()) {
                            std::string file = row[0].get<std::string>();
                            total_data_files++;
                            
                            try {
                                std::string schema_sql = "SELECT * FROM read_parquet('" + file + "') LIMIT 0";
                                auto schema_result = engine_.execute(schema_sql);
                                
                                bool has_file_path = false;
                                bool has_pos = false;
                                int col_count = schema_result.column_names.size();
                                
                                for (const auto& col : schema_result.column_names) {
                                    if (col == "file_path") has_file_path = true;
                                    if (col == "pos") has_pos = true;
                                }
                                
                                if (has_file_path && has_pos && col_count == 2) {
                                    positional_deletes.push_back(file);
                                    s3_delete_files.push_back(file);
                                    total_data_files--;
                                } else if (col_count <= 3 && col_count > 0) {
                                    equality_deletes.push_back(file);
                                    s3_delete_files.push_back(file);
                                    total_data_files--;
                                }
                            } catch (...) {}
                        }
                    }
                }
                
                std::cout << "[Poll]   Data files: " << total_data_files 
                          << ", positional deletes: " << positional_deletes.size()
                          << ", equality deletes: " << equality_deletes.size() << std::endl;
                
            } catch (const std::exception& e) {
                std::cerr << "[Poll]   Error parsing manifests: " << e.what() << std::endl;
            }
            
            if (s3_delete_files.empty()) {
                auto table_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - table_start).count();
                std::cout << "[Poll]   No delete files found (" << table_elapsed << "ms)" << std::endl;
                continue;
            }
            
            std::cout << "[Poll]   Found " << s3_delete_files.size() << " delete files in S3" << std::endl;
            
            // Download new delete files
            int downloaded = 0;
            int equality_count = 0;
            int positional_count = 0;
            
            for (const auto& s3_file : s3_delete_files) {
                std::string filename = std::filesystem::path(s3_file).filename().string();
                std::string local_path = (delete_dir / filename).string();
                
                // Skip if already downloaded (check both active and archived)
                std::filesystem::path archived_path = delete_dir / "archived" / filename;
                if (std::filesystem::exists(local_path) || std::filesystem::exists(archived_path)) {
                    // Count but don't re-download
                    std::string check_path = std::filesystem::exists(local_path) ? local_path : archived_path.string();
                    try {
                        std::string sql = "SELECT * FROM read_parquet('" + check_path + "') LIMIT 1";
                        auto result = engine_.execute(sql);
                        bool has_file_path = false;
                        bool has_pos = false;
                        for (const auto& col : result.column_names) {
                            if (col == "file_path") has_file_path = true;
                            if (col == "pos") has_pos = true;
                        }
                        if (has_file_path && has_pos) {
                            positional_count++;
                        } else {
                            equality_count++;
                        }
                    } catch (...) {}
                    continue;
                }
                
                // Download via DuckDB COPY
                std::cout << "[Poll]   Downloading: " << filename << std::endl;
                try {
                    std::string copy_sql = "COPY (SELECT * FROM read_parquet('" + s3_file + "')) TO '" + local_path + "' (FORMAT PARQUET)";
                    engine_.execute_statement(copy_sql);
                    downloaded++;
                    
                    // Classify the downloaded file
                    std::string sql = "SELECT * FROM read_parquet('" + local_path + "') LIMIT 1";
                    auto result = engine_.execute(sql);
                    bool has_file_path = false;
                    bool has_pos = false;
                    for (const auto& col : result.column_names) {
                        if (col == "file_path") has_file_path = true;
                        if (col == "pos") has_pos = true;
                    }
                    
                    if (has_file_path && has_pos) {
                        positional_count++;
                        std::cout << "[Poll]     -> Positional delete" << std::endl;
                    } else {
                        equality_count++;
                        std::cout << "[Poll]     -> Equality delete (columns: ";
                        for (const auto& col : result.column_names) {
                            std::cout << col << " ";
                        }
                        std::cout << ")" << std::endl;
                    }
                } catch (const std::exception& e) {
                    std::cerr << "[Poll]   Error downloading " << filename << ": " << e.what() << std::endl;
                }
            }
            
            std::cout << "[Poll]   Summary: " << downloaded << " new files downloaded" << std::endl;
            std::cout << "[Poll]   Total: " << equality_count << " equality, " << positional_count << " positional" << std::endl;
            
            auto table_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - table_start).count();
            std::cout << "[Poll]   Table completed in " << table_elapsed << "ms" << std::endl;
            
            // Register separate views for positional and equality deletes
            std::string del_pattern = (delete_dir / "*.parquet").string();
            
            // Positional deletes view (file_path, pos)
            try {
                std::string pos_sql = "CREATE OR REPLACE VIEW " + table + "_pos_deletes AS "
                                     "SELECT file_path, pos FROM read_parquet('" + del_pattern + "', union_by_name=true) "
                                     "WHERE file_path IS NOT NULL AND pos IS NOT NULL";
                engine_.execute_statement(pos_sql);
            } catch (...) {}
            
            // Equality deletes view (primary key columns only)
            try {
                // Read one file to get column names (excluding file_path/pos)
                std::string eq_sql = "CREATE OR REPLACE VIEW " + table + "_eq_deletes AS "
                                    "SELECT * EXCLUDE (file_path, pos) FROM read_parquet('" + del_pattern + "', union_by_name=true) "
                                    "WHERE file_path IS NULL";
                engine_.execute_statement(eq_sql);
            } catch (...) {}
            
            // Combined deletes view (backwards compatibility)
            try {
                std::string view_sql = "CREATE OR REPLACE VIEW " + table + "_deletes AS SELECT * FROM read_parquet('" + del_pattern + "', union_by_name=true)";
                engine_.execute_statement(view_sql);
            } catch (...) {
                // View creation might fail if no files
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "[Poll] Error: " << e.what() << std::endl;
    }
    
    auto poll_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - poll_start).count();
    std::cout << "[Poll] Complete in " << poll_elapsed << "ms" << std::endl;
}

void CompactionRunner::run_minor_compaction() {
    std::cout << "\n[Minor Compaction] Starting..." << std::endl;
    auto start_time = std::chrono::steady_clock::now();
    
    int files_processed = 0;
    int files_merged = 0;
    int conversions = 0;
    
    try {
        for (const auto& table : config_.iceberg.tables) {
            std::filesystem::path table_dir = storage_.base_path() / "data" / table;
            std::filesystem::path delete_dir = table_dir / "deletes";
            
            if (!std::filesystem::exists(delete_dir)) continue;
            
            // List all delete files
            std::vector<std::string> equality_files;
            std::vector<std::string> positional_files;
            
            for (const auto& entry : std::filesystem::directory_iterator(delete_dir)) {
                if (entry.path().extension() == ".parquet") {
                    // Determine type by reading schema
                    try {
                        std::string sql = "SELECT * FROM read_parquet('" + entry.path().string() + "') LIMIT 1";
                        auto result = engine_.execute(sql);
                        
                        bool has_file_path = false;
                        bool has_pos = false;
                        for (const auto& col : result.column_names) {
                            if (col == "file_path") has_file_path = true;
                            if (col == "pos") has_pos = true;
                        }
                        
                        if (has_file_path && has_pos) {
                            positional_files.push_back(entry.path().string());
                        } else {
                            equality_files.push_back(entry.path().string());
                        }
                        files_processed++;
                    } catch (...) {}
                }
            }
            
            std::cout << "[Minor] Table " << table << ": " 
                      << equality_files.size() << " equality, "
                      << positional_files.size() << " positional files" << std::endl;
            
            // Convert equality deletes to positional
            for (const auto& eq_file : equality_files) {
                convert_equality_to_positional(eq_file);
                conversions++;
            }
            
            // Merge positional delete files if more than 1
            if (positional_files.size() >= 2) {
                std::cout << "[Minor] Merging " << positional_files.size() 
                          << " positional delete files..." << std::endl;
                
                // Use glob pattern instead of massive UNION ALL
                std::string del_pattern = (delete_dir / "*.parquet").string();
                
                // Count before
                std::string count_sql = "SELECT count(*) FROM ("
                                       "SELECT file_path, pos FROM read_parquet('" + del_pattern + "', union_by_name=true) "
                                       "WHERE file_path IS NOT NULL AND pos IS NOT NULL)";
                
                // Write merged file with deduplication
                std::string merged_path = (delete_dir / ("merged_pos_" + 
                    std::to_string(std::chrono::system_clock::now().time_since_epoch().count()) + 
                    ".parquet")).string();
                
                std::string write_sql = "COPY ("
                                       "SELECT DISTINCT file_path, pos FROM read_parquet('" + del_pattern + "', union_by_name=true) "
                                       "WHERE file_path IS NOT NULL AND pos IS NOT NULL "
                                       "ORDER BY file_path, pos"
                                       ") TO '" + merged_path + "' (FORMAT PARQUET)";
                
                try {
                    auto count_result = engine_.execute(count_sql);
                    int64_t total_rows = count_result.rows[0][0].get<int64_t>();
                    
                    engine_.execute_statement(write_sql);
                    
                    // Count after (deduplicated)
                    std::string count_after_sql = "SELECT count(*) FROM read_parquet('" + merged_path + "')";
                    auto after_result = engine_.execute(count_after_sql);
                    int64_t merged_rows = after_result.rows[0][0].get<int64_t>();
                    
                    int64_t deduped = total_rows - merged_rows;
                    
                    std::cout << "[Minor] MERGED " << positional_files.size() << " files -> 1 file" << std::endl;
                    std::cout << "[Minor]   Before: " << total_rows << " delete positions" << std::endl;
                    std::cout << "[Minor]   After:  " << merged_rows << " delete positions" << std::endl;
                    if (deduped > 0) {
                        std::cout << "[Minor]   Deduplicated: " << deduped << " duplicate positions" << std::endl;
                    }
                    
                    // Move old files to archive (don't delete - we need them for "already downloaded" check)
                    std::filesystem::path archive_dir = delete_dir / "archived";
                    std::filesystem::create_directories(archive_dir);
                    
                    int archived = 0;
                    std::vector<std::string> source_s3_paths;
                    for (const auto& old_file : positional_files) {
                        std::filesystem::path old_path(old_file);
                        // Don't archive the merged file we just created
                        if (old_path.filename().string().find("merged_") == 0) continue;
                        
                        std::filesystem::path archive_path = archive_dir / old_path.filename();
                        try {
                            std::filesystem::rename(old_path, archive_path);
                            archived++;
                            // Track the S3 path for this file (we need to get it from Iceberg)
                            // For now, we'll need to look it up from the manifest
                        } catch (const std::exception& e) {
                            std::cerr << "[Minor]   Failed to archive " << old_path.filename() << ": " << e.what() << std::endl;
                        }
                    }
                    std::cout << "[Minor]   Archived " << archived << " old files" << std::endl;
                    
                    files_merged = positional_files.size();
                    
                    // Build CompactionResult and commit to Iceberg
                    CompactionResult result;
                    result.table_name = table;
                    result.merged_file_path = merged_path;
                    result.rows_before = total_rows;
                    result.rows_after = merged_rows;
                    result.success = true;
                    
                    // Get S3 paths for source files from table metadata
                    try {
                        auto table_json = iceberg_.load_table(config_.iceberg.namespace_name, table);
                        if (table_json.contains("metadata")) {
                            auto& metadata = table_json["metadata"];
                            std::string location = metadata.value("location", "");
                            if (!location.empty()) {
                                // Build S3 paths from filenames
                                for (const auto& old_file : positional_files) {
                                    std::filesystem::path old_path(old_file);
                                    if (old_path.filename().string().find("merged_") == 0) continue;
                                    std::string s3_path = location + "/data/" + old_path.filename().string();
                                    result.source_files.push_back(s3_path);
                                }
                            }
                        }
                    } catch (const std::exception& e) {
                        std::cerr << "[Minor] Failed to get S3 paths: " << e.what() << std::endl;
                    }
                    
                    // Commit to Iceberg
                    if (!result.source_files.empty()) {
                        std::cout << "[Minor] Committing to Iceberg..." << std::endl;
                        if (commit_compaction_to_iceberg(result)) {
                            std::cout << "[Minor] Iceberg commit successful" << std::endl;
                        } else {
                            std::cout << "[Minor] Iceberg commit failed - will retry next cycle" << std::endl;
                        }
                    } else {
                        std::cout << "[Minor] Skipping Iceberg commit - no S3 paths resolved" << std::endl;
                    }
                    
                } catch (const std::exception& e) {
                    std::cerr << "[Minor] Merge error: " << e.what() << std::endl;
                }
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "[Minor] Error: " << e.what() << std::endl;
    }
    
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_time).count();
    
    std::cout << "[Minor Compaction] Complete in " << elapsed << "ms" << std::endl;
    std::cout << "[Minor]   Files processed: " << files_processed << std::endl;
    std::cout << "[Minor]   Conversions (eq->pos): " << conversions << std::endl;
    std::cout << "[Minor]   Files merged: " << files_merged << std::endl;
}

void CompactionRunner::run_major_compaction_if_needed() {
    std::cout << "\n[Major Compaction] Checking thresholds..." << std::endl;
    
    try {
        for (const auto& table : config_.iceberg.tables) {
            std::filesystem::path table_dir = storage_.base_path() / "data" / table;
            std::filesystem::path delete_dir = table_dir / "deletes";
            
            if (!std::filesystem::exists(table_dir)) continue;
            
            // Count data rows
            int64_t data_rows = 0;
            int64_t delete_rows = 0;
            
            try {
                std::string data_pattern = (table_dir / "*.parquet").string();
                std::string sql = "SELECT count(*) FROM read_parquet('" + data_pattern + "')";
                auto result = engine_.execute(sql);
                if (!result.rows.empty()) {
                    data_rows = result.rows[0][0].get<int64_t>();
                }
            } catch (...) {}
            
            try {
                if (std::filesystem::exists(delete_dir)) {
                    std::string del_pattern = (delete_dir / "*.parquet").string();
                    std::string sql = "SELECT count(*) FROM read_parquet('" + del_pattern + "')";
                    auto result = engine_.execute(sql);
                    if (!result.rows.empty()) {
                        delete_rows = result.rows[0][0].get<int64_t>();
                    }
                }
            } catch (...) {}
            
            if (data_rows == 0) continue;
            
            double delete_ratio = static_cast<double>(delete_rows) / data_rows;
            
            std::cout << "[Major] Table " << table << ": " 
                      << delete_rows << "/" << data_rows 
                      << " = " << std::fixed << std::setprecision(1) << (delete_ratio * 100) << "% deleted" << std::endl;
            
            if (delete_ratio >= config_.compaction.delete_threshold_ratio) {
                std::cout << "[Major] THRESHOLD EXCEEDED (" 
                          << (config_.compaction.delete_threshold_ratio * 100) 
                          << "%)! Major compaction needed." << std::endl;
                
                // TODO: Implement actual major compaction
                // 1. Read data files
                // 2. Apply delete predicates (filter out deleted rows)
                // 3. Write new compacted data files
                // 4. Update Iceberg catalog metadata
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "[Major] Error: " << e.what() << std::endl;
    }
}

void CompactionRunner::convert_equality_to_positional(const std::string& delete_file) {
    std::cout << "[Convert] Processing equality delete: " << std::filesystem::path(delete_file).filename().string() << std::endl;
    auto start_time = std::chrono::steady_clock::now();
    
    try {
        // Read the equality delete file
        std::string sql = "SELECT * FROM read_parquet('" + delete_file + "')";
        auto result = engine_.execute(sql);
        
        if (result.column_names.empty() || result.rows.empty()) {
            std::cout << "[Convert]   Empty delete file, skipping" << std::endl;
            return;
        }
        
        std::cout << "[Convert]   Columns: ";
        for (const auto& col : result.column_names) {
            std::cout << col << " ";
        }
        std::cout << std::endl;
        std::cout << "[Convert]   Rows to delete: " << result.rows.size() << std::endl;
        
        // To convert to positional:
        // 1. For each equality delete row, scan data files to find matching rows
        // 2. Record (file_path, row_position) for each match
        // 3. Write as positional delete file
        
        // Get table name from path
        std::filesystem::path p(delete_file);
        std::string table_name;
        for (auto it = p.begin(); it != p.end(); ++it) {
            if (*it == "deletes" && it != p.begin()) {
                --it;
                table_name = it->string();
                break;
            }
        }
        
        if (table_name.empty()) {
            std::cout << "[Convert]   Cannot determine table name, skipping" << std::endl;
            return;
        }
        
        // Build WHERE clause for equality match
        std::string where_clause;
        for (size_t i = 0; i < result.column_names.size(); i++) {
            // This would need to handle all rows in the delete file
            // For now, just log what we would do
        }
        
        std::cout << "[Convert]   Would scan table '" << table_name << "' for matching rows" << std::endl;
        std::cout << "[Convert]   Would produce positional deletes (file_path, pos)" << std::endl;
        
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start_time).count();
        std::cout << "[Convert]   Analysis complete in " << elapsed << "ms" << std::endl;
        
    } catch (const std::exception& e) {
        std::cerr << "[Convert] Error: " << e.what() << std::endl;
    }
}

// ========== Iceberg Commit Operations ==========

bool CompactionRunner::upload_to_iceberg(const std::string& table, const std::string& local_file, std::string& s3_path) {
    // Upload merged file to S3 in the table's data directory
    // 
    // The S3 path should follow Iceberg conventions:
    //   s3://bucket/namespace/table/data/merged-<uuid>.parquet
    //
    // TODO: Implement using DuckDB COPY or AWS SDK
    
    try {
        auto table_json = iceberg_.load_table(config_.iceberg.namespace_name, table);
        if (!table_json.contains("metadata") || !table_json["metadata"].contains("location")) {
            std::cerr << "[Upload] Cannot get table location" << std::endl;
            return false;
        }
        
        std::string location = table_json["metadata"]["location"].get<std::string>();
        std::string filename = std::filesystem::path(local_file).filename().string();
        s3_path = location + "/data/" + filename;
        
        std::cout << "[Upload] Uploading " << filename << " to " << s3_path << std::endl;
        
        // Use DuckDB to copy local file to S3
        std::string copy_sql = "COPY (SELECT * FROM read_parquet('" + local_file + "')) "
                              "TO '" + s3_path + "' (FORMAT PARQUET)";
        engine_.execute_statement(copy_sql);
        
        std::cout << "[Upload] Success" << std::endl;
        return true;
        
    } catch (const std::exception& e) {
        std::cerr << "[Upload] Failed: " << e.what() << std::endl;
        return false;
    }
}

bool CompactionRunner::commit_compaction_to_iceberg(const CompactionResult& result) {
    // Commit the compaction to Iceberg catalog using REST API
    
    std::cout << "[Commit] Committing compaction for table: " << result.table_name << std::endl;
    std::cout << "[Commit]   Merged file: " << result.merged_file_path << std::endl;
    std::cout << "[Commit]   Source files: " << result.source_files.size() << std::endl;
    std::cout << "[Commit]   Rows: " << result.rows_before << " -> " << result.rows_after << std::endl;
    
    // Step 1: Upload merged file to S3
    std::string s3_merged_path;
    if (!upload_to_iceberg(result.table_name, result.merged_file_path, s3_merged_path)) {
        return false;
    }
    
    // Step 2: Get file size
    int64_t file_size = 0;
    try {
        file_size = std::filesystem::file_size(result.merged_file_path);
    } catch (...) {}
    
    // Step 3: Build delete file info
    DeleteFileInfo added_file;
    added_file.file_path = s3_merged_path;
    added_file.content = "POSITION_DELETES";  // We only merge positional deletes for now
    added_file.record_count = result.rows_after;
    added_file.file_size_bytes = file_size;
    added_file.spec_id = 0;
    
    // Step 4: Commit to Iceberg
    bool success = iceberg_.commit_rewrite_delete_files(
        config_.iceberg.namespace_name,
        result.table_name,
        {added_file},
        result.source_files
    );
    
    if (success) {
        std::cout << "[Commit] SUCCESS - Iceberg catalog updated" << std::endl;
        // Clean up archived files
        cleanup_archived_files(result.table_name);
    } else {
        std::cout << "[Commit] FAILED - Iceberg commit rejected" << std::endl;
    }
    
    return success;
}

void CompactionRunner::cleanup_archived_files(const std::string& table) {
    // Clean up archived files after successful Iceberg commit
    //
    // This should only be called after commit_compaction_to_iceberg() returns true,
    // meaning Iceberg has acknowledged the new snapshot with the merged file
    // and removed references to the old files.
    
    std::filesystem::path archive_dir = storage_.base_path() / "data" / table / "deletes" / "archived";
    
    if (!std::filesystem::exists(archive_dir)) {
        return;
    }
    
    int deleted = 0;
    try {
        for (const auto& entry : std::filesystem::directory_iterator(archive_dir)) {
            if (entry.path().extension() == ".parquet") {
                std::filesystem::remove(entry.path());
                deleted++;
            }
        }
        
        if (deleted > 0) {
            std::cout << "[Cleanup] Deleted " << deleted << " archived files for " << table << std::endl;
        }
        
        // Remove empty archive directory
        if (std::filesystem::is_empty(archive_dir)) {
            std::filesystem::remove(archive_dir);
        }
        
    } catch (const std::exception& e) {
        std::cerr << "[Cleanup] Error: " << e.what() << std::endl;
    }
}

} // namespace compactor
