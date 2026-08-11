#include <iostream>
#include <string>
#include <csignal>
#include <atomic>
#include <thread>
#include <chrono>
#include <filesystem>

#include "config.hpp"
#include "query_engine.hpp"
#include "api_server.hpp"
#include "flight_server.hpp"
#include "iceberg_client.hpp"
#include "storage.hpp"
#include "compactor_v3.hpp"
#include "compactor_v4.hpp"

static compactor::ApiServer* g_server = nullptr;
static compactor::FlightServer* g_flight_server = nullptr;

void signal_handler(int signal) {
    std::cout << "\nShutdown signal received" << std::endl;
    if (g_flight_server) {
        g_flight_server->stop();
    }
    if (g_server) {
        g_server->stop();
    }
    exit(0);
}

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  -a, --app-key KEY     App key to manage (required)\n"
              << "  -c, --config FILE     Config file path (default: config.json)\n"
              << "  -p, --port PORT       HTTP server port (default: 8080)\n"
              << "  --flight-port PORT    Flight/gRPC server port (default: 8815)\n"
              << "  --skip-sync           Skip Iceberg sync (test mode)\n"
              << "  -v, --version VER     Compactor version: 3.1, 3.2, 3.3, 4 (default: 4)\n"
              << "                        3.x = Views over parquet files\n"
              << "                        4   = DuckDB tables (faster, consistent row counts)\n"
              << "  -h, --help            Show this help\n";
}

// List files from S3 using DuckDB's glob
std::vector<std::string> list_s3_files(compactor::QueryEngine& engine, const std::string& s3_pattern) {
    std::vector<std::string> files;
    try {
        std::string sql = "SELECT file FROM glob('" + s3_pattern + "')";
        auto result = engine.execute(sql);
        for (const auto& row : result.rows) {
            if (!row.empty() && row[0].is_string()) {
                files.push_back(row[0].get<std::string>());
            }
        }
    } catch (...) {
        // Ignore errors
    }
    return files;
}

int main(int argc, char* argv[]) {
    std::string app_key;
    std::string config_path = "config.json";
    int port = -1;  // -1 means use config
    int flight_port = -1;
    bool skip_sync = false;
    std::string version = "4";  // default to V4
    
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "-h" || arg == "--help") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "-a" || arg == "--app-key") {
            if (++i < argc) app_key = argv[i];
        } else if (arg == "-c" || arg == "--config") {
            if (++i < argc) config_path = argv[i];
        } else if (arg == "-p" || arg == "--port") {
            if (++i < argc) port = std::stoi(argv[i]);
        } else if (arg == "--flight-port") {
            if (++i < argc) flight_port = std::stoi(argv[i]);
        } else if (arg == "--skip-sync") {
            skip_sync = true;
        } else if (arg == "-v" || arg == "--version") {
            if (++i < argc) version = argv[i];
        }
    }
    
    if (app_key.empty()) {
        std::cerr << "Error: --app-key is required\n";
        print_usage(argv[0]);
        return 1;
    }
    
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);
    
    try {
        std::cout << "=== Iceberg Compactor (C++) ===" << std::endl;
        std::cout << "App key: " << app_key << std::endl;
        std::cout << "Version: " << version << std::endl;
        
        auto config = compactor::AppConfig::load(config_path, app_key);
        
        // CLI args override config
        if (port == -1) port = config.server.http_port;
        if (flight_port == -1) flight_port = config.server.flight_port;
        
        compactor::LocalStorage storage(config.storage_path);
        
        // EXPLAIN cache path (persists across restarts)
        std::string cache_path = (storage.base_path() / "explain_cache.json").string();
        compactor::QueryEngine engine(config.query.memory_limit, cache_path);
        
        // Configure S3 for DuckDB (needed to list files)
        compactor::S3Config s3_config;
        s3_config.endpoint = config.iceberg.s3_endpoint;
        s3_config.access_key = config.iceberg.s3_access_key;
        s3_config.secret_key = config.iceberg.s3_secret_key;
        s3_config.region = config.iceberg.s3_region;
        engine.configure_s3(s3_config);
        
        compactor::IcebergClient iceberg(config.iceberg);
        
        // Start compactor based on version
        std::unique_ptr<compactor::CompactorV3> compactor_v3;
        std::unique_ptr<compactor::CompactorV4> compactor_v4;
        
        if (version == "4") {
            // V4: DuckDB tables
            std::cout << "Using V4 compactor (DuckDB tables)" << std::endl;
            compactor_v4 = std::make_unique<compactor::CompactorV4>(config, engine, iceberg);
            if (!skip_sync) {
                compactor_v4->start();
            } else {
                std::cout << "Skipping sync (test mode)" << std::endl;
            }
        } else {
            // V3: Views over parquet files
            compactor::FreshnessMode mode = compactor::FreshnessMode::V3_3;
            if (version == "3.1") mode = compactor::FreshnessMode::V3_1;
            else if (version == "3.2") mode = compactor::FreshnessMode::V3_2;
            else if (version == "3.3") mode = compactor::FreshnessMode::V3_3;
            
            std::cout << "Using V3 compactor (views over parquet)" << std::endl;
            compactor_v3 = std::make_unique<compactor::CompactorV3>(config, engine, iceberg, mode);
            if (!skip_sync) {
                compactor_v3->start();
            } else {
                std::cout << "Skipping sync (test mode)" << std::endl;
            }
        }
        
        // Build server config (CLI overrides config file)
        compactor::ServerConfig server_config = config.server;
        if (port != -1) server_config.http_port = port;
        if (flight_port != -1) server_config.flight_port = flight_port;
        
        // Start Flight server in background thread
        compactor::FlightServer flight_server(engine, server_config);
        g_flight_server = &flight_server;
        
        std::thread flight_thread([&flight_server]() {
            try {
                flight_server.start();
            } catch (const std::exception& e) {
                std::cerr << "Flight server error: " << e.what() << std::endl;
            }
        });
        flight_thread.detach();
        
        // Start HTTP API server (blocking)
        compactor::ApiServer server(engine, server_config);
        g_server = &server;
        server.start();
        
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}
