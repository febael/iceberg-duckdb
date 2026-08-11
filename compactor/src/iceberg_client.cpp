#include "iceberg_client.hpp"
#include <curl/curl.h>
#include <sstream>
#include <stdexcept>
#include <iostream>
#include <fstream>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <iomanip>
#include <ctime>
#include <chrono>

namespace compactor {

static size_t write_callback(void* contents, size_t size, size_t nmemb, std::string* out) {
    size_t total = size * nmemb;
    out->append(static_cast<char*>(contents), total);
    return total;
}

static size_t write_file_callback(void* contents, size_t size, size_t nmemb, std::ofstream* file) {
    size_t total = size * nmemb;
    file->write(static_cast<char*>(contents), total);
    return total;
}

struct IcebergClient::Impl {
    IcebergConfig config;
    std::string token;
    std::chrono::steady_clock::time_point token_acquired_at;
    CURL* curl;
    
    Impl(const IcebergConfig& cfg) : config(cfg), curl(curl_easy_init()) {
        if (!curl) {
            throw std::runtime_error("Failed to initialize CURL");
        }
    }
    
    ~Impl() {
        if (curl) curl_easy_cleanup(curl);
    }
    
    bool is_token_expired() const {
        if (token.empty()) return true;
        // Consider token expired after 50 minutes (tokens usually last 60 min)
        auto elapsed = std::chrono::steady_clock::now() - token_acquired_at;
        return std::chrono::duration_cast<std::chrono::minutes>(elapsed).count() >= 50;
    }
    
    std::string http_get(const std::string& url, const std::string& auth_token = "") {
        std::string response;
        
        curl_easy_reset(curl);
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
        
        struct curl_slist* headers = nullptr;
        if (!auth_token.empty()) {
            std::string auth_header = "Authorization: Bearer " + auth_token;
            headers = curl_slist_append(headers, auth_header.c_str());
            curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        }
        
        CURLcode res = curl_easy_perform(curl);
        if (headers) curl_slist_free_all(headers);
        
        if (res != CURLE_OK) {
            throw std::runtime_error("CURL error: " + std::string(curl_easy_strerror(res)));
        }
        
        long http_code = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
        
        if (http_code >= 400) {
            throw std::runtime_error("HTTP error " + std::to_string(http_code) + ": " + response);
        }
        
        return response;
    }
    
    std::string http_post_form(const std::string& url, const std::string& form_data) {
        std::string response;
        
        curl_easy_reset(curl);
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, form_data.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
        
        CURLcode res = curl_easy_perform(curl);
        
        if (res != CURLE_OK) {
            throw std::runtime_error("CURL error: " + std::string(curl_easy_strerror(res)));
        }
        
        long http_code = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
        
        if (http_code >= 400) {
            throw std::runtime_error("HTTP error " + std::to_string(http_code) + ": " + response);
        }
        
        return response;
    }
    
    std::string http_post_json(const std::string& url, const std::string& json_body, const std::string& auth_token) {
        std::string response;
        
        curl_easy_reset(curl);
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, json_body.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
        
        struct curl_slist* headers = nullptr;
        headers = curl_slist_append(headers, "Content-Type: application/json");
        if (!auth_token.empty()) {
            std::string auth_header = "Authorization: Bearer " + auth_token;
            headers = curl_slist_append(headers, auth_header.c_str());
        }
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        
        CURLcode res = curl_easy_perform(curl);
        curl_slist_free_all(headers);
        
        if (res != CURLE_OK) {
            throw std::runtime_error("CURL error: " + std::string(curl_easy_strerror(res)));
        }
        
        long http_code = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
        
        return response;  // Return response even on error for debugging
    }
    
    bool download_s3_file(const std::string& bucket, const std::string& key, const std::string& local_path) {
        // Build URL with path-style
        std::string url = config.s3_endpoint + "/" + bucket + "/" + key;
        
        std::cout << "  [DOWNLOAD] " << url << " -> " << local_path << std::endl;
        
        std::ofstream file(local_path, std::ios::binary);
        if (!file.is_open()) {
            std::cerr << "  [ERROR] Cannot open file for writing: " << local_path << std::endl;
            return false;
        }
        
        curl_easy_reset(curl);
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_file_callback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &file);
        
        // AWS Signature - simplified, using AWS_ACCESS_KEY_ID style auth
        curl_easy_setopt(curl, CURLOPT_AWS_SIGV4, "aws:amz:us-east-1:s3");
        curl_easy_setopt(curl, CURLOPT_USERNAME, config.s3_access_key.c_str());
        curl_easy_setopt(curl, CURLOPT_PASSWORD, config.s3_secret_key.c_str());
        
        CURLcode res = curl_easy_perform(curl);
        file.close();
        
        if (res != CURLE_OK) {
            std::cerr << "  [ERROR] Download failed: " << curl_easy_strerror(res) << std::endl;
            return false;
        }
        
        long http_code = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
        
        if (http_code >= 400) {
            std::cerr << "  [ERROR] HTTP " << http_code << std::endl;
            return false;
        }
        
        std::cout << "  [OK] Downloaded" << std::endl;
        return true;
    }
};

IcebergClient::IcebergClient(const IcebergConfig& config) 
    : impl_(std::make_unique<Impl>(config)) {
    std::cout << "[IcebergClient] catalog=" << config.catalog_name 
              << ", s3=" << config.s3_endpoint << std::endl;
}

IcebergClient::~IcebergClient() = default;

std::string IcebergClient::get_token() {
    size_t colon = impl_->config.credentials.find(':');
    if (colon == std::string::npos) {
        throw std::runtime_error("Invalid credentials format");
    }
    std::string client_id = impl_->config.credentials.substr(0, colon);
    std::string client_secret = impl_->config.credentials.substr(colon + 1);
    
    std::string url = impl_->config.catalog_uri + "/v1/oauth/tokens";
    std::string form_data = "grant_type=client_credentials"
                            "&client_id=" + client_id +
                            "&client_secret=" + client_secret +
                            "&scope=PRINCIPAL_ROLE:ALL";
    
    std::string response = impl_->http_post_form(url, form_data);
    auto json = nlohmann::json::parse(response);
    
    impl_->token = json["access_token"].get<std::string>();
    impl_->token_acquired_at = std::chrono::steady_clock::now();
    std::cout << "[IcebergClient] Token acquired" << std::endl;
    return impl_->token;
}

void IcebergClient::ensure_valid_token() {
    if (impl_->is_token_expired()) {
        std::cout << "[IcebergClient] Token expired or missing, refreshing..." << std::endl;
        get_token();
    }
}

nlohmann::json IcebergClient::load_table(const std::string& namespace_name, 
                                          const std::string& table_name) {
    ensure_valid_token();
    
    std::string url = impl_->config.catalog_uri + "/v1/" + 
                      impl_->config.catalog_name + "/namespaces/" + 
                      namespace_name + "/tables/" + table_name;
    
    std::string response = impl_->http_get(url, impl_->token);
    return nlohmann::json::parse(response);
}

std::vector<std::string> IcebergClient::list_tables(const std::string& namespace_name) {
    ensure_valid_token();
    
    std::string url = impl_->config.catalog_uri + "/v1/" +
                      impl_->config.catalog_name + "/namespaces/" +
                      namespace_name + "/tables";
    
    std::string response = impl_->http_get(url, impl_->token);
    auto json = nlohmann::json::parse(response);
    
    std::vector<std::string> tables;
    if (json.contains("identifiers")) {
        for (const auto& id : json["identifiers"]) {
            tables.push_back(id["name"].get<std::string>());
        }
    }
    return tables;
}

TableState IcebergClient::get_table_state(const std::string& namespace_name,
                                           const std::string& table_name) {
    auto table_json = load_table(namespace_name, table_name);
    
    TableState state;
    state.table_name = table_name;
    state.snapshot_id = -1;
    
    if (table_json.contains("metadata")) {
        auto& metadata = table_json["metadata"];
        if (metadata.contains("current-snapshot-id")) {
            state.snapshot_id = metadata["current-snapshot-id"].get<int64_t>();
        }
        if (metadata.contains("table-uuid")) {
            state.table_uuid = metadata["table-uuid"].get<std::string>();
        }
    }
    
    return state;
}

bool IcebergClient::download_file(const std::string& s3_path, const std::string& local_path) {
    // Parse s3://bucket/key format
    if (s3_path.find("s3://") != 0) {
        std::cerr << "[ERROR] Invalid S3 path: " << s3_path << std::endl;
        return false;
    }
    
    std::string path = s3_path.substr(5); // Remove "s3://"
    size_t slash = path.find('/');
    if (slash == std::string::npos) {
        std::cerr << "[ERROR] Invalid S3 path: " << s3_path << std::endl;
        return false;
    }
    
    std::string bucket = path.substr(0, slash);
    std::string key = path.substr(slash + 1);
    
    return impl_->download_s3_file(bucket, key, local_path);
}

bool IcebergClient::commit_rewrite_delete_files(
    const std::string& namespace_name,
    const std::string& table_name,
    const std::vector<DeleteFileInfo>& added_files,
    const std::vector<std::string>& removed_file_paths) {
    
    ensure_valid_token();
    
    // Get current snapshot for optimistic concurrency control
    auto state = get_table_state(namespace_name, table_name);
    
    std::cout << "[COMMIT] Table: " << namespace_name << "." << table_name 
              << " snapshot=" << state.snapshot_id << std::endl;
    
    // Build commit request
    nlohmann::json commit_request;
    
    // Requirements: assert current snapshot matches
    commit_request["requirements"] = nlohmann::json::array();
    if (state.snapshot_id >= 0) {
        commit_request["requirements"].push_back({
            {"type", "assert-current-snapshot-id"},
            {"snapshot-id", state.snapshot_id}
        });
    }
    
    // Build added delete files
    nlohmann::json added_delete_files = nlohmann::json::array();
    for (const auto& f : added_files) {
        added_delete_files.push_back({
            {"spec-id", f.spec_id},
            {"content", f.content},
            {"file-path", f.file_path},
            {"file-format", "PARQUET"},
            {"record-count", f.record_count},
            {"file-size-in-bytes", f.file_size_bytes}
        });
    }
    
    // Build removed delete files 
    nlohmann::json deleted_delete_files = nlohmann::json::array();
    for (const auto& path : removed_file_paths) {
        deleted_delete_files.push_back(path);
    }
    
    // Updates: rewrite-files action
    commit_request["updates"] = nlohmann::json::array();
    commit_request["updates"].push_back({
        {"action", "rewrite-files"},
        {"added-delete-files", added_delete_files},
        {"deleted-delete-files", deleted_delete_files}
    });
    
    std::string json_body = commit_request.dump();
    std::cout << "[COMMIT] Request: " << json_body << std::endl;
    
    // POST to table commit endpoint
    std::string url = impl_->config.catalog_uri + "/v1/" + 
                      impl_->config.catalog_name + "/namespaces/" + 
                      namespace_name + "/tables/" + table_name + "/commits";
    
    try {
        std::string response = impl_->http_post_json(url, json_body, impl_->token);
        std::cout << "[COMMIT] Response: " << response << std::endl;
        
        // Check if response is success (200-299) by parsing
        auto resp_json = nlohmann::json::parse(response);
        
        // If we get here and have metadata, it succeeded
        if (resp_json.contains("metadata")) {
            std::cout << "[COMMIT] SUCCESS" << std::endl;
            return true;
        }
        
        // Check for error
        if (resp_json.contains("error")) {
            std::cerr << "[COMMIT] ERROR: " << resp_json["error"] << std::endl;
            return false;
        }
        
        return true;  // Assume success if no error
    } catch (const std::exception& e) {
        std::cerr << "[COMMIT] FAILED: " << e.what() << std::endl;
        return false;
    }
}

} // namespace compactor
