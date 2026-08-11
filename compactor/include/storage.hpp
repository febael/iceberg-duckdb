#pragma once

#include <string>
#include <map>
#include <vector>
#include <filesystem>

namespace compactor {

class LocalStorage {
public:
    explicit LocalStorage(const std::string& base_path);
    
    std::filesystem::path base_path() const { return base_path_; }
    
    // Store downloaded files
    std::filesystem::path store_data_file(const std::string& remote_path, const std::vector<char>& content);
    std::filesystem::path store_delete_file(const std::string& remote_path, const std::vector<char>& content);
    
    // Get local path for remote file
    std::optional<std::filesystem::path> get_local_path(const std::string& remote_path);
    
    // List local files
    std::vector<std::filesystem::path> list_data_files();
    std::vector<std::filesystem::path> list_delete_files();
    
private:
    std::filesystem::path base_path_;
    std::map<std::string, std::filesystem::path> file_index_;
    
    std::string extract_filename(const std::string& path);
};

} // namespace compactor
