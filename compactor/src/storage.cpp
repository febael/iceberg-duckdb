#include "storage.hpp"
#include <fstream>
#include <iostream>

namespace compactor {

LocalStorage::LocalStorage(const std::string& base_path) : base_path_(base_path) {
    std::filesystem::create_directories(base_path_ / "data");
    std::filesystem::create_directories(base_path_ / "delete");
    std::filesystem::create_directories(base_path_ / "metadata");
    
    std::cout << "Initialized local storage at " << base_path_ << std::endl;
}

std::string LocalStorage::extract_filename(const std::string& path) {
    auto pos = path.rfind('/');
    if (pos != std::string::npos) {
        return path.substr(pos + 1);
    }
    return path;
}

std::filesystem::path LocalStorage::store_data_file(const std::string& remote_path, 
                                                     const std::vector<char>& content) {
    std::string filename = extract_filename(remote_path);
    auto local_path = base_path_ / "data" / filename;
    
    std::ofstream file(local_path, std::ios::binary);
    file.write(content.data(), content.size());
    
    file_index_[remote_path] = local_path;
    return local_path;
}

std::filesystem::path LocalStorage::store_delete_file(const std::string& remote_path,
                                                       const std::vector<char>& content) {
    std::string filename = extract_filename(remote_path);
    auto local_path = base_path_ / "delete" / filename;
    
    std::ofstream file(local_path, std::ios::binary);
    file.write(content.data(), content.size());
    
    file_index_[remote_path] = local_path;
    return local_path;
}

std::optional<std::filesystem::path> LocalStorage::get_local_path(const std::string& remote_path) {
    auto it = file_index_.find(remote_path);
    if (it != file_index_.end()) {
        return it->second;
    }
    return std::nullopt;
}

std::vector<std::filesystem::path> LocalStorage::list_data_files() {
    std::vector<std::filesystem::path> files;
    auto data_dir = base_path_ / "data";
    
    if (std::filesystem::exists(data_dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(data_dir)) {
            if (entry.path().extension() == ".parquet") {
                files.push_back(entry.path());
            }
        }
    }
    return files;
}

std::vector<std::filesystem::path> LocalStorage::list_delete_files() {
    std::vector<std::filesystem::path> files;
    auto delete_dir = base_path_ / "delete";
    
    if (std::filesystem::exists(delete_dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(delete_dir)) {
            if (entry.path().extension() == ".parquet") {
                files.push_back(entry.path());
            }
        }
    }
    return files;
}

} // namespace compactor
