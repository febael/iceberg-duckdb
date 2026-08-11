#pragma once

#include <vector>
#include <string>
#include <cstdint>
#include <cmath>
#include <functional>

namespace compactor {

// Simple Bloom Filter for delete keys
// False positive rate ~1% with 10 bits per element
class BloomFilter {
public:
    BloomFilter(size_t expected_elements = 100000, double fp_rate = 0.01) {
        // Calculate optimal size: m = -n*ln(p) / (ln(2)^2)
        // Calculate optimal hash functions: k = (m/n) * ln(2)
        double ln2 = 0.693147;
        double ln2_sq = ln2 * ln2;
        
        size_t m = static_cast<size_t>(-static_cast<double>(expected_elements) * std::log(fp_rate) / ln2_sq);
        num_hashes_ = static_cast<size_t>(static_cast<double>(m) / expected_elements * ln2);
        
        if (num_hashes_ < 1) num_hashes_ = 1;
        if (num_hashes_ > 10) num_hashes_ = 10;
        
        bits_.resize((m + 63) / 64, 0);  // Round up to 64-bit words
        num_bits_ = m;
        count_ = 0;
    }
    
    void clear() {
        std::fill(bits_.begin(), bits_.end(), 0);
        count_ = 0;
    }
    
    void add(const std::string& key) {
        uint64_t h1 = hash1(key);
        uint64_t h2 = hash2(key);
        
        for (size_t i = 0; i < num_hashes_; i++) {
            size_t bit_pos = (h1 + i * h2) % num_bits_;
            bits_[bit_pos / 64] |= (1ULL << (bit_pos % 64));
        }
        count_++;
    }
    
    void add(int64_t key) {
        add(std::to_string(key));
    }
    
    // Add composite key (e.g., user_id + slot_bucket)
    void add(const std::vector<std::string>& keys) {
        std::string composite;
        for (const auto& k : keys) {
            composite += k + "\0";
        }
        add(composite);
    }
    
    bool maybe_contains(const std::string& key) const {
        uint64_t h1 = hash1(key);
        uint64_t h2 = hash2(key);
        
        for (size_t i = 0; i < num_hashes_; i++) {
            size_t bit_pos = (h1 + i * h2) % num_bits_;
            if (!(bits_[bit_pos / 64] & (1ULL << (bit_pos % 64)))) {
                return false;  // Definitely not in set
            }
        }
        return true;  // Maybe in set (could be false positive)
    }
    
    bool maybe_contains(int64_t key) const {
        return maybe_contains(std::to_string(key));
    }
    
    bool maybe_contains(const std::vector<std::string>& keys) const {
        std::string composite;
        for (const auto& k : keys) {
            composite += k + "\0";
        }
        return maybe_contains(composite);
    }
    
    size_t count() const { return count_; }
    size_t size_bytes() const { return bits_.size() * 8; }
    bool empty() const { return count_ == 0; }
    
private:
    // FNV-1a hash
    uint64_t hash1(const std::string& key) const {
        uint64_t hash = 14695981039346656037ULL;
        for (char c : key) {
            hash ^= static_cast<uint64_t>(c);
            hash *= 1099511628211ULL;
        }
        return hash;
    }
    
    // djb2 hash
    uint64_t hash2(const std::string& key) const {
        uint64_t hash = 5381;
        for (char c : key) {
            hash = ((hash << 5) + hash) + static_cast<uint64_t>(c);
        }
        return hash;
    }
    
    std::vector<uint64_t> bits_;
    size_t num_bits_;
    size_t num_hashes_;
    size_t count_;
};

// Per-table bloom filter for deleted keys
struct TableDeleteFilter {
    BloomFilter filter;
    std::vector<std::string> key_columns;  // e.g., ["user_id", "slot_bucket"]
    int64_t last_updated_snapshot = -1;
    
    TableDeleteFilter(const std::vector<std::string>& keys, size_t expected = 100000)
        : filter(expected), key_columns(keys) {}
};

} // namespace compactor
