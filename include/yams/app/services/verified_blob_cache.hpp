// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace yams::app::services {

// Sharded, byte-bounded LRU cache for immutable, already-verified CAS blob bytes.
//
// Intended for read-heavy services (such as GrepServiceImpl) running inside a long-lived
// daemon host where many concurrent agents scan overlapping hot files:
// - Keys are SHA-256 content hashes (immutable mapping once verified by ContentStore).
// - 16 shards selected from the hash prefix avoid global mutex contention across 32-64+ agents.
// - Zero-copy reads return shared_ptr<const std::vector<std::byte>> so callers scan directly
//   without allocating or copying file bytes while the shard mutex is held only for ~30ns.
// - Hard total byte budget + per-entry cap prevent large blobs from evicting hot source files.
// - Host (ServiceManager) clears the cache under Critical/Emergency ResourceGovernor pressure
//   and on shutdown.
class VerifiedBlobCache {
public:
    static constexpr std::size_t kNumShards = 16;
    static constexpr std::size_t kDefaultMaxTotalBytes = 32ULL * 1024ULL * 1024ULL;
    static constexpr std::size_t kDefaultMaxEntryBytes = 512ULL * 1024ULL;

    struct CachedBlob {
        std::shared_ptr<const std::vector<std::byte>> data;
        bool hasCarriageReturn{false};
    };

    struct Stats {
        std::uint64_t hits{0};
        std::uint64_t misses{0};
        std::uint64_t evictions{0};
        std::size_t currentBytes{0};
        std::size_t entryCount{0};
        std::size_t maxTotalBytes{0};
        std::size_t maxEntryBytes{0};
    };

    explicit VerifiedBlobCache(std::size_t maxTotalBytes = kDefaultMaxTotalBytes,
                               std::size_t maxEntryBytes = kDefaultMaxEntryBytes)
        : maxTotalBytes_(maxTotalBytes),
          maxEntryBytes_(std::min(maxEntryBytes, maxTotalBytes > 0 ? maxTotalBytes : 0)),
          shardBudget_(maxTotalBytes == 0 ? 0
                                          : std::max<std::size_t>(1, maxTotalBytes / kNumShards)) {}

    VerifiedBlobCache(const VerifiedBlobCache&) = delete;
    VerifiedBlobCache& operator=(const VerifiedBlobCache&) = delete;

    [[nodiscard]] std::size_t maxTotalBytes() const noexcept { return maxTotalBytes_; }
    [[nodiscard]] std::size_t maxEntryBytes() const noexcept { return maxEntryBytes_; }

    [[nodiscard]] std::optional<CachedBlob> getEntry(std::string_view hash) {
        if (maxTotalBytes_ == 0 || hash.empty()) {
            misses_.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }
        auto& shard = shards_[shardIndex(hash)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto it = shard.index.find(hash);
        if (it == shard.index.end()) {
            misses_.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }
        shard.lru.splice(shard.lru.begin(), shard.lru, it->second);
        hits_.fetch_add(1, std::memory_order_relaxed);
        return CachedBlob{it->second->data, it->second->hasCarriageReturn};
    }

    [[nodiscard]] std::shared_ptr<const std::vector<std::byte>> get(std::string_view hash) {
        if (auto entry = getEntry(hash)) {
            return std::move(entry->data);
        }
        return nullptr;
    }

    void put(std::string_view hash, std::shared_ptr<const std::vector<std::byte>> data) {
        if (maxTotalBytes_ == 0 || hash.empty() || !data) {
            return;
        }
        const std::size_t entrySize = data->size();
        if (entrySize > maxEntryBytes_ || entrySize > shardBudget_) {
            return;
        }
        // Precompute CR presence once off-lock so read-heavy grep scans skip whole-file
        // memchr('\r') on every cached LF-only file.
        const bool hasCR = entrySize > 0 && std::memchr(data->data(), '\r', entrySize) != nullptr;
        auto& shard = shards_[shardIndex(hash)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        if (auto it = shard.index.find(hash); it != shard.index.end()) {
            // Content is hash-addressed and immutable; promote existing entry.
            shard.lru.splice(shard.lru.begin(), shard.lru, it->second);
            return;
        }

        while (!shard.lru.empty() && shard.bytes + entrySize > shardBudget_) {
            const auto& victim = shard.lru.back();
            shard.bytes -= victim.size;
            currentBytes_.fetch_sub(victim.size, std::memory_order_relaxed);
            entryCount_.fetch_sub(1, std::memory_order_relaxed);
            evictions_.fetch_add(1, std::memory_order_relaxed);
            shard.index.erase(victim.key);
            shard.lru.pop_back();
        }

        if (shard.bytes + entrySize > shardBudget_) {
            return;
        }

        std::string key(hash);
        shard.lru.push_front(Entry{key, std::move(data), entrySize, hasCR});
        shard.index.emplace(std::move(key), shard.lru.begin());
        shard.bytes += entrySize;
        currentBytes_.fetch_add(entrySize, std::memory_order_relaxed);
        entryCount_.fetch_add(1, std::memory_order_relaxed);
    }

    void erase(std::string_view hash) {
        if (hash.empty()) {
            return;
        }
        auto& shard = shards_[shardIndex(hash)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto it = shard.index.find(hash);
        if (it == shard.index.end()) {
            return;
        }
        const std::size_t removedSize = it->second->size;
        shard.bytes -= removedSize;
        currentBytes_.fetch_sub(removedSize, std::memory_order_relaxed);
        entryCount_.fetch_sub(1, std::memory_order_relaxed);
        shard.lru.erase(it->second);
        shard.index.erase(it);
    }

    void clear() {
        for (auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mutex);
            if (shard.bytes > 0) {
                currentBytes_.fetch_sub(shard.bytes, std::memory_order_relaxed);
            }
            if (!shard.lru.empty()) {
                entryCount_.fetch_sub(shard.lru.size(), std::memory_order_relaxed);
            }
            shard.index.clear();
            shard.lru.clear();
            shard.bytes = 0;
        }
    }

    [[nodiscard]] Stats stats() const noexcept {
        Stats s;
        s.hits = hits_.load(std::memory_order_relaxed);
        s.misses = misses_.load(std::memory_order_relaxed);
        s.evictions = evictions_.load(std::memory_order_relaxed);
        s.currentBytes = currentBytes_.load(std::memory_order_relaxed);
        s.entryCount = entryCount_.load(std::memory_order_relaxed);
        s.maxTotalBytes = maxTotalBytes_;
        s.maxEntryBytes = maxEntryBytes_;
        return s;
    }

private:
    struct TransparentStringHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view sv) const noexcept {
            return std::hash<std::string_view>{}(sv);
        }
        std::size_t operator()(const std::string& s) const noexcept {
            return std::hash<std::string_view>{}(s);
        }
    };

    struct Entry {
        std::string key;
        std::shared_ptr<const std::vector<std::byte>> data;
        std::size_t size{0};
        bool hasCarriageReturn{false};
    };

    struct alignas(64) Shard {
        std::mutex mutex;
        std::list<Entry> lru;
        std::unordered_map<std::string, std::list<Entry>::iterator, TransparentStringHash,
                           std::equal_to<>>
            index;
        std::size_t bytes{0};
    };

    static std::size_t shardIndex(std::string_view hash) noexcept {
        if (hash.empty()) {
            return 0;
        }
        // SHA-256 hex strings have uniform distribution in the first hex nibble; fall back to
        // a fast byte fold for non-hex synthetic test keys.
        const unsigned char c = static_cast<unsigned char>(hash[0]);
        if (c >= '0' && c <= '9') {
            return static_cast<std::size_t>(c - '0') % kNumShards;
        }
        if (c >= 'a' && c <= 'f') {
            return static_cast<std::size_t>(10 + (c - 'a')) % kNumShards;
        }
        if (c >= 'A' && c <= 'F') {
            return static_cast<std::size_t>(10 + (c - 'A')) % kNumShards;
        }
        return std::hash<std::string_view>{}(hash) % kNumShards;
    }

    std::size_t maxTotalBytes_{0};
    std::size_t maxEntryBytes_{0};
    std::size_t shardBudget_{0};
    std::array<Shard, kNumShards> shards_{};
    std::atomic<std::uint64_t> hits_{0};
    std::atomic<std::uint64_t> misses_{0};
    std::atomic<std::uint64_t> evictions_{0};
    std::atomic<std::size_t> currentBytes_{0};
    std::atomic<std::size_t> entryCount_{0};
};

} // namespace yams::app::services
