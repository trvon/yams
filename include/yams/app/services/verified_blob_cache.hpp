// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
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
#if defined(__APPLE__) && defined(__aarch64__)
    // Apple Silicon M-series uses 128-byte L1/L2 cache lines; 64B alignment false-shares shards.
    static constexpr std::size_t kShardAlignmentBytes = 128;
#else
    static constexpr std::size_t kShardAlignmentBytes = 64;
#endif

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
            bypassMisses_.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }
        auto& shard = shards_[shardIndex(hash)];
        SharedGuard lock(shard.mutex);
        auto it = shard.index.find(hash);
        if (it == shard.index.end()) {
            shard.misses.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }
        // 2nd-chance clock mark: check before storing so hot concurrent hits never dirty the
        // entry's cache line or take an exclusive shard lock.
        if (!it->second->referenced.load(std::memory_order_relaxed)) {
            it->second->referenced.store(true, std::memory_order_relaxed);
        }
        shard.hits.fetch_add(1, std::memory_order_relaxed);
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
        ExclusiveGuard lock(shard.mutex);
        if (auto it = shard.index.find(hash); it != shard.index.end()) {
            // Content is hash-addressed and immutable; mark referenced.
            it->second->referenced.store(true, std::memory_order_relaxed);
            return;
        }

        std::size_t shardBytes = shard.bytes.load(std::memory_order_relaxed);
        std::size_t shardEntries = shard.entryCount.load(std::memory_order_relaxed);
        std::uint64_t shardEvictions = shard.evictions.load(std::memory_order_relaxed);
        while (!shard.lru.empty() && shardBytes + entrySize > shardBudget_) {
            auto& victim = shard.lru.back();
            if (victim.referenced.exchange(false, std::memory_order_relaxed)) {
                shard.lru.splice(shard.lru.begin(), shard.lru, std::prev(shard.lru.end()));
                continue;
            }
            shardBytes -= victim.size;
            --shardEntries;
            ++shardEvictions;
            shard.index.erase(victim.key);
            shard.lru.pop_back();
        }
        shard.evictions.store(shardEvictions, std::memory_order_relaxed);

        if (shardBytes + entrySize > shardBudget_) {
            shard.bytes.store(shardBytes, std::memory_order_relaxed);
            shard.entryCount.store(shardEntries, std::memory_order_relaxed);
            return;
        }

        std::string key(hash);
        shard.lru.emplace_front(key, std::move(data), entrySize, hasCR);
        shard.index.emplace(std::move(key), shard.lru.begin());
        shard.bytes.store(shardBytes + entrySize, std::memory_order_relaxed);
        shard.entryCount.store(shardEntries + 1, std::memory_order_relaxed);
    }

    void erase(std::string_view hash) {
        if (hash.empty()) {
            return;
        }
        auto& shard = shards_[shardIndex(hash)];
        ExclusiveGuard lock(shard.mutex);
        auto it = shard.index.find(hash);
        if (it == shard.index.end()) {
            return;
        }
        const std::size_t removedSize = it->second->size;
        shard.bytes.store(shard.bytes.load(std::memory_order_relaxed) - removedSize,
                          std::memory_order_relaxed);
        shard.entryCount.store(shard.entryCount.load(std::memory_order_relaxed) - 1,
                               std::memory_order_relaxed);
        shard.lru.erase(it->second);
        shard.index.erase(it);
    }

    void clear() {
        for (auto& shard : shards_) {
            ExclusiveGuard lock(shard.mutex);
            shard.index.clear();
            shard.lru.clear();
            shard.bytes.store(0, std::memory_order_relaxed);
            shard.entryCount.store(0, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] Stats stats() const noexcept {
        Stats s;
        s.misses = bypassMisses_.load(std::memory_order_relaxed);
        for (const auto& shard : shards_) {
            s.hits += shard.hits.load(std::memory_order_relaxed);
            s.misses += shard.misses.load(std::memory_order_relaxed);
            s.evictions += shard.evictions.load(std::memory_order_relaxed);
            s.currentBytes += shard.bytes.load(std::memory_order_relaxed);
            s.entryCount += shard.entryCount.load(std::memory_order_relaxed);
        }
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
        std::atomic<bool> referenced{false};

        Entry(std::string k, std::shared_ptr<const std::vector<std::byte>> d, std::size_t sz,
              bool cr)
            : key(std::move(k)), data(std::move(d)), size(sz), hasCarriageReturn(cr) {}
    };

    // Lightweight user-space read-write spinlock for ~50ns hash lookups.
    // On macOS/libc++, std::shared_mutex wraps a pthread_mutex_t locked twice per read
    // (lock_shared + unlock_shared), causing heavy __psynch_mutexwait contention under 64 agents.
    // Bit 31 marks an exclusive writer (active or waiting); bits 0..30 hold active reader count.
    class AtomicRWLock {
    public:
        static constexpr std::uint32_t kWriterBit = 1u << 31;

        void lockShared() noexcept {
            unsigned spins = 0;
            for (;;) {
                while ((state_.load(std::memory_order_relaxed) & kWriterBit) != 0u) {
                    backoff(spins);
                }
                const std::uint32_t prev = state_.fetch_add(1u, std::memory_order_acquire);
                if ((prev & kWriterBit) == 0u) {
                    return;
                }
                state_.fetch_sub(1u, std::memory_order_release);
                backoff(spins);
            }
        }

        void unlockShared() noexcept { state_.fetch_sub(1u, std::memory_order_release); }

        void lockExclusive() noexcept {
            unsigned spins = 0;
            for (;;) {
                while ((state_.load(std::memory_order_relaxed) & kWriterBit) != 0u) {
                    backoff(spins);
                }
                if ((state_.fetch_or(kWriterBit, std::memory_order_acquire) & kWriterBit) == 0u) {
                    break;
                }
                backoff(spins);
            }
            spins = 0;
            while ((state_.load(std::memory_order_acquire) & ~kWriterBit) != 0u) {
                backoff(spins);
            }
        }

        void unlockExclusive() noexcept {
            state_.fetch_and(~kWriterBit, std::memory_order_release);
        }

    private:
        static void backoff(unsigned& spins) noexcept {
            if (++spins < 16u) {
#if (defined(__aarch64__) || defined(__arm64__)) && !defined(_MSC_VER)
                asm volatile("yield" ::: "memory");
#elif (defined(__x86_64__) || defined(__i386__)) && !defined(_MSC_VER)
                __builtin_ia32_pause();
#else
                std::this_thread::yield();
#endif
            } else {
                std::this_thread::yield();
            }
        }

        std::atomic<std::uint32_t> state_{0};
    };

    class SharedGuard {
    public:
        explicit SharedGuard(AtomicRWLock& lock) noexcept : lock_(lock) { lock_.lockShared(); }
        ~SharedGuard() { lock_.unlockShared(); }
        SharedGuard(const SharedGuard&) = delete;
        SharedGuard& operator=(const SharedGuard&) = delete;

    private:
        AtomicRWLock& lock_;
    };

    class ExclusiveGuard {
    public:
        explicit ExclusiveGuard(AtomicRWLock& lock) noexcept : lock_(lock) {
            lock_.lockExclusive();
        }
        ~ExclusiveGuard() { lock_.unlockExclusive(); }
        ExclusiveGuard(const ExclusiveGuard&) = delete;
        ExclusiveGuard& operator=(const ExclusiveGuard&) = delete;

    private:
        AtomicRWLock& lock_;
    };

    // Per-shard user-space RW lock + counters on dedicated cache-line-aligned storage so
    // concurrent grep/get readers share the shard without syscalls or LRU list mutation.
    struct alignas(kShardAlignmentBytes) Shard {
        AtomicRWLock mutex;
        std::list<Entry> lru;
        std::unordered_map<std::string, std::list<Entry>::iterator, TransparentStringHash,
                           std::equal_to<>>
            index;
        std::atomic<std::size_t> bytes{0};
        std::atomic<std::size_t> entryCount{0};
        std::atomic<std::uint64_t> hits{0};
        std::atomic<std::uint64_t> misses{0};
        std::atomic<std::uint64_t> evictions{0};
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
    alignas(kShardAlignmentBytes) std::atomic<std::uint64_t> bypassMisses_{0};
    std::array<Shard, kNumShards> shards_{};
};

} // namespace yams::app::services
