// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/storage/storage_engine.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace yams::storage {

/// Configuration for the group-commit WAL + append-only pack segment storage engine.
///
/// Objects up to `maxPackedObjectBytes` are appended into self-describing, CRC32-checksummed
/// `.ypk` pack segments under `<basePath>/packs/` via a single coalesced write lane
/// (`CoalescedBatchLane`), amortizing `fsync()` across concurrent callers while maintaining
/// RPO = 0 durability. Oversized objects and legacy loose objects fall back transparently to
/// the wrapped `fallback` `IStorageEngine`.
struct PackedStorageConfig {
    std::filesystem::path basePath;
    /// Maximum object payload size stored in pack segments (larger objects go to fallback).
    std::size_t maxPackedObjectBytes = 256ULL * 1024ULL;
    /// Target maximum size of a single `.ypk` pack segment before rolling to a new segment.
    std::uint64_t maxSegmentBytes = 64ULL * 1024ULL * 1024ULL;
    /// Maximum objects coalesced into a single group-commit `write()` + `fsync()`.
    std::size_t maxBatchCount = 128;
    /// Coalescing window for group-commit fsync amortization.
    std::chrono::microseconds maxBatchDelay{250};
    /// Whether to fsync the active segment after each coalesced batch (RPO = 0 when true).
    bool fsyncOnCommit = true;
    /// When true, verify SHA-256(content) matches the requested key on retrieve().
    bool verifyReads = false;
    /// Dead-byte fraction threshold for segment compaction in `compact()`.
    double compactionDeadRatio = 0.35;
    /// When true, open without mutating disk (no mkdir, no torn-tail truncation, no writer fd,
    /// no background WAL thread). Write/remove/compact calls return PermissionDenied.
    bool readOnly = false;
};

struct PackedStorageMetrics {
    std::uint64_t packedObjects{0};
    std::uint64_t packedBytes{0};
    std::uint64_t segmentCount{0};
    std::uint64_t deadBytes{0};
    std::uint64_t groupCommitBatches{0};
    std::uint64_t groupCommitItems{0};
    std::uint64_t fsyncCount{0};
    std::uint64_t recoveredTruncations{0};
};

/// Group-commit WAL + append-only pack segment implementation of `IStorageEngine`.
///
/// Matches the safety invariants verified by `formal/tla/StorageDurability.tla`
/// (`StorageDurability_wal_pack.cfg`): every acknowledged `store()` / `storeBatch()` / `remove()`
/// is written and fsynced to the active `.ypk` segment before the in-memory index is published
/// or the caller's future resolves.
class PackedStorageEngine final : public IStorageEngine {
public:
    PackedStorageEngine(PackedStorageConfig config,
                        std::shared_ptr<IStorageEngine> fallback = nullptr);
    ~PackedStorageEngine() override;

    PackedStorageEngine(const PackedStorageEngine&) = delete;
    PackedStorageEngine& operator=(const PackedStorageEngine&) = delete;

    Result<void> store(std::string_view hash, std::span<const std::byte> data) override;
    Result<void> replace(std::string_view hash, std::span<const std::byte> data) override;
    Result<void> replaceIfExists(std::string_view hash, std::span<const std::byte> data) override;
    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override;
    Result<RawObject> retrieveRaw(std::string_view hash) const override;
    Result<bool> exists(std::string_view hash) const noexcept override;
    Result<void> remove(std::string_view hash) override;
    Result<uint64_t> getBlockSize(std::string_view hash) const override;
    Result<BlockSizeInfo> getBlockSizes(std::string_view hash) const override;

    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override;
    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view hash) const override;
    std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const override;

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override;
    std::vector<Result<uint64_t>> storeBatchWithSizes(
        const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override;

    StorageStats getStats() const noexcept override;
    Result<uint64_t> getStorageSize() const override;
    Result<std::vector<std::string>> list(std::string_view prefix = "") const override;

    /// Rewrite sealed segments whose dead/tombstoned ratio exceeds `compactionDeadRatio`.
    Result<std::size_t> compact();

    /// Verify CRC32 (and SHA-256 for non-manifest keys) of every live packed object.
    Result<void> verify() const;

    Result<void> verifyStorage() const override;
    Result<void> compactStorage() override;
    bool supportsPackedSegments() const noexcept override { return true; }
    bool isVerifyReadsEnabled() const noexcept override;
    std::optional<std::filesystem::path> storageBasePath() const override;

    /// Wait for any in-flight coalesced write batch to complete.
    void flush();

    /// Snapshot pack-engine specific metrics.
    [[nodiscard]] PackedStorageMetrics getPackedMetrics() const noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> pImpl;
};

} // namespace yams::storage
