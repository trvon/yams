// pi-lens-ignore: fatal error
#include <yams/api/content_store.h>
#include <yams/api/content_store_error.h>
#include <yams/api/progress_reporter.h>
#include <yams/chunking/chunker.h>
#include <yams/common/fs_utils.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/profiling.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/disk_pressure.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/reference_counter_writer.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/spdlog.h>

#include <array>
#include <atomic>
#include <charconv>
#include <fstream>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace yams::api {

namespace {

constexpr std::string_view kTrustedHashHintTag = "__yams_trusted_hash_hint";
constexpr std::string_view kHashHintMtimeNsTag = "__yams_hash_hint_mtime_ns";

std::optional<int64_t> parseInt64(std::string_view value) {
    int64_t out = 0;
    const auto* begin = value.data();
    const auto* end = begin + value.size();
    auto [ptr, ec] = std::from_chars(begin, end, out);
    if (ec != std::errc{} || ptr != end) {
        return std::nullopt;
    }
    return out;
}

int64_t fileTimeNs(const std::filesystem::file_time_type& time) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch()).count();
}

ContentMetadata sanitizeStoredMetadata(ContentMetadata metadata, const std::string& hash,
                                       uint64_t size) {
    metadata.contentHash = hash;
    metadata.size = size;
    metadata.tags.erase(std::string{kTrustedHashHintTag});
    metadata.tags.erase(std::string{kHashHintMtimeNsTag});
    return metadata;
}

struct AtomicContentStorePhaseTiming {
    std::atomic<std::uint64_t> calls{0};
    std::atomic<std::uint64_t> totalMs{0};
    std::atomic<std::uint64_t> maxMs{0};
    std::atomic<std::uint64_t> totalUs{0};
    std::atomic<std::uint64_t> maxUs{0};
};

constexpr std::array<std::string_view, 17> kContentStorePhaseNames{
    "file_stat",         "hash",
    "chunk_file",        "chunk_store_refs",
    "manifest_create",   "manifest_store",
    "ref_commit",        "ref_submit",
    "ref_future_wait",   "metadata_stats",
    "store_total",       "batch_prepare",
    "batch_chunk_store", "batch_manifest_store",
    "batch_ref_commit",  "batch_publish",
    "batch_total"};

std::array<AtomicContentStorePhaseTiming, kContentStorePhaseNames.size()>& contentStoreTimings() {
    static std::array<AtomicContentStorePhaseTiming, kContentStorePhaseNames.size()> timings;
    return timings;
}

std::optional<std::size_t> contentStorePhaseIndex(std::string_view phase) {
    for (std::size_t i = 0; i < kContentStorePhaseNames.size(); ++i) {
        if (kContentStorePhaseNames[i] == phase) {
            return i;
        }
    }
    return std::nullopt;
}

void updateMaxRelaxed(std::atomic<std::uint64_t>& target, std::uint64_t value) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

void recordContentStorePhase(std::string_view phase, std::chrono::steady_clock::time_point start) {
    const auto index = contentStorePhaseIndex(phase);
    if (!index) {
        return;
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
    const auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
    const auto ms = static_cast<std::uint64_t>(std::max<int64_t>(0, elapsedMs));
    const auto us = static_cast<std::uint64_t>(std::max<int64_t>(0, elapsedUs));
    auto& timing = contentStoreTimings()[*index];
    timing.calls.fetch_add(1, std::memory_order_relaxed);
    timing.totalMs.fetch_add(ms, std::memory_order_relaxed);
    timing.totalUs.fetch_add(us, std::memory_order_relaxed);
    updateMaxRelaxed(timing.maxMs, ms);
    updateMaxRelaxed(timing.maxUs, us);
}

} // namespace

void resetContentStorePhaseTimings() {
    for (auto& timing : contentStoreTimings()) {
        timing.calls.store(0, std::memory_order_relaxed);
        timing.totalMs.store(0, std::memory_order_relaxed);
        timing.maxMs.store(0, std::memory_order_relaxed);
        timing.totalUs.store(0, std::memory_order_relaxed);
        timing.maxUs.store(0, std::memory_order_relaxed);
    }
}

std::unordered_map<std::string, ContentStorePhaseTiming> getContentStorePhaseTimingsSnapshot() {
    std::unordered_map<std::string, ContentStorePhaseTiming> snapshot;
    snapshot.reserve(kContentStorePhaseNames.size());
    const auto& timings = contentStoreTimings();
    for (std::size_t i = 0; i < kContentStorePhaseNames.size(); ++i) {
        snapshot.emplace(std::string(kContentStorePhaseNames[i]),
                         ContentStorePhaseTiming{timings[i].calls.load(std::memory_order_relaxed),
                                                 timings[i].totalMs.load(std::memory_order_relaxed),
                                                 timings[i].maxMs.load(std::memory_order_relaxed),
                                                 timings[i].totalUs.load(std::memory_order_relaxed),
                                                 timings[i].maxUs.load(std::memory_order_relaxed)});
    }
    return snapshot;
}

// Implementation of the content store
class ContentStore : public IContentStore {
public:
    ContentStore(std::shared_ptr<storage::IStorageEngine> storage,
                 std::shared_ptr<chunking::IChunker> chunker,
                 std::shared_ptr<crypto::IHasher> hasher,
                 std::shared_ptr<manifest::IManifestManager> manifestManager,
                 std::shared_ptr<storage::IReferenceCounter> refCounter, ContentStoreConfig config,
                 storage::DiskPressurePolicy diskPressure, storage::DiskSpaceProbe diskSpaceProbe)
        : storage_(std::move(storage)), chunker_(std::move(chunker)), hasher_(std::move(hasher)),
          manifestManager_(std::move(manifestManager)), refCounter_(std::move(refCounter)),
          config_(std::move(config)), diskPressure_(diskPressure),
          diskSpaceProbe_(std::move(diskSpaceProbe)) {
        if (auto concreteRefCounter =
                std::dynamic_pointer_cast<storage::ReferenceCounter>(refCounter_)) {
            refWriter_ = std::make_unique<storage::RefCounterWriter>(std::move(concreteRefCounter));
        }
        spdlog::debug("ContentStore initialized with storage path: {}",
                      config_.storagePath.string());
    }

    // File-based store operation
    Result<StoreResult> store(const std::filesystem::path& path, const ContentMetadata& metadata,
                              ProgressCallback progress) override {
        auto startTime = std::chrono::steady_clock::now();

        const auto fileStatStart = std::chrono::steady_clock::now();
        // Validate file exists
        if (!std::filesystem::exists(path)) {
            spdlog::error("File not found: {}", path.string());
            return Result<StoreResult>(ErrorCode::FileNotFound);
        }

        // Get file info
        uint64_t fileSize = std::filesystem::file_size(path);
        recordContentStorePhase("file_stat", fileStatStart);
        ProgressReporter reporter(fileSize);
        if (progress) {
            reporter.setCallback(progress);
        }

        const auto hashStart = std::chrono::steady_clock::now();
        std::string fileHash;
        const auto trustedHint = metadata.tags.find(std::string{kTrustedHashHintTag});
        if (trustedHint != metadata.tags.end() && trustedHint->second == "1" &&
            !metadata.contentHash.empty() && metadata.size == fileSize) {
            bool mtimeMatches = true;
            const auto mtimeIt = metadata.tags.find(std::string{kHashHintMtimeNsTag});
            if (mtimeIt != metadata.tags.end()) {
                std::error_code ec;
                const auto currentMtime = std::filesystem::last_write_time(path, ec);
                const auto expectedMtime = parseInt64(mtimeIt->second);
                mtimeMatches = !ec && expectedMtime && *expectedMtime == fileTimeNs(currentMtime);
            }
            if (mtimeMatches) {
                fileHash = metadata.contentHash;
                spdlog::debug("Reusing precomputed file hash: {} for {}", fileHash, path.string());
            }
        }
        if (fileHash.empty()) {
            // ContentStore is shared across daemon worker threads. Hash with a per-operation hasher
            // instead of serializing all ingest workers behind the injected mutable hasher.
            auto fileHasher = crypto::createSHA256Hasher();
            fileHash = fileHasher->hashFile(path);
        }
        recordContentStorePhase("hash", hashStart);
        spdlog::debug("File hash: {} for {}", fileHash, path.string());
        const std::scoped_lock contentLock(contentStripes_[contentStripe(fileHash)]);

        const auto readFileRange = fileRangeReader(path);
        if (auto existing = storeAgainstExistingManifest(fileHash, fileSize, metadata,
                                                         readFileRange, startTime);
            !existing) {
            return Result<StoreResult>(existing.error());
        } else if (existing.value()) {
            return *existing.value();
        }

        // Create file info
        FileInfo fileInfo{.hash = fileHash,
                          .size = fileSize,
                          .mimeType = metadata.mimeType,
                          .createdAt = metadata.createdAt,
                          .originalName =
                              metadata.name.empty() ? path.filename().string() : metadata.name};

        // Chunk the file
        const auto chunkStart = std::chrono::steady_clock::now();
        std::vector<chunking::Chunk> chunks;
        try {
            chunks = chunker_->chunkFile(path);
        } catch (const std::exception& e) {
            spdlog::error("Failed to chunk file {}: {}", path.string(), e.what());
            return Result<StoreResult>(
                Error{ErrorCode::InternalError, "Failed to chunk file: " + std::string(e.what())});
        } catch (...) {
            spdlog::error("Failed to chunk file {}: unknown error", path.string());
            return Result<StoreResult>(
                Error{ErrorCode::InternalError, "Failed to chunk file: unknown error"});
        }
        recordContentStorePhase("chunk_file", chunkStart);
        spdlog::debug("File chunked into {} chunks", chunks.size());

        // Store chunks and track deduplication
        uint64_t bytesStored = 0;
        uint64_t bytesDeduped = 0;

        storage::RefTransactionBatch refBatch;
        refBatch.operations.reserve(chunks.size());
        std::vector<std::string> storedChunks;
        std::vector<std::size_t> dedupedChunkIndices;

        auto rollbackStore = []() {
            // Chunk objects are content-addressed — do not delete by hash on rollback.
        };

        const auto chunkStoreStart = std::chrono::steady_clock::now();
        for (std::size_t chunkIdx = 0; chunkIdx < chunks.size(); ++chunkIdx) {
            const auto& chunk = chunks[chunkIdx];
            // Check if chunk already exists
            auto existsResult = storage_->exists(chunk.hash);
            if (!existsResult) {
                rollbackStore();
                return Result<StoreResult>(existsResult.error());
            }

            if (existsResult.value()) {
                // Chunk already exists, just increment reference
                bytesDeduped += chunk.size;
                dedupedChunkIndices.push_back(chunkIdx);

                // Get on-disk (compressed) size for reference counting
                auto blockSizeResult = storage_->getBlockSize(chunk.hash);
                size_t compressedSize =
                    blockSizeResult ? static_cast<size_t>(blockSizeResult.value()) : chunk.size;

                refBatch.operations.push_back({.type = storage::RefDelta::Type::Increment,
                                               .blockHash = chunk.hash,
                                               .compressedSize = compressedSize,
                                               .uncompressedSize = chunk.size});
            } else {
                // Store new chunk
                auto storeResult = storage_->store(
                    chunk.hash, std::span<const std::byte>(chunk.data.data(), chunk.data.size()));
                if (!storeResult) {
                    rollbackStore();
                    return Result<StoreResult>(storeResult.error());
                }
                storedChunks.push_back(chunk.hash);

                bytesStored += chunk.size;

                // Get on-disk (compressed) size for reference counting
                auto blockSizeResult = storage_->getBlockSize(chunk.hash);
                size_t compressedSize =
                    blockSizeResult ? static_cast<size_t>(blockSizeResult.value()) : chunk.size;

                // Add initial reference with both compressed and uncompressed sizes
                refBatch.operations.push_back({.type = storage::RefDelta::Type::Increment,
                                               .blockHash = chunk.hash,
                                               .compressedSize = compressedSize,
                                               .uncompressedSize = chunk.size});
            }

            // Report progress
            reporter.addProgress(chunk.size);
        }
        recordContentStorePhase("chunk_store_refs", chunkStoreStart);

        const auto manifestCreateStart = std::chrono::steady_clock::now();
        auto manifestData = createSerializedManifest(fileInfo, chunks);
        if (!manifestData) {
            rollbackStore();
            return Result<StoreResult>(manifestData.error());
        }
        recordContentStorePhase("manifest_create", manifestCreateStart);

        auto ensureDedupedChunksPresent = [&]() -> Result<void> {
            // Now that ref_count >= 1 is committed in refs.db, GC can no longer delete these
            // chunks. Re-verify any chunk we skipped storing due to dedup in case GC removed a
            // zero-ref blob between our initial exists() probe and commitReferenceBatch().
            for (const std::size_t idx : dedupedChunkIndices) {
                const auto& chunk = chunks[idx];
                auto stillThere = storage_->exists(chunk.hash);
                if (!stillThere) {
                    return stillThere.error();
                }
                if (!stillThere.value()) {
                    auto restored =
                        storage_->store(chunk.hash, std::span<const std::byte>(chunk.data.data(),
                                                                               chunk.data.size()));
                    if (!restored) {
                        return restored.error();
                    }
                }
            }
            return {};
        };

        const auto manifestStoreStart = std::chrono::steady_clock::now();
        auto manifestHash = fileHash + ".manifest";
        refBatch.operations.push_back(
            {.type = storage::RefDelta::Type::IncrementManifest, .blockHash = manifestHash});
        auto manifestStoreResult =
            storage_->store(manifestHash, std::span<const std::byte>(manifestData.value()));
        if (!manifestStoreResult) {
            if (reconcileAmbiguousManifestStore(manifestHash, manifestData.value(),
                                                manifestStoreResult.error())) {
                auto commitResult2 = commitReferenceBatch(std::move(refBatch));
                if (!commitResult2) {
                    cleanupStoredObject(manifestHash);
                    return Result<StoreResult>(commitResult2.error());
                }
                if (auto verified = ensureDedupedChunksPresent(); !verified) {
                    return Result<StoreResult>(verified.error());
                }
                {
                    std::unique_lock lock(metadataMutex_);
                    metadataStore_[fileHash] = sanitizeStoredMetadata(metadata, fileHash, fileSize);
                }
                updateStats(bytesStored, bytesDeduped, 0, 1, 1, 0, 0);
                auto endTime = std::chrono::steady_clock::now();
                auto duration =
                    std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);
                return StoreResult{.contentHash = fileHash,
                                   .bytesStored = fileSize,
                                   .bytesDeduped = bytesDeduped,
                                   .duration = duration};
            }
            rollbackStore();
            return Result<StoreResult>(manifestStoreResult.error());
        }
        recordContentStorePhase("manifest_store", manifestStoreStart);

        // Commit references before metadata publication.
        const auto refCommitStart = std::chrono::steady_clock::now();
        auto commitResult = commitReferenceBatch(std::move(refBatch));
        if (!commitResult) {
            cleanupStoredObject(manifestHash);
            return Result<StoreResult>(commitResult.error());
        }
        recordContentStorePhase("ref_commit", refCommitStart);
        if (auto verified = ensureDedupedChunksPresent(); !verified) {
            return Result<StoreResult>(verified.error());
        }

        const auto metadataStatsStart = std::chrono::steady_clock::now();
        // Store manifest metadata only after durable data and refs commit.
        {
            std::unique_lock lock(metadataMutex_);
            metadataStore_[fileHash] = sanitizeStoredMetadata(metadata, fileHash, fileSize);
        }

        // Update statistics
        updateStats(bytesStored, bytesDeduped, 0, 1, 1, 0, 0);
        recordContentStorePhase("metadata_stats", metadataStatsStart);

        auto endTime = std::chrono::steady_clock::now();
        recordContentStorePhase("store_total", startTime);
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

        StoreResult result{.contentHash = fileHash,
                           .bytesStored = fileSize,
                           .bytesDeduped = bytesDeduped,
                           .duration = duration};

        spdlog::debug("Stored file {} with hash {}, dedup ratio: {:.2f}%", path.string(), fileHash,
                      result.dedupRatio() * 100);

        return result;
    }

    // File-based retrieve operation
    Result<RetrieveResult> retrieve(const std::string& hash,
                                    const std::filesystem::path& outputPath,
                                    ProgressCallback progress) override {
        auto startTime = std::chrono::steady_clock::now();

        // Validate hash format
        if (hash.length() != HASH_STRING_SIZE) {
            spdlog::error(
                "Invalid hash format for retrieve: expected {} characters, got {} for hash '{}'",
                HASH_STRING_SIZE, hash.length(), hash);
            return Result<RetrieveResult>(ErrorCode::InvalidArgument);
        }

        // Retrieve manifest. Small payloads accepted through storeBytes() are stored directly
        // under their content hash and intentionally have no manifest.
        auto manifestHash = hash + ".manifest";
        auto manifestResult = storage_->retrieve(manifestHash);
        if (!manifestResult) {
            const auto code = manifestResult.error().code;
            const bool manifestMissing = code == ErrorCode::FileNotFound ||
                                         code == ErrorCode::ChunkNotFound ||
                                         code == ErrorCode::NotFound;
            if (!manifestMissing) {
                return Result<RetrieveResult>(manifestResult.error());
            }

            auto directResult = storage_->retrieve(hash);
            if (!directResult) {
                return Result<RetrieveResult>(directResult.error());
            }
            const auto& bytes = directResult.value();
            if (crypto::SHA256Hasher::hash(std::span<const std::byte>(bytes)) != hash) {
                return Error{ErrorCode::HashMismatch,
                             "direct content bytes do not match the requested hash"};
            }

            std::ofstream output(outputPath, std::ios::binary | std::ios::trunc);
            if (!output) {
                return Error{ErrorCode::WriteError,
                             "failed to open output path for direct content"};
            }
            output.write(reinterpret_cast<const char*>(bytes.data()),
                         static_cast<std::streamsize>(bytes.size()));
            if (!output) {
                return Error{ErrorCode::WriteError, "failed to write direct content"};
            }
            output.close();
            if (!output) {
                return Error{ErrorCode::WriteError, "failed to finalize direct content output"};
            }

            ContentMetadata metadata;
            {
                std::shared_lock lock(metadataMutex_);
                auto it = metadataStore_.find(hash);
                if (it != metadataStore_.end()) {
                    metadata = it->second;
                    metadata.accessedAt = std::chrono::system_clock::now();
                }
            }
            if (progress) {
                ProgressReporter reporter(bytes.size());
                reporter.setCallback(progress);
                reporter.reportProgress(bytes.size());
            }
            updateStats(0, 0, bytes.size(), 0, 0, 1, 0);
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - startTime);
            return RetrieveResult{.found = true,
                                  .size = bytes.size(),
                                  .metadata = std::move(metadata),
                                  .duration = duration};
        }

        // Deserialize manifest
        auto manifest =
            manifestManager_->deserialize(std::span<const std::byte>(manifestResult.value()));
        if (!manifest) {
            return Result<RetrieveResult>(manifest.error());
        }

        // Setup progress reporting
        ProgressReporter reporter(manifest.value().fileSize);
        if (progress) {
            reporter.setCallback(progress);
        }

        // Create chunk provider implementation
        class ChunkProvider : public manifest::IChunkProvider {
        private:
            const storage::IStorageEngine* storage_;

        public:
            explicit ChunkProvider(const storage::IStorageEngine* storage) : storage_(storage) {}
            Result<std::vector<std::byte>> getChunk(const std::string& hash) const override {
                return storage_->retrieve(hash);
            }
        };
        ChunkProvider chunkProvider(storage_.get());

        // Reconstruct file
        auto reconstructResult =
            manifestManager_->reconstructFile(manifest.value(), outputPath, chunkProvider);
        if (!reconstructResult) {
            return Result<RetrieveResult>(reconstructResult.error());
        }

        // Get metadata
        ContentMetadata metadata;
        {
            std::shared_lock lock(metadataMutex_);
            auto it = metadataStore_.find(hash);
            if (it != metadataStore_.end()) {
                metadata = it->second;
                metadata.accessedAt = std::chrono::system_clock::now(); // Update access time
            }
        }

        // Update statistics
        updateStats(0, 0, manifest.value().fileSize, 0, 0, 1, 0);

        auto endTime = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

        RetrieveResult result{.found = true,
                              .size = manifest.value().fileSize,
                              .metadata = metadata,
                              .duration = duration};

        spdlog::debug("Retrieved file with hash {} to {}", hash, outputPath.string());

        return result;
    }

    // Stream-based store operation
    Result<StoreResult> storeStream(std::istream& stream, const ContentMetadata& metadata,
                                    ProgressCallback progress) override {
        static std::atomic<std::uint64_t> streamTempSeq{0};
        const auto seq = streamTempSeq.fetch_add(1, std::memory_order_relaxed);
        auto tempPath =
            config_.storagePath / "temp" /
            ("store_" +
             std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "_" +
             std::to_string(seq));
        yams::common::ensureDirectories(tempPath.parent_path());

        struct TempFileGuard {
            std::filesystem::path path;
            ~TempFileGuard() {
                std::error_code ec;
                std::filesystem::remove(path, ec);
            }
        } tempGuard{tempPath};

        // Write stream to temporary file
        {
            std::ofstream tempFile(tempPath, std::ios::binary);
            if (!tempFile) {
                return Result<StoreResult>(ErrorCode::PermissionDenied);
            }

            if (stream.peek() != std::istream::traits_type::eof()) {
                tempFile << stream.rdbuf();
            }
            tempFile.flush();
            if (!tempFile || stream.bad()) {
                return Result<StoreResult>(ErrorCode::IOError);
            }
        }

        // Store using file-based method
        return store(tempPath, metadata, progress);
    }

    // Stream-based retrieve operation
    Result<RetrieveResult> retrieveStream(const std::string& hash, std::ostream& output,
                                          ProgressCallback progress) override {
        static std::atomic<std::uint64_t> retrieveTempSeq{0};
        const auto seq = retrieveTempSeq.fetch_add(1, std::memory_order_relaxed);
        auto tempPath =
            config_.storagePath / "temp" /
            (hash + "_" +
             std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "_" +
             std::to_string(seq));
        yams::common::ensureDirectories(tempPath.parent_path());

        struct TempFileGuard {
            std::filesystem::path path;
            ~TempFileGuard() {
                std::error_code ec;
                std::filesystem::remove(path, ec);
            }
        } tempGuard{tempPath};

        // Retrieve to temporary file
        auto result = retrieve(hash, tempPath, progress);
        if (!result) {
            return result;
        }

        // Stream file to output
        std::ifstream tempFile(tempPath, std::ios::binary);
        if (!tempFile) {
            return Result<RetrieveResult>(ErrorCode::Unknown);
        }

        if (tempFile.peek() != std::ifstream::traits_type::eof()) {
            output << tempFile.rdbuf();
        }
        output.flush();
        if (!output || tempFile.bad()) {
            return Result<RetrieveResult>(ErrorCode::IOError);
        }

        return result;
    }

    // Content whose manifest already exists keeps that manifest's chunk layout. Every store is
    // one logical reference (remove() drops one per call and keeps the manifest while a chunk is
    // still referenced), so this adds a reference to each chunk the manifest lists instead of
    // chunking the content again: after a chunker change, a fresh cut would write a second chunk
    // set that no manifest points to. A listed chunk missing from storage is restored from the
    // source bytes at its manifest offset. Returns nullopt when there is no manifest.
    using RangeReader =
        std::function<Result<std::vector<std::byte>>(uint64_t offset, uint32_t size)>;
    struct ExistingManifest {
        manifest::Manifest manifest;
        std::vector<std::byte> bytes;
    };

    // The stored manifest for `hash`, or nullopt when the content is not stored yet.
    Result<std::optional<ExistingManifest>> loadExistingManifest(const std::string& hash,
                                                                 uint64_t size) {
        auto manifestBytes = storage_->retrieve(hash + ".manifest");
        if (!manifestBytes) {
            const auto code = manifestBytes.error().code;
            if (code == ErrorCode::FileNotFound || code == ErrorCode::ChunkNotFound ||
                code == ErrorCode::NotFound) {
                return std::optional<ExistingManifest>{};
            }
            return manifestBytes.error();
        }
        auto manifest =
            manifestManager_->deserialize(std::span<const std::byte>(manifestBytes.value()));
        if (!manifest) {
            return manifest.error();
        }
        if (manifest.value().fileSize != size) {
            return Error{ErrorCode::CorruptedData,
                         "Stored manifest for " + hash + " records a different size"};
        }
        return std::optional<ExistingManifest>{
            ExistingManifest{std::move(manifest).value(), std::move(manifestBytes).value()}};
    }

    // The source bytes of one manifest chunk, checked against the chunk's hash.
    static Result<std::vector<std::byte>> readManifestChunk(const manifest::ChunkRef& chunk,
                                                            const RangeReader& readRange) {
        auto bytes = readRange(chunk.offset, chunk.size);
        if (!bytes) {
            return bytes.error();
        }
        if (crypto::SHA256Hasher::hash(std::span<const std::byte>(bytes.value())) != chunk.hash) {
            return Error{ErrorCode::CorruptedData,
                         "Source bytes do not match manifest chunk " + chunk.hash};
        }
        return bytes;
    }

    static RangeReader fileRangeReader(const std::filesystem::path& path) {
        return [path](uint64_t offset, uint32_t size) -> Result<std::vector<std::byte>> {
            std::ifstream in(path, std::ios::binary);
            std::vector<std::byte> bytes(size);
            if (!in.seekg(static_cast<std::streamoff>(offset)) ||
                !in.read(reinterpret_cast<char*>(bytes.data()),
                         static_cast<std::streamsize>(size))) {
                return Error{ErrorCode::IOError, "Failed to read " + path.string() + " at offset " +
                                                     std::to_string(offset)};
            }
            return bytes;
        };
    }

    Result<std::optional<StoreResult>>
    storeAgainstExistingManifest(const std::string& hash, uint64_t size,
                                 const ContentMetadata& metadata, const RangeReader& readRange,
                                 std::chrono::steady_clock::time_point startTime) {
        auto existing = loadExistingManifest(hash, size);
        if (!existing) {
            return existing.error();
        }
        if (!existing.value()) {
            return std::optional<StoreResult>{};
        }
        const auto& manifest = existing.value()->manifest;

        const std::string manifestHash = hash + ".manifest";
        storage::RefTransactionBatch refBatch;
        refBatch.operations.reserve(manifest.chunks.size() + 2);
        std::vector<std::size_t> dedupedChunkIndices;
        uint64_t bytesStored = 0;
        uint64_t bytesDeduped = 0;
        for (std::size_t chunkIdx = 0; chunkIdx < manifest.chunks.size(); ++chunkIdx) {
            const auto& chunk = manifest.chunks[chunkIdx];
            auto exists = storage_->exists(chunk.hash);
            if (!exists) {
                return exists.error();
            }
            if (exists.value()) {
                bytesDeduped += chunk.size;
                dedupedChunkIndices.push_back(chunkIdx);
            } else {
                auto bytes = readManifestChunk(chunk, readRange);
                if (!bytes) {
                    return bytes.error();
                }
                if (auto stored =
                        storage_->store(chunk.hash, std::span<const std::byte>(bytes.value()));
                    !stored) {
                    return stored.error();
                }
                bytesStored += chunk.size;
            }
            auto blockSize = storage_->getBlockSize(chunk.hash);
            refBatch.operations.push_back(
                {.type = storage::RefDelta::Type::Increment,
                 .blockHash = chunk.hash,
                 .compressedSize = blockSize ? static_cast<size_t>(blockSize.value()) : chunk.size,
                 .uncompressedSize = chunk.size});
        }
        if (auto seedRes = appendManifestIncrements(refBatch, manifestHash, /*preexisting=*/true);
            !seedRes) {
            return seedRes.error();
        }
        if (auto committed = commitReferenceBatch(std::move(refBatch)); !committed) {
            return committed.error();
        }
        // Re-verify deduped chunks after ref_count >= 1 is committed so a concurrent GC run
        // cannot have deleted a zero-ref chunk between exists() and commitReferenceBatch().
        for (const std::size_t idx : dedupedChunkIndices) {
            const auto& chunk = manifest.chunks[idx];
            auto stillThere = storage_->exists(chunk.hash);
            if (!stillThere) {
                return stillThere.error();
            }
            if (!stillThere.value()) {
                auto bytes = readManifestChunk(chunk, readRange);
                if (!bytes) {
                    return bytes.error();
                }
                if (auto restored =
                        storage_->store(chunk.hash, std::span<const std::byte>(bytes.value()));
                    !restored) {
                    return restored.error();
                }
            }
        }
        {
            std::unique_lock lock(metadataMutex_);
            metadataStore_[hash] = sanitizeStoredMetadata(metadata, hash, size);
        }
        updateStats(bytesStored, bytesDeduped, 0, 1, 1, 0, 0);
        return std::optional<StoreResult>{
            StoreResult{.contentHash = hash,
                        .bytesStored = size,
                        .bytesDeduped = bytesDeduped,
                        .duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - startTime)}};
    }

    // Memory-based store operation
    Result<StoreResult> storeBytes(std::span<const std::byte> data,
                                   const ContentMetadata& metadata) override {
        auto startTime = std::chrono::steady_clock::now();

        const std::string dataHash = crypto::SHA256Hasher::hash(data);
        const std::scoped_lock contentLock(contentStripes_[contentStripe(dataHash)]);

        auto readDataRange = [data](uint64_t offset,
                                    uint32_t size) -> Result<std::vector<std::byte>> {
            if (offset > data.size() || size > data.size() - offset) {
                return Error{ErrorCode::CorruptedData, "Manifest chunk lies outside the data"};
            }
            auto range = data.subspan(static_cast<std::size_t>(offset), size);
            return std::vector<std::byte>(range.begin(), range.end());
        };
        if (auto existing = storeAgainstExistingManifest(dataHash, data.size(), metadata,
                                                         readDataRange, startTime);
            !existing) {
            return Result<StoreResult>(existing.error());
        } else if (existing.value()) {
            return *existing.value();
        }

        // For small data with no existing manifest, store directly without chunking while
        // still tracking persistent reference counts so duplicate stores and restarts remain safe.
        if (data.size() <= config_.chunkSize) {
            auto existedRes = storage_->exists(dataHash);
            if (!existedRes) {
                return Result<StoreResult>(existedRes.error());
            }
            const bool existed = existedRes.value();
            if (!existed) {
                auto storeResult = storage_->store(dataHash, data);
                if (!storeResult) {
                    return Result<StoreResult>(storeResult.error());
                }
            }

            if (refCounter_) {
                auto tx = refCounter_->beginTransaction();
                const size_t trackedSize = std::max<size_t>(1, data.size());
                tx->increment(dataHash, trackedSize, trackedSize);
                auto commitRes = tx->commit();
                if (!commitRes) {
                    tx->rollback();
                    return Result<StoreResult>(commitRes.error());
                }
                // Re-verify presence after ref_count >= 1 is committed in case GC collected a
                // previously zero-ref direct object between exists()/store() and tx->commit().
                auto stillThere = storage_->exists(dataHash);
                if (!stillThere) {
                    return Result<StoreResult>(stillThere.error());
                }
                if (!stillThere.value()) {
                    auto restored = storage_->store(dataHash, data);
                    if (!restored) {
                        return Result<StoreResult>(restored.error());
                    }
                }
            }

            // Store metadata
            {
                std::unique_lock lock(metadataMutex_);
                metadataStore_[dataHash] = metadata;
            }

            const uint64_t newBytes = existed ? 0 : data.size();
            const uint64_t dedupBytes = existed ? data.size() : 0;
            updateStats(newBytes, dedupBytes, 0, 1, 1, 0, 0);

            auto endTime = std::chrono::steady_clock::now();
            auto duration =
                std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

            return StoreResult{.contentHash = dataHash,
                               .bytesStored = data.size(),
                               .bytesDeduped = dedupBytes,
                               .duration = duration};
        }

        // For larger data, use in-memory chunking directly (avoid temp file I/O).
        // chunkDataLazy produces chunks with offset/size/hash but no data copy —
        // we reference the source buffer directly for storage.
        auto chunks = chunker_->chunkDataLazy(data);
        spdlog::debug("Data chunked into {} chunks (in-memory)", chunks.size());

        // Store chunks and track deduplication
        uint64_t bytesStored = 0;
        uint64_t bytesDeduped = 0;

        storage::RefTransactionBatch refBatch;
        refBatch.operations.reserve(chunks.size());
        std::vector<std::string> storedChunks;
        std::vector<std::size_t> dedupedChunkIndices;

        auto rollbackStore = []() {
            // Chunk objects are content-addressed — do not delete by hash on rollback.
        };

        for (std::size_t chunkIdx = 0; chunkIdx < chunks.size(); ++chunkIdx) {
            const auto& chunk = chunks[chunkIdx];
            // Check if chunk already exists
            auto existsResult = storage_->exists(chunk.hash);
            if (!existsResult) {
                rollbackStore();
                return Result<StoreResult>(existsResult.error());
            }

            if (existsResult.value()) {
                // Chunk already exists, just increment reference
                bytesDeduped += chunk.size;
                dedupedChunkIndices.push_back(chunkIdx);

                // Get on-disk (compressed) size for reference counting
                auto blockSizeResult = storage_->getBlockSize(chunk.hash);
                size_t compressedSize =
                    blockSizeResult ? static_cast<size_t>(blockSizeResult.value()) : chunk.size;

                refBatch.operations.push_back({.type = storage::RefDelta::Type::Increment,
                                               .blockHash = chunk.hash,
                                               .compressedSize = compressedSize,
                                               .uncompressedSize = chunk.size});
            } else {
                // Store new chunk — use source buffer subspan (lazy chunks have no data copy)
                auto storeResult =
                    storage_->store(chunk.hash, data.subspan(chunk.offset, chunk.size));
                if (!storeResult) {
                    rollbackStore();
                    return Result<StoreResult>(storeResult.error());
                }
                storedChunks.push_back(chunk.hash);

                bytesStored += chunk.size;

                // Get on-disk (compressed) size for reference counting
                auto blockSizeResult = storage_->getBlockSize(chunk.hash);
                size_t compressedSize =
                    blockSizeResult ? static_cast<size_t>(blockSizeResult.value()) : chunk.size;

                // Add initial reference with both compressed and uncompressed sizes
                refBatch.operations.push_back({.type = storage::RefDelta::Type::Increment,
                                               .blockHash = chunk.hash,
                                               .compressedSize = compressedSize,
                                               .uncompressedSize = chunk.size});
            }
        }

        // Create file info for manifest
        FileInfo fileInfo{.hash = dataHash,
                          .size = data.size(),
                          .mimeType = metadata.mimeType,
                          .createdAt = metadata.createdAt,
                          .originalName = metadata.name};

        auto manifestData = createSerializedManifest(fileInfo, chunks);
        if (!manifestData) {
            rollbackStore();
            return Result<StoreResult>(manifestData.error());
        }

        auto ensureDedupedChunksPresent = [&]() -> Result<void> {
            for (const std::size_t idx : dedupedChunkIndices) {
                const auto& chunk = chunks[idx];
                auto stillThere = storage_->exists(chunk.hash);
                if (!stillThere) {
                    return stillThere.error();
                }
                if (!stillThere.value()) {
                    auto restored =
                        storage_->store(chunk.hash, data.subspan(chunk.offset, chunk.size));
                    if (!restored) {
                        return restored.error();
                    }
                }
            }
            return {};
        };

        auto manifestHash = dataHash + ".manifest";
        refBatch.operations.push_back(
            {.type = storage::RefDelta::Type::IncrementManifest, .blockHash = manifestHash});
        auto manifestStoreResult =
            storage_->store(manifestHash, std::span<const std::byte>(manifestData.value()));
        if (!manifestStoreResult) {
            if (reconcileAmbiguousManifestStore(manifestHash, manifestData.value(),
                                                manifestStoreResult.error())) {
                auto commitResult2 = commitReferenceBatch(std::move(refBatch));
                if (!commitResult2) {
                    cleanupStoredObject(manifestHash);
                    return Result<StoreResult>(commitResult2.error());
                }
                if (auto verified = ensureDedupedChunksPresent(); !verified) {
                    return Result<StoreResult>(verified.error());
                }
                {
                    std::unique_lock lock(metadataMutex_);
                    metadataStore_[dataHash] = metadata;
                }
                updateStats(bytesStored, bytesDeduped, 0, 1, 1, 0, 0);
                auto endTime = std::chrono::steady_clock::now();
                auto duration =
                    std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);
                return StoreResult{.contentHash = dataHash,
                                   .bytesStored = data.size(),
                                   .bytesDeduped = bytesDeduped,
                                   .duration = duration};
            }
            rollbackStore();
            return Result<StoreResult>(manifestStoreResult.error());
        }

        // Commit references before metadata publication.
        auto commitResult = commitReferenceBatch(std::move(refBatch));
        if (!commitResult) {
            cleanupStoredObject(manifestHash);
            return Result<StoreResult>(commitResult.error());
        }
        if (auto verified = ensureDedupedChunksPresent(); !verified) {
            return Result<StoreResult>(verified.error());
        }

        // Store manifest metadata only after durable data and refs commit.
        {
            std::unique_lock lock(metadataMutex_);
            metadataStore_[dataHash] = metadata;
        }

        // Update statistics
        updateStats(bytesStored, bytesDeduped, 0, 1, 1, 0, 0);

        auto endTime = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

        StoreResult result{.contentHash = dataHash,
                           .bytesStored = data.size(),
                           .bytesDeduped = bytesDeduped,
                           .duration = duration};

        spdlog::debug("Stored data with hash {}, dedup ratio: {:.2f}%", dataHash,
                      result.dedupRatio() * 100);

        return result;
    }

    bool isDirectObjectLive(const std::string& hash) const {
        if (auto mfExists = storage_->exists(hash + ".manifest"); mfExists && mfExists.value()) {
            return true;
        }
        if (refCounter_) {
            if (auto rc = refCounter_->getRefCount(hash); rc && rc.value() > 0) {
                return true;
            }
        }
        std::shared_lock lock(metadataMutex_);
        return metadataStore_.contains(hash);
    }

    Result<RawContent> retrieveRaw(const std::string& hash) override {
        auto storageRes = storage_->retrieveRaw(hash);
        if (!storageRes) {
            return storageRes.error();
        }
        if (!isDirectObjectLive(hash)) {
            return Error{ErrorCode::NotFound, "Object not found"};
        }
        auto rawObj = std::move(storageRes).value();
        RawContent out;
        out.data = std::move(rawObj.data);
        if (rawObj.header) {
            out.header = rawObj.header;
        }
        return out;
    }

    std::future<Result<RawContent>> retrieveRawAsync(const std::string& hash) override {
        return std::async(std::launch::async, [this, hash]() { return retrieveRaw(hash); });
    }

    // Memory-based retrieve operation
    Result<std::vector<std::byte>> retrieveBytes(const std::string& hash) override {
        return retrieveBytesBounded(hash, std::numeric_limits<std::size_t>::max());
    }

    Result<std::vector<std::byte>> retrieveBytesPrefix(const std::string& hash,
                                                       std::size_t maxBytes) override {
        return retrieveBytesBounded(hash, maxBytes);
    }

    Result<std::vector<std::byte>> retrieveBytesBounded(const std::string& hash,
                                                        std::size_t maxBytes) {
        YAMS_ZONE_SCOPED_N("content_store::retrieve_bytes");
        if (maxBytes == 0) {
            return std::vector<std::byte>{};
        }

        // Fast path: in content-addressed storage, single-chunk and unchunked objects are stored
        // directly under their full-file SHA-256 hash. Checking direct storage first avoids a
        // manifest read + protobuf deserialize on every single-chunk document.
        if (auto dataResult = storage_->retrieve(hash); dataResult) {
            // Guard against resurrecting a zero-ref single-chunk object left on disk for GC after
            // remove() deleted its manifest.
            if (isDirectObjectLive(hash)) {
                auto data = std::move(dataResult.value());
                if (crypto::SHA256Hasher::hash(std::span<const std::byte>(data)) != hash) {
                    return Error{ErrorCode::HashMismatch,
                                 "direct content bytes do not match the requested hash"};
                }
                if (data.size() > maxBytes) {
                    data.resize(maxBytes);
                }
                updateStats(0, 0, data.size(), 0, 0, 1, 0);
                return data;
            }
        } else if (dataResult.error().code != ErrorCode::ChunkNotFound &&
                   dataResult.error().code != ErrorCode::FileNotFound &&
                   dataResult.error().code != ErrorCode::NotFound) {
            return dataResult.error();
        }

        auto manifestHash = hash + ".manifest";
        auto manifestResult = storage_->retrieve(manifestHash);
        if (!manifestResult) {
            return manifestResult.error();
        }

        auto manifest =
            manifestManager_->deserialize(std::span<const std::byte>(manifestResult.value()));
        if (!manifest) {
            return manifest.error();
        }

        std::vector<std::byte> reconstructed;
        const auto fileSize = manifest.value().fileSize;
        const std::size_t cap = std::min<std::size_t>(maxBytes, static_cast<std::size_t>(fileSize));
        reconstructed.reserve(cap);

        for (const auto& chunk : manifest.value().chunks) {
            if (reconstructed.size() >= maxBytes) {
                break;
            }
            auto chunkData = storage_->retrieve(chunk.hash);
            if (!chunkData) {
                spdlog::warn("Failed to retrieve chunk {} for hash {}", chunk.hash, hash);
                return chunkData.error();
            }
            const auto& bytes = chunkData.value();
            if (bytes.size() != chunk.size) {
                spdlog::error("Chunk {} size mismatch for hash {}: expected {}, got {}", chunk.hash,
                              hash, chunk.size, bytes.size());
                return Error{ErrorCode::CorruptedData,
                             "chunk size does not match manifest expectation"};
            }
            if (crypto::SHA256Hasher::hash(std::span<const std::byte>(bytes)) != chunk.hash) {
                spdlog::error("Chunk {} hash mismatch for hash {}", chunk.hash, hash);
                return Error{ErrorCode::HashMismatch,
                             "chunk content bytes do not match chunk hash"};
            }
            const std::size_t remaining = maxBytes - reconstructed.size();
            const std::size_t take = std::min<std::size_t>(bytes.size(), remaining);
            reconstructed.insert(reconstructed.end(), bytes.begin(),
                                 bytes.begin() + static_cast<std::ptrdiff_t>(take));
        }

        updateStats(0, 0, reconstructed.size(), 0, 0, 1, 0);
        return reconstructed;
    }

    // Check if content exists
    Result<bool> exists(const std::string& hash) const override {
        // First check for manifest (chunked content). Propagate non-InvalidArgument errors so
        // callers like cleanOrphanedMetadata() fail closed instead of treating I/O failures as
        // missing content.
        auto manifestRes = storage_->exists(hash + ".manifest");
        if (!manifestRes) {
            if (manifestRes.error().code != ErrorCode::InvalidArgument) {
                return manifestRes.error();
            }
        } else if (manifestRes.value()) {
            return true;
        }

        // Fallback: check for direct object (small unchunked items)
        auto objectRes = storage_->exists(hash);
        if (!objectRes) {
            // Treat invalid input as "not found" rather than surfacing an error.
            // This matches the typical semantics of an existence check and
            // avoids failing callers that probe with non-canonical ids.
            if (objectRes.error().code == ErrorCode::InvalidArgument) {
                return false;
            }
            // For other error conditions, propagate the error.
            return objectRes.error();
        }
        return objectRes.value();
    }

    // Remove content
    Result<bool> remove(const std::string& hash) override {
        const std::scoped_lock contentLock(contentStripes_[contentStripe(hash)]);
        // Retrieve manifest first
        auto manifestHash = hash + ".manifest";
        auto manifestResult = storage_->retrieve(manifestHash);
        if (!manifestResult) {
            const auto errorCode = manifestResult.error().code;
            const bool manifestMissing = errorCode == ErrorCode::FileNotFound ||
                                         errorCode == ErrorCode::ChunkNotFound ||
                                         errorCode == ErrorCode::NotFound;
            if (!manifestMissing) {
                if (errorCode == ErrorCode::InvalidArgument) {
                    return Result<bool>(false);
                }
                return manifestResult.error();
            }

            // Small storeBytes() payloads are stored directly under their content hash.
            // Use persistent refCounter_ counts when present (survives restart and prevents
            // premature deletion on duplicate stores); fall back to live in-memory metadata only
            // for legacy uncounted direct objects, never for zero-ref GC-pending chunks.
            bool hasPersistentRef = false;
            if (refCounter_) {
                auto rc = refCounter_->getRefCount(hash);
                if (!rc) {
                    return Result<bool>(rc.error());
                }
                hasPersistentRef = rc.value() > 0;
            }

            if (hasPersistentRef) {
                auto transaction = refCounter_->beginTransaction();
                transaction->decrement(hash);
                auto commitRes = transaction->commit();
                if (!commitRes) {
                    transaction->rollback();
                    return Result<bool>(commitRes.error());
                }
                auto remaining = refCounter_->getRefCount(hash);
                if (!remaining) {
                    return Result<bool>(remaining.error());
                }
                if (remaining.value() > 0) {
                    return Result<bool>(true);
                }
            } else {
                std::shared_lock lock(metadataMutex_);
                if (!metadataStore_.contains(hash)) {
                    return Result<bool>(false);
                }
            }

            auto directExists = storage_->exists(hash);
            if (!directExists) {
                return directExists.error();
            }
            if (!directExists.value()) {
                return Result<bool>(false);
            }
            if (auto removed = storage_->remove(hash); !removed) {
                return removed.error();
            }
            {
                std::unique_lock lock(metadataMutex_);
                metadataStore_.erase(hash);
            }
            updateStats(0, 0, 0, 0, 0, 0, 1);
            return Result<bool>(true);
        }

        // Deserialize manifest
        auto manifest =
            manifestManager_->deserialize(std::span<const std::byte>(manifestResult.value()));
        if (!manifest) {
            return Result<bool>(manifest.error());
        }

        // Check whether this manifest has a dedicated reference count in manifest_references
        // (independent of shared chunk refcounts).
        // - value > 0: tracked live manifest -> decrement chunks + manifest refcount.
        // - value == 0: chunks were already decremented in an earlier attempt whose physical
        //   manifest removal failed -> skip chunk decrements and only retry physical cleanup.
        // - nullopt: legacy pre-upgrade manifest (or test double without manifest tracking) ->
        //   decrement chunks and fall back to checking whether every chunk remains live.
        auto manifestRefBefore = refCounter_->getManifestRefCount(manifestHash);
        if (!manifestRefBefore) {
            return Result<bool>(manifestRefBefore.error());
        }
        const bool pendingPhysicalRemoval =
            manifestRefBefore.value().has_value() && manifestRefBefore.value().value() == 0;
        const bool trackedManifestRef =
            manifestRefBefore.value().has_value() && manifestRefBefore.value().value() > 0;

        if (!pendingPhysicalRemoval) {
            // Begin transaction
            auto transaction = refCounter_->beginTransaction();

            // Queue every decrement on the transaction so a failed commit cannot leak partial
            // reference-count updates.
            for (const auto& chunk : manifest.value().chunks) {
                transaction->decrement(chunk.hash);
            }
            if (trackedManifestRef) {
                transaction->decrementManifest(manifestHash);
            }

            // Commit the decrement so subsequent ref-count probes observe the new counts.
            // Physical chunk eviction is the garbage collector's job for blocks at zero refs.
            auto commitResult = transaction->commit();
            if (!commitResult) {
                transaction->rollback();
                return Result<bool>(commitResult.error());
            }

            bool stillReferenced = false;
            if (trackedManifestRef) {
                auto remainingManifestRefs = refCounter_->getManifestRefCount(manifestHash);
                if (!remainingManifestRefs) {
                    return Result<bool>(remainingManifestRefs.error());
                }
                stillReferenced = remainingManifestRefs.value().has_value() &&
                                  remainingManifestRefs.value().value() > 0;
            } else {
                // Legacy/untracked manifest fallback: a manifest can only still have another live
                // reference if EVERY one of its chunks still has ref_count > 0. If any unique chunk
                // dropped to zero, this manifest's last reference is gone and it must be removed so
                // GC cannot leave a dangling manifest behind.
                stillReferenced = !manifest.value().chunks.empty();
                for (const auto& chunk : manifest.value().chunks) {
                    auto refCount = refCounter_->getRefCount(chunk.hash);
                    if (!refCount) {
                        return Result<bool>(refCount.error());
                    }
                    if (refCount.value() == 0) {
                        stillReferenced = false;
                        break;
                    }
                }
            }
            if (stillReferenced) {
                spdlog::debug(
                    "Dropped one reference to content {}; still referenced, manifest kept", hash);
                return Result<bool>(true);
            }
        }

        // Last reference dropped (or retrying physical removal after a committed zero-ref state):
        // remove manifest first, then prune the zero-ref manifest_references row.
        auto removeResult = storage_->remove(manifestHash);
        if (!removeResult) {
            return Result<bool>(removeResult.error());
        }
        if (trackedManifestRef || pendingPhysicalRemoval) {
            auto cleanupRef = refCounter_->deleteManifestRef(manifestHash);
            if (!cleanupRef) {
                spdlog::warn("Removed manifest {} but failed to prune zero-ref row: {}",
                             manifestHash, cleanupRef.error().message);
            }
        }
        {
            std::unique_lock lock(metadataMutex_);
            metadataStore_.erase(hash);
        }

        updateStats(0, 0, 0, 0, 0, 0, 1);

        spdlog::info("Removed content with hash {}", hash);

        return Result<bool>(true);
    }

    // Get metadata
    Result<ContentMetadata> getMetadata(const std::string& hash) const override {
        std::shared_lock lock(metadataMutex_);
        auto it = metadataStore_.find(hash);
        if (it != metadataStore_.end()) {
            return Result<ContentMetadata>(it->second);
        }
        return Result<ContentMetadata>(ErrorCode::FileNotFound);
    }

    // Update metadata
    Result<void> updateMetadata(const std::string& hash, const ContentMetadata& metadata) override {
        // Verify content exists
        auto existsResult = exists(hash);
        if (!existsResult) {
            return Result<void>(existsResult.error());
        }

        if (!existsResult.value()) {
            return Result<void>(ErrorCode::FileNotFound);
        }

        std::unique_lock lock(metadataMutex_);
        metadataStore_[hash] = metadata;

        return Result<void>();
    }

    // Batch store operation
    std::vector<Result<StoreResult>>
    storeBatch(const std::vector<std::filesystem::path>& paths,
               const std::vector<ContentMetadata>& metadata) override {
        if (paths.empty()) {
            return {};
        }

        const auto batchTotalStart = std::chrono::steady_clock::now();
        const auto batchPrepareStart = std::chrono::steady_clock::now();
        std::vector<std::optional<PreparedBatchStore>> prepared(paths.size());
        std::vector<std::optional<Result<StoreResult>>> outcomes(paths.size());
        for (std::size_t i = 0; i < paths.size(); ++i) {
            auto item =
                prepareBatchStore(paths[i], i < metadata.size() ? metadata[i] : ContentMetadata{});
            if (!item) {
                outcomes[i] = item.error();
                continue;
            }
            prepared[i] = std::move(item).value();
        }
        std::set<std::size_t> stripes;
        for (const auto& item : prepared) {
            if (item) {
                stripes.insert(contentStripe(item->fileHash));
            }
        }
        std::vector<std::unique_lock<std::mutex>> contentLocks;
        contentLocks.reserve(stripes.size());
        for (const auto stripe : stripes) {
            contentLocks.emplace_back(contentStripes_[stripe]);
        }
        for (std::size_t i = 0; i < paths.size(); ++i) {
            if (!prepared[i]) {
                continue;
            }
            if (auto layout = prepareBatchLayout(*prepared[i], paths[i]); !layout) {
                outcomes[i] = layout.error();
                prepared[i].reset();
            }
        }
        recordContentStorePhase("batch_prepare", batchPrepareStart);

        std::vector<std::pair<std::string, std::vector<std::byte>>> chunkWrites;
        std::unordered_map<std::string, std::size_t> chunkWriteIndex;
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (!item) {
                continue;
            }
            for (auto& chunk : item->chunks) {
                auto exists = storage_->exists(chunk.hash);
                if (!exists) {
                    outcomes[i] = exists.error();
                    break;
                }
                if (exists.value() || chunkWriteIndex.contains(chunk.hash)) {
                    item->bytesDeduped += chunk.size;
                    continue;
                }
                chunkWriteIndex.emplace(chunk.hash, chunkWrites.size());
                chunkWrites.emplace_back(chunk.hash, std::move(chunk.data));
                item->bytesStored += chunk.size;
            }
        }

        std::vector<Result<uint64_t>> chunkWriteResults;
        const auto batchChunkStoreStart = std::chrono::steady_clock::now();
        if (!chunkWrites.empty()) {
            chunkWriteResults = storage_->storeBatchWithSizes(chunkWrites);
            if (chunkWriteResults.size() != chunkWrites.size()) {
                const Error error{ErrorCode::InternalError,
                                  "storage batch returned an invalid result count"};
                for (std::size_t i = 0; i < prepared.size(); ++i) {
                    if (prepared[i] && !outcomes[i]) {
                        outcomes[i] = error;
                    }
                }
            }
        }
        recordContentStorePhase("batch_chunk_store", batchChunkStoreStart);

        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (!item || outcomes[i]) {
                continue;
            }
            for (const auto& chunk : item->chunks) {
                std::size_t compressedSize = chunk.size;
                const auto write = chunkWriteIndex.find(chunk.hash);
                if (write != chunkWriteIndex.end()) {
                    if (write->second >= chunkWriteResults.size() ||
                        !chunkWriteResults[write->second]) {
                        outcomes[i] =
                            write->second < chunkWriteResults.size()
                                ? chunkWriteResults[write->second].error()
                                : Error{ErrorCode::InternalError, "missing storage batch result"};
                        break;
                    }
                    compressedSize =
                        static_cast<std::size_t>(chunkWriteResults[write->second].value());
                } else {
                    auto blockSize = storage_->getBlockSize(chunk.hash);
                    if (blockSize) {
                        compressedSize = static_cast<std::size_t>(blockSize.value());
                    }
                }
                item->refBatch.operations.push_back({.type = storage::RefDelta::Type::Increment,
                                                     .blockHash = chunk.hash,
                                                     .compressedSize = compressedSize,
                                                     .uncompressedSize = chunk.size});
            }
            if (!outcomes[i]) {
                if (auto manifestIncRes = appendManifestIncrements(
                        item->refBatch, item->manifestHash, item->manifestPreexisting);
                    !manifestIncRes) {
                    outcomes[i] = manifestIncRes.error();
                }
            }
        }

        std::vector<std::pair<std::string, std::vector<std::byte>>> manifestWrites;
        std::unordered_map<std::string, std::size_t> manifestWriteIndex;
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (!item || outcomes[i]) {
                continue;
            }
            auto [it, inserted] =
                manifestWriteIndex.emplace(item->manifestHash, manifestWrites.size());
            if (inserted) {
                manifestWrites.emplace_back(item->manifestHash, std::move(item->manifestData));
            } else {
                // Match sequential store semantics when identical content appears more than
                // once: the last request owns the durable manifest metadata.
                manifestWrites[it->second].second = std::move(item->manifestData);
            }
        }

        std::vector<Result<void>> manifestWriteResults;
        const auto batchManifestStoreStart = std::chrono::steady_clock::now();
        if (!manifestWrites.empty()) {
            manifestWriteResults = storage_->storeBatch(manifestWrites);
        }
        recordContentStorePhase("batch_manifest_store", batchManifestStoreStart);
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (!item || outcomes[i]) {
                continue;
            }
            const auto write = manifestWriteIndex.find(item->manifestHash);
            if (write == manifestWriteIndex.end() || write->second >= manifestWriteResults.size()) {
                outcomes[i] =
                    Error{ErrorCode::InternalError, "missing manifest storage batch result"};
                continue;
            }
            const auto& stored = manifestWriteResults[write->second];
            if (!stored && !reconcileAmbiguousManifestStore(item->manifestHash,
                                                            manifestWrites[write->second].second,
                                                            stored.error())) {
                outcomes[i] = stored.error();
            }
        }

        storage::RefTransactionBatch combinedRefs;
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (!item || outcomes[i]) {
                continue;
            }
            combinedRefs.operations.insert(combinedRefs.operations.end(),
                                           item->refBatch.operations.begin(),
                                           item->refBatch.operations.end());
        }

        const auto batchRefCommitStart = std::chrono::steady_clock::now();
        auto refsCommitted = commitReferenceBatch(std::move(combinedRefs));
        recordContentStorePhase("batch_ref_commit", batchRefCommitStart);
        if (!refsCommitted) {
            for (std::size_t i = 0; i < prepared.size(); ++i) {
                auto& item = prepared[i];
                if (!item || outcomes[i]) {
                    continue;
                }
                if (!item->manifestPreexisting) {
                    cleanupStoredObject(item->manifestHash);
                }
                outcomes[i] = refsCommitted.error();
            }
        } else {
            // Re-verify deduped chunks now that ref_count >= 1 is durable in refs.db, restoring
            // any chunk that a concurrent GC run evicted between exists() and commit.
            for (std::size_t i = 0; i < prepared.size(); ++i) {
                auto& item = prepared[i];
                if (!item || outcomes[i]) {
                    continue;
                }
                const auto readRange = fileRangeReader(paths[i]);
                for (const auto& chunk : item->chunks) {
                    if (chunkWriteIndex.contains(chunk.hash)) {
                        continue;
                    }
                    auto stillThere = storage_->exists(chunk.hash);
                    if (!stillThere) {
                        outcomes[i] = stillThere.error();
                        break;
                    }
                    if (!stillThere.value()) {
                        Result<void> restored;
                        if (!chunk.data.empty()) {
                            restored = storage_->store(
                                chunk.hash,
                                std::span<const std::byte>(chunk.data.data(), chunk.data.size()));
                        } else {
                            manifest::ChunkRef ref{.hash = chunk.hash,
                                                   .offset = chunk.offset,
                                                   .size = static_cast<uint32_t>(chunk.size)};
                            auto bytes = readManifestChunk(ref, readRange);
                            if (!bytes) {
                                outcomes[i] = bytes.error();
                                break;
                            }
                            restored = storage_->store(chunk.hash,
                                                       std::span<const std::byte>(bytes.value()));
                        }
                        if (!restored) {
                            outcomes[i] = restored.error();
                            break;
                        }
                    }
                }
            }

            const auto batchPublishStart = std::chrono::steady_clock::now();
            std::uint64_t totalStored = 0;
            std::uint64_t totalDeduped = 0;
            std::uint64_t storedDocuments = 0;
            std::unordered_set<std::string> attributedNewChunks;
            attributedNewChunks.reserve(chunkWriteIndex.size());
            for (std::size_t i = 0; i < prepared.size(); ++i) {
                auto& item = prepared[i];
                if (!item || outcomes[i]) {
                    continue;
                }
                item->bytesStored = 0;
                item->bytesDeduped = 0;
                for (const auto& chunk : item->chunks) {
                    if (chunkWriteIndex.contains(chunk.hash) &&
                        attributedNewChunks.insert(chunk.hash).second) {
                        item->bytesStored += chunk.size;
                    } else {
                        item->bytesDeduped += chunk.size;
                    }
                }
            }
            const auto finishedAt = std::chrono::steady_clock::now();
            {
                std::unique_lock lock(metadataMutex_);
                for (std::size_t i = 0; i < prepared.size(); ++i) {
                    auto& item = prepared[i];
                    if (!item || outcomes[i]) {
                        continue;
                    }
                    metadataStore_[item->fileHash] =
                        sanitizeStoredMetadata(item->metadata, item->fileHash, item->fileSize);
                    totalStored += item->bytesStored;
                    totalDeduped += item->bytesDeduped;
                    ++storedDocuments;
                    outcomes[i] = StoreResult{
                        .contentHash = item->fileHash,
                        .bytesStored = item->fileSize,
                        .bytesDeduped = item->bytesDeduped,
                        .duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                            finishedAt - item->startedAt)};
                }
            }
            if (storedDocuments > 0) {
                updateStats(totalStored, totalDeduped, 0, storedDocuments, storedDocuments, 0, 0);
            }
            recordContentStorePhase("batch_publish", batchPublishStart);
        }

        std::vector<Result<StoreResult>> results;
        results.reserve(paths.size());
        for (auto& outcome : outcomes) {
            if (outcome) {
                results.push_back(std::move(*outcome));
            } else {
                results.emplace_back(
                    Error{ErrorCode::InternalError, "batch store produced no result"});
            }
        }
        recordContentStorePhase("batch_total", batchTotalStart);
        return results;
    }

    // Batch remove operation
    std::vector<Result<bool>> removeBatch(const std::vector<std::string>& hashes) override {
        std::vector<Result<bool>> results;
        results.reserve(hashes.size());

        for (const auto& hash : hashes) {
            results.push_back(remove(hash));
        }

        return results;
    }

    ContentStoreStats getStats() const override {
        std::shared_lock lock(statsMutex_);
        ContentStoreStats currentStats = stats_;
        currentStats.retrieveOperations +=
            retrieveOperationsAtomic_.load(std::memory_order_relaxed);

        if (currentStats.totalObjects == 0 || currentStats.totalBytes == 0) {
            auto storageStats = storage_->getStats();
            if (storageStats.totalObjects > 0) {
                currentStats.totalObjects = storageStats.totalObjects.load();
                currentStats.totalBytes = storageStats.totalBytes.load();
            }
        }

        // Get unique block count and total bytes from reference counter
        if (refCounter_) {
            auto refStats = refCounter_->getStats();
            if (refStats) {
                currentStats.uniqueBlocks = refStats.value().totalBlocks;
                // Use ref counter's byte count if we don't have one
                if (currentStats.totalBytes == 0 && refStats.value().totalBytes > 0) {
                    currentStats.totalBytes = refStats.value().totalBytes;
                }
                // Get uncompressed bytes from persistent storage
                currentStats.totalUncompressedBytes = refStats.value().totalUncompressedBytes;
            }
        }

        return currentStats;
    }

    [[nodiscard]] std::optional<compression::CompressionStats>
    getCompressionStats() const override {
        if (const auto* compressed =
                dynamic_cast<const storage::CompressedStorageEngine*>(storage_.get())) {
            return compressed->getCompressionStats();
        }
        return std::nullopt;
    }

    // Check health
    HealthStatus checkHealth() const override {
        HealthStatus status;
        status.lastCheck = std::chrono::system_clock::now();

        // Check storage engine
        [[maybe_unused]] auto storageStats = storage_->getStats();

        // Probe daemon-local capacity through the configured seam. This keeps tests deterministic
        // and avoids confusing remote object-store capacity with the daemon's local filesystem.
        auto diskPressure =
            storage::inspectDiskPressure(config_.storagePath, diskPressure_, diskSpaceProbe_);
        if (!diskPressure) {
            status.errors.push_back("Unable to determine storage disk pressure: " +
                                    diskPressure.error().message);
            status.isHealthy = false;
        } else if (diskPressure.value().level == storage::DiskPressureLevel::Emergency) {
            status.errors.push_back("Critical: storage emergency reserve reached");
            status.isHealthy = false;
        } else if (diskPressure.value().level == storage::DiskPressureLevel::Warning) {
            status.warnings.push_back("Warning: storage free space below configured threshold");
        } else if (diskPressure.value().level == storage::DiskPressureLevel::Unknown) {
            status.errors.push_back("Unable to classify storage disk pressure");
            status.isHealthy = false;
        }

        // Check if storage path is accessible
        if (!std::filesystem::exists(config_.storagePath)) {
            status.errors.push_back("Storage path does not exist");
            status.isHealthy = false;
        }

        if (status.isHealthy && status.warnings.empty()) {
            status.status = "Healthy";
        } else if (status.isHealthy) {
            status.status = "Healthy with warnings";
        } else {
            status.status = "Unhealthy";
        }

        return status;
    }

    // Verify integrity
    Result<void> verify(ProgressCallback progress) override {
        spdlog::info("Starting content store verification");

        size_t checkedItems = 0;
        size_t errors = 0;

        auto fail = [&errors](const std::string& message) {
            ++errors;
            spdlog::warn("Content store verification failed: {}", message);
        };

        if (auto* concreteStorage = dynamic_cast<storage::StorageEngine*>(storage_.get())) {
            auto storageVerify = concreteStorage->verify();
            if (!storageVerify && storageVerify.error().code != ErrorCode::NotSupported) {
                fail("storage engine object verification failed: " + storageVerify.error().message);
            }
        }

        if (auto* concreteRefCounter =
                dynamic_cast<storage::ReferenceCounter*>(refCounter_.get())) {
            auto refIntegrity = concreteRefCounter->verifyIntegrity();
            if (!refIntegrity || !refIntegrity.value()) {
                fail("reference counter integrity check failed");
            }
        }

        std::vector<std::string> knownHashes;
        {
            std::shared_lock lock(metadataMutex_);
            knownHashes.reserve(metadataStore_.size());
            for (const auto& [hash, _] : metadataStore_) {
                knownHashes.push_back(hash);
            }
        }

        for (const auto& hash : knownHashes) {
            ++checkedItems;
            if (progress) {
                Progress p;
                p.bytesProcessed = checkedItems;
                p.totalBytes = knownHashes.size();
                p.percentage = knownHashes.empty() ? 100.0
                                                   : (static_cast<double>(checkedItems) * 100.0 /
                                                      static_cast<double>(knownHashes.size()));
                p.currentOperation = "verify";
                progress(p);
            }

            const auto manifestHash = hash + ".manifest";
            auto manifestExists = storage_->exists(manifestHash);
            if (!manifestExists) {
                fail("manifest existence check failed for " + hash + ": " +
                     manifestExists.error().message);
                continue;
            }

            if (!manifestExists.value()) {
                auto direct = storage_->retrieve(hash);
                if (!direct) {
                    fail("direct object missing for " + hash + ": " + direct.error().message);
                    continue;
                }
                const auto actualHash = crypto::SHA256Hasher::hash(
                    std::span<const std::byte>(direct.value().data(), direct.value().size()));
                if (actualHash != hash) {
                    fail("direct object hash mismatch for " + hash + ": calculated " + actualHash);
                }
                continue;
            }

            auto manifestBytes = storage_->retrieve(manifestHash);
            if (!manifestBytes) {
                fail("manifest retrieve failed for " + hash + ": " + manifestBytes.error().message);
                continue;
            }

            auto manifest = manifestManager_->deserialize(std::span<const std::byte>(
                manifestBytes.value().data(), manifestBytes.value().size()));
            if (!manifest) {
                fail("manifest deserialize failed for " + hash + ": " + manifest.error().message);
                continue;
            }

            auto validManifest = manifestManager_->validateManifest(manifest.value());
            if (!validManifest || !validManifest.value()) {
                fail("manifest validation failed for " + hash);
                continue;
            }

            if (manifest.value().fileHash != hash) {
                fail("manifest file hash mismatch for " + hash + ": manifest has " +
                     manifest.value().fileHash);
                continue;
            }

            crypto::SHA256Hasher reconstructedHasher;
            reconstructedHasher.init();
            uint64_t reconstructedSize = 0;

            for (const auto& chunk : manifest.value().chunks) {
                auto exists = storage_->exists(chunk.hash);
                if (!exists || !exists.value()) {
                    fail("chunk missing for " + hash + ": " + chunk.hash);
                    continue;
                }

                auto chunkBytes = storage_->retrieve(chunk.hash);
                if (!chunkBytes) {
                    fail("chunk retrieve failed for " + chunk.hash + ": " +
                         chunkBytes.error().message);
                    continue;
                }
                if (chunkBytes.value().size() != chunk.size) {
                    fail("chunk size mismatch for " + chunk.hash);
                    continue;
                }

                const auto chunkSpan = std::span<const std::byte>(chunkBytes.value().data(),
                                                                  chunkBytes.value().size());
                const auto actualChunkHash = crypto::SHA256Hasher::hash(chunkSpan);
                if (actualChunkHash != chunk.hash) {
                    fail("chunk hash mismatch for " + chunk.hash + ": calculated " +
                         actualChunkHash);
                    continue;
                }

                auto refCount = refCounter_->getRefCount(chunk.hash);
                if (!refCount || refCount.value() == 0) {
                    fail("chunk has no reference count for " + chunk.hash);
                    continue;
                }

                reconstructedHasher.update(chunkSpan);
                reconstructedSize += chunkSpan.size();
            }

            if (reconstructedSize != manifest.value().fileSize) {
                fail("reconstructed size mismatch for " + hash);
                continue;
            }

            const auto reconstructedHash = reconstructedHasher.finalize();
            if (reconstructedHash != hash) {
                fail("reconstructed content hash mismatch for " + hash + ": calculated " +
                     reconstructedHash);
            }
        }

        spdlog::info("Content store verification complete: {} known objects checked, {} errors",
                     checkedItems, errors);
        return errors == 0 ? Result<void>{} : Result<void>(ErrorCode::CorruptedData);
    }

    // Compact storage
    Result<void> compact([[maybe_unused]] ProgressCallback progress) override {
        spdlog::info("Starting content store compaction");

        // Delegate to storage engine (cast to concrete type)
        if (auto* concreteStorage = dynamic_cast<storage::StorageEngine*>(storage_.get())) {
            return concreteStorage->compact();
        }

        return Result<void>(
            Error{ErrorCode::NotSupported, "Compact not supported by this storage engine"});
    }

    // Garbage collection
    Result<void> garbageCollect([[maybe_unused]] ProgressCallback progress) override {
        spdlog::debug("Starting garbage collection");

        // Cast to concrete types for GarbageCollector access
        auto* concreteRefCounter = dynamic_cast<storage::ReferenceCounter*>(refCounter_.get());
        auto* concreteStorage = dynamic_cast<storage::StorageEngine*>(storage_.get());

        if (!concreteRefCounter || !concreteStorage) {
            spdlog::warn("Garbage collection not supported: requires concrete ReferenceCounter and "
                         "StorageEngine implementations");
            return Result<void>();
        }

        // Create GarbageCollector and run collection
        storage::GCOptions gcOptions;
        gcOptions.maxBlocksPerRun = 1000;
        gcOptions.minAgeSeconds = static_cast<size_t>(config_.gcInterval.count());
        gcOptions.dryRun = false;

        if (progress) {
            gcOptions.progressCallback = [&progress](const std::string& /*hash*/, size_t count) {
                Progress p;
                p.bytesProcessed = count;
                p.totalBytes = 0; // Unknown total
                p.percentage = 0.0;
                p.currentOperation = "garbage_collection";
                progress(p);
            };
        }

        auto gc = storage::createGarbageCollector(*concreteRefCounter, *concreteStorage);
        auto result = gc->collect(gcOptions);

        if (!result) {
            spdlog::error("Garbage collection failed");
            return Result<void>(result.error());
        }

        const auto& stats = result.value();
        spdlog::debug(
            "Garbage collection complete: {} blocks scanned, {} deleted, {} bytes reclaimed",
            stats.blocksScanned, stats.blocksDeleted, stats.bytesReclaimed);

        // Update our stats
        if (stats.blocksDeleted > 0) {
            updateStats(0, 0, 0, 0, 0, 0, stats.blocksDeleted);
        }

        return Result<void>();
    }

    void releaseIdleMemory() override {
        if (refCounter_) {
            (void)refCounter_->releaseIdleMemory();
        }
    }

private:
    struct PreparedBatchStore {
        std::chrono::steady_clock::time_point startedAt;
        ContentMetadata metadata;
        std::string fileHash;
        std::uint64_t fileSize{0};
        // Single-read fast path for small files (0 < fileSize <= minChunkSize) with RabinChunker:
        // avoids reading and SHA-256 hashing the same file twice across prepareBatchStore and
        // prepareBatchLayout.
        std::vector<std::byte> inlineBytes;
        std::vector<chunking::Chunk> chunks;
        std::string manifestHash;
        std::vector<std::byte> manifestData;
        // The manifest was already stored before this batch: a failed batch must not delete it.
        bool manifestPreexisting{false};
        storage::RefTransactionBatch refBatch;
        std::uint64_t bytesStored{0};
        std::uint64_t bytesDeduped{0};
    };

    // Components
    std::shared_ptr<storage::IStorageEngine> storage_;
    std::shared_ptr<chunking::IChunker> chunker_;
    std::shared_ptr<crypto::IHasher> hasher_;
    std::shared_ptr<manifest::IManifestManager> manifestManager_;
    std::shared_ptr<storage::IReferenceCounter> refCounter_;
    std::unique_ptr<storage::RefCounterWriter> refWriter_;
    ContentStoreConfig config_;
    storage::DiskPressurePolicy diskPressure_{};
    storage::DiskSpaceProbe diskSpaceProbe_;

    // Metadata storage (in-memory for now)
    mutable std::shared_mutex metadataMutex_;

    // store(), storeBytes(), storeBatch() and remove() of one content hash run one at a time:
    // each reads the manifest, changes chunk references and then keeps or deletes the manifest,
    // and interleaving those steps can leave referenced chunks without a manifest. Striped by
    // hash so unrelated content does not contend; a batch locks its stripes in index order.
    static constexpr std::size_t kContentStripes = 256;
    std::array<std::mutex, kContentStripes> contentStripes_;
    static std::size_t contentStripe(const std::string& hash) {
        return std::hash<std::string>{}(hash) % kContentStripes;
    }
    std::unordered_map<std::string, ContentMetadata> metadataStore_;

    // Statistics
    mutable std::shared_mutex statsMutex_;
    ContentStoreStats stats_;
    std::atomic<uint64_t> retrieveOperationsAtomic_{0};

    Result<PreparedBatchStore> prepareBatchStore(const std::filesystem::path& path,
                                                 ContentMetadata metadata) {
        PreparedBatchStore prepared;
        prepared.startedAt = std::chrono::steady_clock::now();
        prepared.metadata = std::move(metadata);

        if (!std::filesystem::exists(path)) {
            return Error{ErrorCode::FileNotFound, "file not found: " + path.string()};
        }
        prepared.fileSize = std::filesystem::file_size(path);

        const auto trustedHint = prepared.metadata.tags.find(std::string{kTrustedHashHintTag});
        if (trustedHint != prepared.metadata.tags.end() && trustedHint->second == "1" &&
            !prepared.metadata.contentHash.empty() && prepared.metadata.size == prepared.fileSize) {
            bool mtimeMatches = true;
            const auto mtimeIt = prepared.metadata.tags.find(std::string{kHashHintMtimeNsTag});
            if (mtimeIt != prepared.metadata.tags.end()) {
                std::error_code ec;
                const auto currentMtime = std::filesystem::last_write_time(path, ec);
                const auto expectedMtime = parseInt64(mtimeIt->second);
                mtimeMatches = !ec && expectedMtime && *expectedMtime == fileTimeNs(currentMtime);
            }
            if (mtimeMatches) {
                prepared.fileHash = prepared.metadata.contentHash;
            }
        }
        if (prepared.fileHash.empty()) {
            const auto* rabinChunker = dynamic_cast<const chunking::RabinChunker*>(chunker_.get());
            if (rabinChunker && prepared.fileSize > 0 &&
                prepared.fileSize <= rabinChunker->getConfig().minChunkSize) {
                std::ifstream file(path, std::ios::binary);
                if (!file) {
                    return Error{ErrorCode::IOError, "failed to open file: " + path.string()};
                }
                std::vector<std::byte> bytes(static_cast<std::size_t>(prepared.fileSize));
                file.read(reinterpret_cast<char*>(bytes.data()),
                          static_cast<std::streamsize>(bytes.size()));
                if (!file || static_cast<std::size_t>(file.gcount()) != bytes.size()) {
                    return Error{ErrorCode::IOError, "failed to read file: " + path.string()};
                }
                prepared.fileHash = crypto::SHA256Hasher::hash(bytes);
                prepared.inlineBytes = std::move(bytes);
            } else {
                auto fileHasher = crypto::createSHA256Hasher();
                prepared.fileHash = fileHasher->hashFile(path);
            }
        }

        return prepared;
    }

    // Second half of batch preparation, run with the item's content stripe held: choose the
    // chunk layout and build the manifest.
    Result<void> prepareBatchLayout(PreparedBatchStore& prepared,
                                    const std::filesystem::path& path) {
        // Stored content keeps its manifest's chunk layout (see storeAgainstExistingManifest):
        // the batch then adds one reference per listed chunk and rewrites nothing.
        auto existing = loadExistingManifest(prepared.fileHash, prepared.fileSize);
        if (!existing) {
            return existing.error();
        }
        if (existing.value()) {
            std::vector<std::byte>().swap(prepared.inlineBytes);
            const auto readRange = fileRangeReader(path);
            prepared.chunks.reserve(existing.value()->manifest.chunks.size());
            for (const auto& ref : existing.value()->manifest.chunks) {
                chunking::Chunk chunk{.data = {},
                                      .hash = ref.hash,
                                      .offset = static_cast<size_t>(ref.offset),
                                      .size = ref.size};
                auto stored = storage_->exists(ref.hash);
                if (!stored) {
                    return stored.error();
                }
                if (!stored.value()) {
                    auto bytes = readManifestChunk(ref, readRange);
                    if (!bytes) {
                        return bytes.error();
                    }
                    chunk.data = std::move(bytes).value();
                }
                prepared.chunks.push_back(std::move(chunk));
            }
            prepared.manifestHash = prepared.fileHash + ".manifest";
            prepared.manifestData = std::move(existing.value()->bytes);
            prepared.manifestPreexisting = true;
            prepared.refBatch.operations.reserve(prepared.chunks.size());
            return {};
        }

        if (!prepared.inlineBytes.empty()) {
            prepared.chunks.reserve(1);
            prepared.chunks.push_back(chunking::Chunk{.data = std::move(prepared.inlineBytes),
                                                      .hash = prepared.fileHash,
                                                      .offset = 0,
                                                      .size = prepared.fileSize});
        } else {
            try {
                prepared.chunks = chunker_->chunkFile(path);
            } catch (const std::exception& e) {
                return Error{ErrorCode::InternalError,
                             "failed to chunk file: " + std::string(e.what())};
            } catch (...) {
                return Error{ErrorCode::InternalError, "failed to chunk file: unknown error"};
            }
        }

        FileInfo fileInfo{.hash = prepared.fileHash,
                          .size = prepared.fileSize,
                          .mimeType = prepared.metadata.mimeType,
                          .createdAt = prepared.metadata.createdAt,
                          .originalName = prepared.metadata.name.empty() ? path.filename().string()
                                                                         : prepared.metadata.name};
        auto manifest = createSerializedManifest(fileInfo, prepared.chunks);
        if (!manifest) {
            return manifest.error();
        }
        prepared.manifestHash = prepared.fileHash + ".manifest";
        prepared.manifestData = std::move(manifest).value();
        prepared.refBatch.operations.reserve(prepared.chunks.size());
        return {};
    }

    // Update statistics
    void updateStats(uint64_t bytesStored, uint64_t bytesDeduped,
                     [[maybe_unused]] uint64_t bytesRetrieved, uint64_t objectsAdded,
                     uint64_t storeOps, uint64_t retrieveOps, uint64_t deleteOps) {
        if (bytesStored == 0 && bytesDeduped == 0 && objectsAdded == 0 && storeOps == 0 &&
            deleteOps == 0 && retrieveOps > 0) {
            retrieveOperationsAtomic_.fetch_add(retrieveOps, std::memory_order_relaxed);
            return;
        }
        std::unique_lock lock(statsMutex_);
        stats_.totalBytes += bytesStored;
        stats_.deduplicatedBytes += bytesDeduped;
        stats_.totalObjects += objectsAdded;
        stats_.storeOperations += storeOps;
        stats_.retrieveOperations += retrieveOps;
        stats_.deleteOperations += deleteOps;
        stats_.lastOperation = std::chrono::system_clock::now();
    }

    Result<std::vector<std::byte>>
    createSerializedManifest(const FileInfo& fileInfo, std::span<const chunking::Chunk> chunks) {
        std::vector<manifest::ChunkRef> chunkRefs;
        chunkRefs.reserve(chunks.size());
        for (const auto& chunk : chunks) {
            chunkRefs.push_back({chunk.hash, chunk.offset, static_cast<uint32_t>(chunk.size)});
        }

        auto manifestResult = manifestManager_->createManifest(fileInfo, chunkRefs);
        if (!manifestResult) {
            return Result<std::vector<std::byte>>(manifestResult.error());
        }

        auto manifestData = manifestManager_->serialize(manifestResult.value());
        if (!manifestData) {
            return Result<std::vector<std::byte>>(manifestData.error());
        }

        return manifestData.value();
    }

    Result<void> appendManifestIncrements(storage::RefTransactionBatch& batch,
                                          const std::string& manifestHash, bool preexisting) {
        if (preexisting && refCounter_) {
            auto current = refCounter_->getManifestRefCount(manifestHash);
            if (!current) {
                return current.error();
            }
            if (!current.value().has_value()) {
                // Legacy pre-upgrade manifest has no manifest_references row (or test double
                // does not support manifest refcounts). Leave it untracked rather than guessing
                // a baseline count so remove() stays on the ALL(chunk.refCount > 0) fallback
                // until drained or rebuildReferenceDatabase() runs. Note: a row with ref_count=0
                // represents pending physical removal and is resurrected 0 -> 1 below.
                return {};
            }
        }
        batch.operations.push_back(
            {.type = storage::RefDelta::Type::IncrementManifest, .blockHash = manifestHash});
        return {};
    }

    Result<void> commitReferenceBatch(storage::RefTransactionBatch batch) {
        if (batch.operations.empty()) {
            return {};
        }
        if (refWriter_) {
            const auto submitStart = std::chrono::steady_clock::now();
            auto future = refWriter_->submit(std::move(batch));
            recordContentStorePhase("ref_submit", submitStart);

            const auto waitStart = std::chrono::steady_clock::now();
            auto result = future.get();
            recordContentStorePhase("ref_future_wait", waitStart);
            return result;
        }

        auto transaction = refCounter_->beginTransaction();
        if (!transaction) {
            return Result<void>(ErrorCode::TransactionFailed);
        }
        for (const auto& op : batch.operations) {
            switch (op.type) {
                case storage::RefDelta::Type::Increment:
                    transaction->increment(op.blockHash, op.compressedSize, op.uncompressedSize);
                    break;
                case storage::RefDelta::Type::Decrement:
                    transaction->decrement(op.blockHash);
                    break;
                case storage::RefDelta::Type::Prune:
                    transaction->pruneReference(op.blockHash);
                    break;
                case storage::RefDelta::Type::IncrementManifest:
                    transaction->incrementManifest(op.blockHash);
                    break;
                case storage::RefDelta::Type::DecrementManifest:
                    transaction->decrementManifest(op.blockHash);
                    break;
            }
        }
        auto result = transaction->commit();
        if (!result) {
            transaction->rollback();
        }
        return result;
    }

    void cleanupStoredObjects(std::span<const std::string> hashes) {
        for (auto it = hashes.rbegin(); it != hashes.rend(); ++it) {
            cleanupStoredObject(*it);
        }
    }

    void cleanupStoredObject(const std::string& hash) {
        auto removed = storage_->remove(hash);
        if (!removed) {
            spdlog::warn("Failed to clean up partial store object {}: {}", hash,
                         removed.error().message);
        }
    }

    bool reconcileAmbiguousManifestStore(const std::string& manifestHash,
                                         const std::vector<std::byte>& intendedBytes,
                                         const Error& storeError) {
        if (storeError.code != ErrorCode::NetworkError && storeError.code != ErrorCode::Timeout) {
            return false;
        }

        auto retrieved = storage_->retrieve(manifestHash);
        if (!retrieved) {
            return false;
        }

        if (retrieved.value().size() != intendedBytes.size() ||
            !std::equal(retrieved.value().begin(), retrieved.value().end(),
                        intendedBytes.begin())) {
            cleanupStoredObject(manifestHash);
            return false;
        }

        spdlog::info("Reconciled ambiguous manifest store for {}", manifestHash);
        return true;
    }
};

// Factory function implementation
std::unique_ptr<IContentStore> createContentStore(
    std::shared_ptr<storage::IStorageEngine> storage, std::shared_ptr<chunking::IChunker> chunker,
    std::shared_ptr<crypto::IHasher> hasher,
    std::shared_ptr<manifest::IManifestManager> manifestManager,
    std::shared_ptr<storage::IReferenceCounter> refCounter, const ContentStoreConfig& config,
    const storage::DiskPressurePolicy& diskPressure, storage::DiskSpaceProbe diskSpaceProbe) {
    return std::make_unique<ContentStore>(std::move(storage), std::move(chunker), std::move(hasher),
                                          std::move(manifestManager), std::move(refCounter), config,
                                          diskPressure, std::move(diskSpaceProbe));
}

} // namespace yams::api
