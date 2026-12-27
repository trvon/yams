// SPDX-License-Identifier: GPL-3.0-or-later
// File-loss, crash-consistency, and storage integrity baseline tests.
// Covers:
//   1. StorageEngine::store() healing pre-existing 0-byte / corrupted CAS objects.
//   2. ContentStore::store(path) rejecting TOCTOU hash/chunk mismatches instead of writing a
//      corrupt manifest.
//   3. ManifestManager::reconstructFile() atomicity on mid-stream chunk failure (no partial file).
//   4. Multi-MB (4 MiB) compressed & uncompressed mid-chunk bit-rot detection across
//      retrieveBytes(), retrieveStream(), and StorageEngine::verify().
//   5. Real POSIX fork() + SIGKILL mid-batch crash recovery preserving 100% of committed files.
//   6. ConnectionPool enforcing PRAGMA synchronous = FULL when WAL is disabled.

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include <yams/api/content_store_builder.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/connection_pool.h>
#include <yams/storage/storage_engine.h>

#include "../../common/test_helpers_catch2.h"

using namespace yams;
using namespace yams::api;
using namespace yams::storage;

namespace {

std::vector<std::byte> makeDeterministicBytes(std::size_t size, std::uint8_t seed) {
    std::vector<std::byte> out(size);
    // Mix repeating compressible runs with deterministic position tags so Zstd compresses well
    // while every chunk still has a unique SHA-256 hash.
    for (std::size_t i = 0; i < size; ++i) {
        const std::size_t block = i / 4096;
        const std::size_t off = i % 4096;
        const std::uint8_t v = (off < 16)
                                   ? static_cast<std::uint8_t>((block * 31 + seed + off) & 0xFF)
                                   : static_cast<std::uint8_t>('a' + ((off / 64 + seed) % 26));
        out[i] = static_cast<std::byte>(v);
    }
    return out;
}

std::filesystem::path objectFilePath(const std::filesystem::path& storageRoot,
                                     const std::string& hash) {
    return storageRoot / "objects" / hash.substr(0, 2) / hash.substr(2);
}

class StorageEngineChunkProvider : public manifest::IChunkProvider {
public:
    explicit StorageEngineChunkProvider(StorageEngine& engine) : engine_(engine) {}
    Result<std::vector<std::byte>> getChunk(const std::string& hash) const override {
        return engine_.retrieve(hash);
    }

private:
    StorageEngine& engine_;
};

} // namespace

TEST_CASE("StorageEngine::store heals pre-existing 0-byte and corrupted CAS objects",
          "[storage][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_heal_corrupt_");
    StorageConfig cfg{
        .basePath = tmp.path(), .shardDepth = 2, .mutexPoolSize = 16, .verifyReads = true};
    StorageEngine engine(cfg);

    const auto payload = makeDeterministicBytes(8192, 7);
    auto hasher = crypto::createSHA256Hasher();
    const auto hash = hasher->hash(payload);

    REQUIRE(engine.store(hash, payload).has_value());
    const auto objPath = objectFilePath(tmp.path(), hash);
    REQUIRE(std::filesystem::exists(objPath));

    SECTION("0-byte truncated existing object is healed on re-store") {
        {
            std::ofstream trunc(objPath, std::ios::binary | std::ios::trunc);
            REQUIRE(trunc.is_open());
        }
        REQUIRE(std::filesystem::file_size(objPath) == 0);

        REQUIRE(engine.store(hash, payload).has_value());
        REQUIRE(std::filesystem::file_size(objPath) == payload.size());

        auto retrieved = engine.retrieve(hash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value() == payload);
        CHECK(engine.verify().has_value());
    }

    SECTION("bit-flipped existing object is healed on re-store when verifyReads is enabled") {
        {
            std::fstream f(objPath, std::ios::binary | std::ios::in | std::ios::out);
            REQUIRE(f.is_open());
            char b = 0;
            f.seekg(128);
            f.read(&b, 1);
            b ^= 0x5A;
            f.seekp(128);
            f.write(&b, 1);
        }
        REQUIRE_FALSE(engine.verify().has_value());

        REQUIRE(engine.store(hash, payload).has_value());
        auto retrieved = engine.retrieve(hash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value() == payload);
        CHECK(engine.verify().has_value());
    }
}

TEST_CASE("ManifestManager::reconstructFile does not leave partial output file on chunk failure",
          "[storage][manifest][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_reconstruct_atomic_");
    StorageConfig cfg{.basePath = tmp.path() / "cas", .shardDepth = 2, .mutexPoolSize = 16};
    StorageEngine engine(cfg);

    const std::size_t chunkSize = 65536;
    const std::size_t numChunks = 4;
    auto hasher = crypto::createSHA256Hasher();

    manifest::Manifest manifest;
    manifest.version = manifest::Manifest::CURRENT_VERSION;
    manifest.fileSize = chunkSize * numChunks;
    manifest.originalName = "reconstruct_test.bin";
    manifest.mimeType = "application/octet-stream";

    std::vector<std::byte> fullData;
    fullData.reserve(manifest.fileSize);
    for (std::size_t i = 0; i < numChunks; ++i) {
        auto chunk = makeDeterministicBytes(chunkSize, static_cast<std::uint8_t>(i + 1));
        const auto chHash = hasher->hash(chunk);
        REQUIRE(engine.store(chHash, chunk).has_value());
        manifest.chunks.push_back(
            manifest::ChunkRef{.hash = chHash, .offset = i * chunkSize, .size = chunkSize});
        fullData.insert(fullData.end(), chunk.begin(), chunk.end());
    }
    manifest.fileHash = hasher->hash(fullData);

    // Delete chunk #2 to trigger mid-stream reconstruction failure.
    REQUIRE(engine.remove(manifest.chunks[2].hash).has_value());

    manifest::ManifestManager mgr(manifest::ManifestManager::Config{.enableChecksums = true});
    StorageEngineChunkProvider provider(engine);
    const auto outPath = tmp.path() / "reconstructed.bin";

    auto res = mgr.reconstructFile(manifest, outPath, provider);
    REQUIRE_FALSE(res.has_value());
    CHECK_FALSE(std::filesystem::exists(outPath));
}

TEST_CASE("Multi-MB compressed file detects mid-chunk bit-rot in retrieveBytes, retrieveStream, "
          "and StorageEngine::verify",
          "[storage][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_multimb_bitrot_");
    const auto storageDir = tmp.path() / "storage";
    auto storeRes = ContentStoreBuilder()
                        .withStoragePath(storageDir)
                        .withChunkSize(65536)
                        .withCompression(true)
                        .withDeduplication(true)
                        .build();
    REQUIRE(storeRes.has_value());
    auto store = std::move(storeRes).value();

    // 4 MiB deterministic compressible payload (~50-65 chunks).
    const auto payload = makeDeterministicBytes(4 * 1024 * 1024, 19);
    auto stored = store->storeBytes(payload, ContentMetadata{.name = "four_meg.txt"});
    REQUIRE(stored.has_value());
    const auto fileHash = stored.value().contentHash;

    // Locate an object file in storage/objects (not a manifest) and flip a byte near its middle.
    std::filesystem::path victimChunk;
    const auto objectsDir = storageDir / "objects";
    for (const auto& entry : std::filesystem::recursive_directory_iterator(objectsDir)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        const auto name = entry.path().filename().string();
        if (name.ends_with(".manifest")) {
            continue;
        }
        if (entry.file_size() > 128) {
            victimChunk = entry.path();
            break;
        }
    }
    REQUIRE_FALSE(victimChunk.empty());

    {
        std::fstream f(victimChunk, std::ios::binary | std::ios::in | std::ios::out);
        REQUIRE(f.is_open());
        const auto offset =
            static_cast<std::streamoff>(std::filesystem::file_size(victimChunk) / 2);
        char b = 0;
        f.seekg(offset);
        f.read(&b, 1);
        b ^= 0xFF;
        f.seekp(offset);
        f.write(&b, 1);
    }

    // 1. retrieveBytes must reject the corrupted chunk (never silently return bad data).
    auto bytesRes = store->retrieveBytes(fileHash);
    CHECK_FALSE(bytesRes.has_value());

    // 2. retrieveStream must also reject the corrupted chunk.
    std::ostringstream oss(std::ios::binary);
    auto streamRes = store->retrieveStream(fileHash, oss);
    CHECK_FALSE(streamRes.has_value());

    // 3. StorageEngine::verify() must detect the corrupted compressed chunk.
    StorageEngine verifier(StorageConfig{.basePath = storageDir, .shardDepth = 2});
    CHECK_FALSE(verifier.verify().has_value());
}

TEST_CASE("ConnectionPool enforces PRAGMA synchronous = FULL when WAL is disabled",
          "[storage][metadata][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_sync_nonwal_");
    // Unset YAMS_TEST_TMPDIR for this check so production synchronous rules apply.
    yams::test::ScopedEnvVar clearTmp("YAMS_TEST_TMPDIR", std::nullopt);

    metadata::ConnectionPoolConfig cfg;
    cfg.minConnections = 1;
    cfg.maxConnections = 2;
    cfg.enableWAL = false;

    metadata::ConnectionPool pool((tmp.path() / "nonwal.db").string(), cfg);
    REQUIRE(pool.initialize().has_value());

    auto connRes = pool.acquire();
    REQUIRE(connRes.has_value());
    auto stmtRes = (*connRes.value())->prepare("PRAGMA synchronous");
    REQUIRE(stmtRes.has_value());
    auto stepRes = stmtRes.value().step();
    REQUIRE(stepRes.has_value());
    REQUIRE(stepRes.value());
    // SQLite PRAGMA synchronous: 0=OFF, 1=NORMAL, 2=FULL, 3=EXTRA.
    // Non-WAL rollback journal MUST run at least FULL (2) to prevent DB corruption on power loss.
    const int syncLevel = stmtRes.value().getInt(0);
    CHECK(syncLevel >= 2);
}

TEST_CASE("ContentStore::store(path) rejects TOCTOU hash mismatch instead of writing corrupt "
          "manifest",
          "[storage][content_store][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_toctou_mismatch_");
    const auto storageDir = tmp.path() / "storage";
    auto storeRes = ContentStoreBuilder()
                        .withStoragePath(storageDir)
                        .withChunkSize(65536)
                        .withCompression(true)
                        .withDeduplication(true)
                        .build();
    REQUIRE(storeRes.has_value());
    auto store = std::move(storeRes).value();

    const auto srcPath = tmp.path() / "mutable.bin";
    const auto bytes = makeDeterministicBytes(16384, 33);
    {
        std::ofstream out(srcPath, std::ios::binary | std::ios::trunc);
        REQUIRE(out.is_open());
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
        REQUIRE(out.good());
    }

    // Simulate a stale/mismatched precomputed hash (equivalent to file bytes mutating after
    // hashFile() while keeping the same file size).
    ContentMetadata md;
    md.name = "mutable.bin";
    md.size = bytes.size();
    md.contentHash = std::string(64, 'f');
    md.tags["__yams_trusted_hash_hint"] = "1";

    auto res = store->store(srcPath, md);
    REQUIRE_FALSE(res.has_value());
    CHECK(res.error().code == ErrorCode::InvalidState);
    // Corrupt manifest must NOT have been published under the mismatched hash.
    const auto badManifest = storageDir / "manifests" / "ff" / (std::string(62, 'f') + ".manifest");
    CHECK_FALSE(std::filesystem::exists(badManifest));
}

#if !defined(_WIN32) && !defined(__SANITIZE_THREAD__)
#if defined(__has_feature)
#if !__has_feature(thread_sanitizer)
#define YAMS_RUN_FORK_CRASH_TESTS 1
#endif
#else
#define YAMS_RUN_FORK_CRASH_TESTS 1
#endif
#endif

#ifdef YAMS_RUN_FORK_CRASH_TESTS
TEST_CASE("POSIX SIGKILL mid-batch crash preserves 100% of pre-crash committed files",
          "[storage][crash][integrity][file-loss][catch2]") {
    yams::test::TempDirGuard tmp("yams_sigkill_crash_");
    const auto storageDir = tmp.path() / "storage";

    struct CommittedFile {
        std::string hash;
        std::vector<std::byte> bytes;
    };
    std::vector<CommittedFile> committed;

    // Phase 1: Parent commits a mix of small (<4 KiB direct) and multi-chunk (128 KiB) files.
    {
        auto storeRes = ContentStoreBuilder()
                            .withStoragePath(storageDir)
                            .withChunkSize(65536)
                            .withCompression(true)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        auto store = std::move(storeRes).value();

        for (int i = 0; i < 10; ++i) {
            const std::size_t sz = (i % 2 == 0) ? 2048 : 131072;
            auto data = makeDeterministicBytes(sz, static_cast<std::uint8_t>(i + 1));
            auto res = store->storeBytes(data, ContentMetadata{.name = "pre_" + std::to_string(i)});
            REQUIRE(res.has_value());
            committed.push_back(CommittedFile{res.value().contentHash, std::move(data)});
        }
    }

    // Phase 2: Fork a child that signals via pipe after its first write, then continues writing
    // until parent sends SIGKILL.
    int readyPipe[2] = {-1, -1};
    REQUIRE(::pipe(readyPipe) == 0);
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::close(readyPipe[0]);
        auto storeRes = ContentStoreBuilder()
                            .withStoragePath(storageDir)
                            .withChunkSize(65536)
                            .withCompression(true)
                            .withDeduplication(true)
                            .build();
        if (!storeRes.has_value()) {
            ::_exit(2);
        }
        auto store = std::move(storeRes).value();
        for (int i = 0; i < 500; ++i) {
            auto data = makeDeterministicBytes(98304, static_cast<std::uint8_t>(50 + (i % 200)));
            (void)store->storeBytes(data, ContentMetadata{.name = "crash_" + std::to_string(i)});
            if (i == 0) {
                const char byte = 1;
                (void)::write(readyPipe[1], &byte, 1);
                ::close(readyPipe[1]);
            }
        }
        ::_exit(0);
    }

    ::close(readyPipe[1]);
    char readyByte = 0;
    (void)::read(readyPipe[0], &readyByte, 1);
    ::close(readyPipe[0]);
    (void)::kill(pid, SIGKILL);
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);

    // Phase 3: Reopen cleanly, verify 100% of pre-crash committed files + whole CAS integrity.
    {
        auto storeRes = ContentStoreBuilder()
                            .withStoragePath(storageDir)
                            .withChunkSize(65536)
                            .withCompression(true)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        auto store = std::move(storeRes).value();

        for (const auto& item : committed) {
            auto retrieved = store->retrieveBytes(item.hash);
            REQUIRE(retrieved.has_value());
            CHECK(retrieved.value() == item.bytes);
        }

        StorageEngine verifier(StorageConfig{.basePath = storageDir, .shardDepth = 2});
        CHECK(verifier.verify().has_value());
    }
}
#endif
