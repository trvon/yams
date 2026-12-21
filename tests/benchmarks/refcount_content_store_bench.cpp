// SPDX-License-Identifier: GPL-3.0-or-later
// Clean-room Slice 4 benchmark: ReferenceCounter Transaction::commit, RefCounterWriter
// coalescing, and ContentStore store / storeBytes / storeBatch / retrieve / remove pipelines.

#include <yams/api/content_store.h>
#include <yams/api/content_store_builder.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/reference_counter_writer.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

double usSince(Clock::time_point start) {
    return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

struct ScopedTempDir {
    std::filesystem::path dir;
    ScopedTempDir() {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              ("yams_slice4_refstore_bench_" + std::to_string(stamp));
        std::filesystem::create_directories(dir);
    }
    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

std::string makeHexHash(std::uint64_t id) {
    std::ostringstream oss;
    oss << std::hex << std::setfill('0') << std::setw(16) << id << std::setw(16)
        << (id * 0x9e3779b97f4a7c15ULL) << std::setw(16) << (id ^ 0xdeadbeefcafebabeULL)
        << std::setw(16) << (id + 0x123456789abcdef0ULL);
    return oss.str();
}

struct BenchResult {
    double usPerOp{0.0};
    std::uint64_t checksum{0};
};

// Bench 1: ReferenceCounter::Transaction::commit() with 32 ops per transaction
BenchResult benchRefTxCommit(const std::filesystem::path& dbPath, std::size_t txCount) {
    yams::storage::ReferenceCounter::Config cfg{};
    cfg.databasePath = dbPath;
    cfg.enableWAL = true;
    cfg.enableAuditLog = false;
    yams::storage::ReferenceCounter rc(cfg);

    constexpr std::size_t kOpsPerTx = 32;
    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    for (std::size_t t = 0; t < txCount; ++t) {
        auto tx = rc.beginTransaction();
        for (std::size_t i = 0; i < kOpsPerTx; ++i) {
            tx->increment(makeHexHash(t * kOpsPerTx + i), 512 + i, 1024 + i);
        }
        tx->incrementManifest(makeHexHash(t) + ".manifest");
        if (tx->commit()) {
            acc += kOpsPerTx + 1;
        }
    }
    const double elapsedUs = usSince(t0);
    return {elapsedUs / static_cast<double>(txCount), acc};
}

// Bench 2: RefCounterWriter concurrent coalescing (8 threads)
BenchResult benchRefWriterCoalesce(const std::filesystem::path& dbPath,
                                   std::size_t batchesPerThread) {
    yams::storage::ReferenceCounter::Config cfg{};
    cfg.databasePath = dbPath;
    cfg.enableWAL = true;
    cfg.enableAuditLog = false;
    auto rc = std::make_shared<yams::storage::ReferenceCounter>(cfg);
    yams::storage::RefCounterWriter writer(rc);

    constexpr std::size_t kThreads = 8;
    std::atomic<std::uint64_t> acc{0};
    const auto t0 = Clock::now();
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (std::size_t t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            std::vector<std::future<yams::Result<void>>> futs;
            futs.reserve(batchesPerThread);
            for (std::size_t b = 0; b < batchesPerThread; ++b) {
                yams::storage::RefTransactionBatch batch;
                batch.operations.reserve(4);
                for (std::size_t k = 0; k < 4; ++k) {
                    const std::uint64_t id = (t * 100000ULL) + (b * 4ULL) + k;
                    batch.operations.push_back({.type = yams::storage::RefDelta::Type::Increment,
                                                .blockHash = makeHexHash(id),
                                                .compressedSize = 256,
                                                .uncompressedSize = 512});
                }
                futs.push_back(writer.submit(std::move(batch)));
            }
            std::uint64_t local = 0;
            for (auto& f : futs) {
                if (f.get()) {
                    local += 4;
                }
            }
            acc.fetch_add(local, std::memory_order_relaxed);
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    (void)writer.flush();
    writer.shutdown();
    const double elapsedUs = usSince(t0);
    return {elapsedUs / static_cast<double>(kThreads * batchesPerThread), acc.load()};
}

// Bench 3 & 4: ContentStore storeBytes (small + large chunked) & store / storeBatch
struct StoreBenchResult {
    double bytesUsPerOp{0.0};
    double fileBatchUsPerOp{0.0};
    std::uint64_t checksum{0};
};

StoreBenchResult benchContentStore(const std::filesystem::path& storeRoot, std::size_t byteIters,
                                   std::size_t fileIters) {
    auto storeRes = yams::api::ContentStoreBuilder()
                        .withStoragePath(storeRoot / "cas")
                        .withChunkSize(16384)
                        .withCompression(false)
                        .withDeduplication(true)
                        .build();
    if (!storeRes) {
        std::cerr << "ContentStore build failed: " << storeRes.error().message << "\n";
        std::exit(1);
    }
    auto store = std::move(storeRes).value();

    std::uint64_t acc = 0;

    // Bench 3: storeBytes small (<=16KB) + large (40KB chunked) + dedup + retrieve + remove
    std::vector<std::byte> smallBuf(1024);
    std::vector<std::byte> largeBuf(40960);
    for (std::size_t i = 0; i < smallBuf.size(); ++i)
        smallBuf[i] = static_cast<std::byte>((i * 31) & 0xff);
    for (std::size_t i = 0; i < largeBuf.size(); ++i)
        largeBuf[i] = static_cast<std::byte>((i * 17 + 7) & 0xff);

    const auto t0 = Clock::now();
    for (std::size_t i = 0; i < byteIters; ++i) {
        smallBuf[0] = static_cast<std::byte>(i & 0xff);
        smallBuf[1] = static_cast<std::byte>((i >> 8) & 0xff);
        yams::api::ContentMetadata smeta{};
        smeta.name = "small_" + std::to_string(i);
        auto sr = store->storeBytes(smallBuf, smeta);
        if (sr) {
            acc += sr.value().bytesStored;
            // Duplicate store + retrieve + 2 removes
            auto sr2 = store->storeBytes(smallBuf, smeta);
            if (sr2)
                acc += sr2.value().bytesDeduped;
            auto got = store->retrieveBytes(sr.value().contentHash);
            if (got)
                acc += got.value().size();
            (void)store->remove(sr.value().contentHash);
            (void)store->remove(sr.value().contentHash);
        }

        largeBuf[0] = static_cast<std::byte>(i & 0xff);
        largeBuf[1] = static_cast<std::byte>((i >> 8) & 0xff);
        yams::api::ContentMetadata lmeta{};
        lmeta.name = "large_" + std::to_string(i);
        auto lr = store->storeBytes(largeBuf, lmeta);
        if (lr) {
            acc += lr.value().bytesStored;
            auto got = store->retrieveBytes(lr.value().contentHash);
            if (got)
                acc += got.value().size();
            (void)store->remove(lr.value().contentHash);
        }
    }
    const double bytesUs = usSince(t0) / static_cast<double>(byteIters * 2);

    // Bench 4: File-based store + storeBatch
    const auto inputDir = storeRoot / "inputs";
    std::filesystem::create_directories(inputDir);
    std::vector<std::filesystem::path> files;
    std::vector<yams::api::ContentMetadata> metas;
    files.reserve(fileIters);
    metas.reserve(fileIters);
    for (std::size_t i = 0; i < fileIters; ++i) {
        auto p = inputDir / ("doc_" + std::to_string(i) + ".bin");
        std::ofstream out(p, std::ios::binary);
        std::string payload(20480, static_cast<char>('A' + (i % 26)));
        payload[0] = static_cast<char>(i & 0x7f);
        payload[1] = static_cast<char>((i >> 7) & 0x7f);
        out.write(payload.data(), static_cast<std::streamsize>(payload.size()));
        files.push_back(p);
        yams::api::ContentMetadata m{};
        m.name = p.filename().string();
        metas.push_back(std::move(m));
    }

    const auto t1 = Clock::now();
    // Single-file store on first half, batch store on all files (testing dedup + batch path)
    for (std::size_t i = 0; i < fileIters / 2; ++i) {
        auto r = store->store(files[i], metas[i]);
        if (r)
            acc += r.value().bytesStored;
    }
    auto batchRes = store->storeBatch(files, metas);
    for (const auto& r : batchRes) {
        if (r)
            acc += r.value().bytesStored;
    }
    const double fileBatchUs = usSince(t1) / static_cast<double>(fileIters + fileIters / 2);

    return {bytesUs, fileBatchUs, acc};
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);

    std::size_t txCount = 120;
    std::size_t writerBatchesPerThread = 40;
    std::size_t byteIters = 60;
    std::size_t fileIters = 40;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--scale" && i + 1 < argc) {
            const std::size_t s = static_cast<std::size_t>(std::stoul(argv[++i]));
            txCount *= s;
            writerBatchesPerThread *= s;
            byteIters *= s;
            fileIters *= s;
        }
    }

    ScopedTempDir tmp;
    const auto txRes = benchRefTxCommit(tmp.dir / "refs_tx.db", txCount);
    const auto writerRes =
        benchRefWriterCoalesce(tmp.dir / "refs_writer.db", writerBatchesPerThread);
    const auto storeRes = benchContentStore(tmp.dir / "store", byteIters, fileIters);

    std::ostringstream oracle;
    oracle << "tx=" << txRes.checksum << ";wr=" << writerRes.checksum
           << ";st=" << storeRes.checksum;

    json out = {
        {"ref_tx_commit_us_per_op", txRes.usPerOp},
        {"ref_writer_coalesce_us_per_op", writerRes.usPerOp},
        {"content_store_bytes_us_per_op", storeRes.bytesUsPerOp},
        {"content_store_file_batch_us_per_op", storeRes.fileBatchUsPerOp},
        {"oracle", oracle.str()},
    };
    std::cout << out.dump() << "\n";
    return 0;
}
