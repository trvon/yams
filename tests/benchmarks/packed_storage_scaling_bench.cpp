// SPDX-License-Identifier: GPL-3.0-or-later
// Scaling benchmark comparing Loose StorageEngine vs. Group-Commit WAL PackedStorageEngine
// (both raw and wrapped under CompressedStorageEngine) across small & medium files with fsync ON.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include <yams/crypto/hasher.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/packed_storage_engine.h>
#include <yams/storage/storage_engine.h>

using namespace yams;
using namespace yams::storage;
using Clock = std::chrono::steady_clock;

namespace {

struct DatasetItem {
    std::string hash;
    std::vector<std::byte> bytes;
};

std::vector<DatasetItem> buildCorpus(std::size_t count, std::size_t objSize) {
    std::vector<DatasetItem> items;
    items.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        std::vector<std::byte> buf(objSize);
        // Realistic ~3x compressible text/code-like pattern with unique 16-byte header per object.
        for (std::size_t j = 0; j < objSize; ++j) {
            if (j < 16) {
                buf[j] = static_cast<std::byte>((i * 131 + j * 17) & 0xFF);
            } else {
                const char* words =
                    "struct StorageConfig { size_t chunkSize = 65536; bool fsync = true; };\n";
                buf[j] = static_cast<std::byte>(words[(j + (i % 7)) % 71]);
            }
        }
        auto hash = crypto::SHA256Hasher::hash(buf);
        items.push_back(DatasetItem{std::move(hash), std::move(buf)});
    }
    return items;
}

uint64_t directoryDiskBytes(const std::filesystem::path& root) {
    uint64_t total = 0;
    std::error_code ec;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root, ec)) {
        if (entry.is_regular_file(ec)) {
            total += entry.file_size(ec);
        }
    }
    return total;
}

struct BenchRow {
    std::string name;
    double writeMs{0.0};
    double objsPerSec{0.0};
    double writeMBs{0.0};
    double readP50Us{0.0};
    double readP95Us{0.0};
    uint64_t diskBytes{0};
    uint64_t fsyncs{0};
};

BenchRow runScenario(const std::string& name, const std::vector<DatasetItem>& items, bool usePacked,
                     bool useCompression, int threads, bool useBatch) {
    const auto root =
        std::filesystem::temp_directory_path() /
        ("yams_pack_bench_" + std::to_string(Clock::now().time_since_epoch().count()));
    std::filesystem::create_directories(root);

    struct Cleanup {
        std::filesystem::path p;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(p, ec);
        }
    } cleanup{root};

    std::shared_ptr<PackedStorageEngine> packedPtr;
    std::shared_ptr<IStorageEngine> baseEngine;
    if (usePacked) {
        PackedStorageConfig pcfg;
        pcfg.basePath = root;
        pcfg.maxPackedObjectBytes = 256 * 1024;
        pcfg.maxBatchCount = 128;
        pcfg.maxBatchDelay = std::chrono::microseconds{250};
        pcfg.fsyncOnCommit = true;
        packedPtr = std::make_shared<PackedStorageEngine>(pcfg);
        baseEngine = packedPtr;
    } else {
        StorageConfig scfg;
        scfg.basePath = root;
        scfg.shardDepth = 2;
        scfg.fsyncBeforeRename = true;
        baseEngine = std::make_shared<StorageEngine>(scfg);
    }

    std::shared_ptr<IStorageEngine> engine = baseEngine;
    if (useCompression) {
        CompressedStorageEngine::Config ccfg;
        ccfg.enableCompression = true;
        ccfg.asyncCompression = false;
        ccfg.compressionThreshold = 0;
        ccfg.policyRules.neverCompressBelow = 512;
        ccfg.policyRules.alwaysCompressAbove = 512;
        engine = std::make_shared<CompressedStorageEngine>(baseEngine, ccfg);
    }

    const uint64_t totalLogicalBytes =
        std::accumulate(items.begin(), items.end(), uint64_t{0},
                        [](uint64_t acc, const DatasetItem& d) { return acc + d.bytes.size(); });

    const auto t0 = Clock::now();
    if (useBatch) {
        constexpr std::size_t kBatchSz = 64;
        for (std::size_t off = 0; off < items.size(); off += kBatchSz) {
            const std::size_t end = std::min(items.size(), off + kBatchSz);
            std::vector<std::pair<std::string, std::vector<std::byte>>> batch;
            batch.reserve(end - off);
            for (std::size_t i = off; i < end; ++i) {
                batch.emplace_back(items[i].hash, items[i].bytes);
            }
            auto res = engine->storeBatch(batch);
            for (const auto& r : res) {
                if (!r) {
                    std::cerr << "storeBatch error in " << name << ": " << r.error().message
                              << "\n";
                    std::exit(1);
                }
            }
        }
    } else if (threads <= 1) {
        for (const auto& item : items) {
            auto r = engine->store(item.hash, item.bytes);
            if (!r) {
                std::cerr << "store error in " << name << ": " << r.error().message << "\n";
                std::exit(1);
            }
        }
    } else {
        std::atomic<std::size_t> next{0};
        std::vector<std::thread> workers;
        workers.reserve(static_cast<std::size_t>(threads));
        for (int t = 0; t < threads; ++t) {
            workers.emplace_back([&] {
                for (;;) {
                    const std::size_t idx = next.fetch_add(1, std::memory_order_relaxed);
                    if (idx >= items.size()) {
                        break;
                    }
                    auto r = engine->store(items[idx].hash, items[idx].bytes);
                    if (!r) {
                        std::cerr << "concurrent store error: " << r.error().message << "\n";
                        std::exit(1);
                    }
                }
            });
        }
        for (auto& w : workers) {
            w.join();
        }
    }
    const auto t1 = Clock::now();
    const double writeMs = std::chrono::duration<double, std::milli>(t1 - t0).count();

    // Measure retrieve p50/p95 across up to 256 objects.
    const std::size_t sampleN = std::min<std::size_t>(items.size(), 256);
    std::vector<double> readUs;
    readUs.reserve(sampleN);
    for (std::size_t i = 0; i < sampleN; ++i) {
        const auto r0 = Clock::now();
        auto got = engine->retrieve(items[i].hash);
        const auto r1 = Clock::now();
        if (!got || got.value().size() != items[i].bytes.size()) {
            std::cerr << "retrieve mismatch in " << name << "\n";
            std::exit(1);
        }
        readUs.push_back(std::chrono::duration<double, std::micro>(r1 - r0).count());
    }
    std::sort(readUs.begin(), readUs.end());

    BenchRow row;
    row.name = name;
    row.writeMs = writeMs;
    row.objsPerSec = (static_cast<double>(items.size()) * 1000.0) / std::max(writeMs, 0.001);
    row.writeMBs =
        (static_cast<double>(totalLogicalBytes) / (1024.0 * 1024.0)) / (writeMs / 1000.0);
    row.readP50Us = readUs[sampleN / 2];
    row.readP95Us = readUs[(sampleN * 95) / 100];
    row.diskBytes = directoryDiskBytes(root);
    row.fsyncs = packedPtr ? packedPtr->getPackedMetrics().fsyncCount
                           : static_cast<uint64_t>(items.size()) * 2ULL;
    return row;
}

void printRow(const BenchRow& r) {
    std::cout << "| " << std::left << std::setw(34) << r.name << " | " << std::right << std::setw(8)
              << std::fixed << std::setprecision(1) << r.writeMs << " | " << std::setw(10)
              << std::setprecision(0) << r.objsPerSec << " | " << std::setw(9)
              << std::setprecision(1) << r.writeMBs << " | " << std::setw(8) << r.fsyncs << " | "
              << std::setw(9) << std::setprecision(1) << (static_cast<double>(r.diskBytes) / 1024.0)
              << " | " << std::setw(6) << std::setprecision(1) << r.readP50Us << " / "
              << std::setw(6) << r.readP95Us << " |\n";
}

} // namespace

int main() {
    std::cout
        << "# YAMS Loose StorageEngine vs. Group-Commit WAL PackedStorageEngine (fsync=ON)\n\n";
    std::cout << "| Scenario                           | Write ms |   Obj/sec  | Write MB/s |  "
                 "fsyncs  | Disk KiB  | Read p50/p95 us |\n";
    std::cout << "|------------------------------------|---------:|-----------:|-----------:|------"
                 "---:|----------:|----------------:|\n";

    // 1. 1,000 x 1 KiB (8-thread concurrent, Zstd L3 compressed)
    const auto corpus1k = buildCorpus(1000, 1024);
    printRow(runScenario("1K x 1KiB (8T, Zstd, Loose)", corpus1k, false, true, 8, false));
    printRow(runScenario("1K x 1KiB (8T, Zstd, Packed WAL)", corpus1k, true, true, 8, false));
    printRow(runScenario("1K x 1KiB (Batch64, Zstd, Loose)", corpus1k, false, true, 1, true));
    printRow(runScenario("1K x 1KiB (Batch64, Zstd, Packed)", corpus1k, true, true, 1, true));

    // 2. 1,000 x 16 KiB (8-thread concurrent & batch, Zstd L3 compressed)
    const auto corpus16k = buildCorpus(1000, 16384);
    printRow(runScenario("1K x 16KiB (8T, Zstd, Loose)", corpus16k, false, true, 8, false));
    printRow(runScenario("1K x 16KiB (8T, Zstd, Packed WAL)", corpus16k, true, true, 8, false));
    printRow(runScenario("1K x 16KiB (Batch64, Zstd, Loose)", corpus16k, false, true, 1, true));
    printRow(runScenario("1K x 16KiB (Batch64, Zstd, Packed)", corpus16k, true, true, 1, true));

    // 3. 10,000 x 2 KiB (Packed WAL scaling check: 20 MiB logical -> compressed pack)
    const auto corpus10k = buildCorpus(10000, 2048);
    printRow(runScenario("10K x 2KiB (Batch64, Zstd, Packed)", corpus10k, true, true, 1, true));
    printRow(runScenario("10K x 2KiB (8T, Zstd, Packed WAL)", corpus10k, true, true, 8, false));

    return 0;
}
