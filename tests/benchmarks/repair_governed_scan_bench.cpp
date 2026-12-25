// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Microbenchmark & oracle for RepairService corpus-scan operations (mime, orphans, downloads)
// on a multi-page SQLite corpus (OFFSET vs keyset pagination + GovernedCorpusScan harness).

#include <yams/api/content_store_builder.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using namespace yams;
using namespace yams::daemon;

namespace {

struct BenchResult {
    std::string name;
    double msPerOp{0.0};
    int iters{0};
    std::uint64_t oracleHash{0};
};

inline void mixHash(std::uint64_t& h, std::uint64_t v) noexcept {
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
}

std::uint64_t hashRepairResponse(const RepairResponse& resp) {
    std::uint64_t h = 1469598103934665603ULL;
    mixHash(h, resp.success ? 1U : 0U);
    mixHash(h, resp.totalOperations);
    mixHash(h, resp.totalSucceeded);
    mixHash(h, resp.totalFailed);
    mixHash(h, resp.totalSkipped);
    mixHash(h, resp.operationResults.size());
    for (const auto& op : resp.operationResults) {
        mixHash(h, op.processed);
        mixHash(h, op.succeeded);
        mixHash(h, op.failed);
        mixHash(h, op.skipped);
    }
    return h;
}

template <typename Fn> BenchResult runBench(const std::string& name, int iters, Fn&& fn) {
    // Warmup
    const auto warm = fn();
    const auto t0 = std::chrono::steady_clock::now();
    std::uint64_t h = 0;
    for (int i = 0; i < iters; ++i) {
        h = fn();
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count() / static_cast<double>(iters);
    if (warm != h) {
        std::cerr << "WARNING: oracle mismatch between warmup and measured for " << name << "\n";
    }
    return {name, ms, iters, h};
}

} // namespace

int main(int argc, char** argv) {
    int docCount = 15000;
    int iters = 5;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--docs" && i + 1 < argc) {
            docCount = std::max(1000, std::stoi(argv[++i]));
        } else if (arg == "--iters" && i + 1 < argc) {
            iters = std::max(1, std::stoi(argv[++i]));
        }
    }

    ResourceGovernor::instance().testing_endStartupGrace();

    const fs::path tempDir =
        fs::temp_directory_path() /
        ("yams_repair_scan_bench_" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(tempDir / "storage");

    metadata::ConnectionPoolConfig poolCfg{};
    poolCfg.minConnections = 1;
    poolCfg.maxConnections = 2;
    auto pool = std::make_shared<metadata::ConnectionPool>((tempDir / "yams.db").string(), poolCfg);
    if (!pool->initialize()) {
        std::cerr << "Failed to init ConnectionPool\n";
        return 1;
    }
    auto repo = std::make_shared<metadata::MetadataRepository>(*pool);

    auto storeRes = api::ContentStoreBuilder()
                        .withStoragePath(tempDir / "storage")
                        .withChunkSize(65536)
                        .withCompression(false)
                        .withDeduplication(true)
                        .build();
    if (!storeRes) {
        std::cerr << "Failed to build ContentStore\n";
        return 1;
    }
    auto store = std::shared_ptr<api::IContentStore>(std::move(storeRes).value());

    // Seed corpus via batch insert for fast benchmark setup.
    {
        for (int i = 0; i < docCount; ++i) {
            metadata::DocumentInfo doc;
            if ((i % 20) == 0) {
                doc.filePath = "https://example.com/archive/doc_" + std::to_string(i) + ".md";
                doc.fileName = "doc_" + std::to_string(i) + ".md";
                doc.fileExtension = ".md";
                doc.mimeType = "text/markdown";
            } else {
                doc.filePath = "/corpus/dir_" + std::to_string(i / 500) + "/file_" +
                               std::to_string(i) + ".txt";
                doc.fileName = "file_" + std::to_string(i) + ".txt";
                doc.fileExtension = ".txt";
                doc.mimeType = (i % 50 == 0) ? "application/octet-stream" : "text/plain";
            }
            std::ostringstream hash;
            hash << std::hex << std::setw(64) << std::setfill('0') << (i + 1);
            doc.sha256Hash = hash.str();
            doc.fileSize = 128;
            if (!repo->insertDocument(doc)) {
                std::cerr << "insertDocument failed at " << i << "\n";
                return 1;
            }
        }
    }

    RepairServiceContext ctx;
    ctx.getMetadataRepo = [&]() { return repo; };
    ctx.getContentStore = [&]() { return store; };
    RepairService::Config cfg;
    cfg.dataDir = tempDir;
    RepairService repair(std::move(ctx), nullptr, std::function<size_t()>{}, cfg);

    std::vector<BenchResult> results;

    results.push_back(runBench("repair_mime_dry_15k", iters, [&] {
        RepairRequest req;
        req.repairMime = true;
        req.dryRun = true;
        req.foreground = true;
        return hashRepairResponse(repair.executeRepair(req, {}));
    }));

    results.push_back(runBench("repair_orphans_dry_15k", iters, [&] {
        RepairRequest req;
        req.repairOrphans = true;
        req.dryRun = true;
        req.foreground = true;
        return hashRepairResponse(repair.executeRepair(req, {}));
    }));

    results.push_back(runBench("repair_downloads_dry_15k", iters, [&] {
        RepairRequest req;
        req.repairDownloads = true;
        req.dryRun = true;
        req.foreground = true;
        return hashRepairResponse(repair.executeRepair(req, {}));
    }));

    for (const auto& r : results) {
        std::cout << std::left << std::setw(28) << r.name << " " << std::fixed
                  << std::setprecision(3) << std::setw(10) << r.msPerOp
                  << " ms/op  iters=" << r.iters << "  oracle=0x" << std::hex << r.oracleHash
                  << std::dec << "\n";
    }

    store.reset();
    repo.reset();
    pool.reset();
    std::error_code ec;
    fs::remove_all(tempDir, ec);
    return 0;
}
