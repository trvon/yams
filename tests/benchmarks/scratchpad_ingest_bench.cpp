// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>

#include <yams/api/content_store_builder.h>
#include <yams/app/services/factory.hpp>
#include <yams/app/services/services.hpp>
#include <yams/compat/unistd.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/metadata/path_utils.h>

using namespace yams;
using namespace yams::metadata;
using namespace yams::app::services;
using namespace yams::api;

namespace {

using Clock = std::chrono::steady_clock;

struct BenchStats {
    std::string name;
    std::size_t ops{0};
    double p50Us{0.0};
    double p95Us{0.0};
    double meanUs{0.0};
    double totalMs{0.0};
    double opsPerSec{0.0};
};

double percentile(std::vector<double> sorted, double pct) {
    if (sorted.empty()) {
        return 0.0;
    }
    const double idx = (pct / 100.0) * static_cast<double>(sorted.size() - 1);
    const auto lo = static_cast<std::size_t>(std::floor(idx));
    const auto hi = static_cast<std::size_t>(std::ceil(idx));
    if (lo == hi) {
        return sorted[lo];
    }
    const double frac = idx - static_cast<double>(lo);
    return sorted[lo] + frac * (sorted[hi] - sorted[lo]);
}

BenchStats computeStats(const std::string& name, std::vector<double> samplesUs,
                        std::size_t logicalOps = 0) {
    BenchStats s;
    s.name = name;
    s.ops = logicalOps > 0 ? logicalOps : samplesUs.size();
    if (samplesUs.empty()) {
        return s;
    }
    const double sumUs = std::accumulate(samplesUs.begin(), samplesUs.end(), 0.0);
    std::sort(samplesUs.begin(), samplesUs.end());
    s.p50Us = percentile(samplesUs, 50.0);
    s.p95Us = percentile(samplesUs, 95.0);
    s.meanUs = sumUs / static_cast<double>(samplesUs.size());
    s.totalMs = sumUs / 1000.0;
    s.opsPerSec = (sumUs > 0.0) ? (static_cast<double>(s.ops) * 1e6 / sumUs) : 0.0;
    return s;
}

std::string makeHash(const std::string& tag, std::size_t id) {
    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    uint64_t h1 = 14695981039346656037ULL;
    for (char c : tag) {
        h1 ^= static_cast<unsigned char>(c);
        h1 *= 1099511628211ULL;
    }
    h1 ^= static_cast<uint64_t>(id) * 0x9e3779b97f4a7c15ULL;
    uint64_t h2 = h1 ^ 0xbf58476d1ce4e5b9ULL;
    h2 *= 0x94d049bb133111ebULL;
    oss << std::setw(16) << h1 << std::setw(16) << h2 << std::setw(16) << (h1 ^ h2) << std::setw(16)
        << (h1 + h2 + id);
    return oss.str().substr(0, 64);
}

DocumentInfo makeDoc(const std::string& path, const std::string& hash, int64_t sizeBytes = 4096,
                     int64_t offsetSeconds = 0) {
    DocumentInfo info;
    auto derived = computePathDerivedValues(path);
    info.filePath = derived.normalizedPath;
    info.fileName = std::filesystem::path(derived.normalizedPath).filename().string();
    info.fileExtension = std::filesystem::path(derived.normalizedPath).extension().string();
    info.fileSize = sizeBytes;
    info.sha256Hash = hash;
    info.mimeType = "text/markdown";
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
                     std::chrono::seconds(offsetSeconds);
    info.createdTime = now;
    info.modifiedTime = now;
    info.indexedTime = now;
    info.contentExtracted = true;
    info.extractionStatus = ExtractionStatus::Success;
    info.pathPrefix = derived.pathPrefix;
    info.reversePath = derived.reversePath;
    info.pathHash = derived.pathHash;
    info.parentHash = derived.parentHash;
    info.pathDepth = derived.pathDepth;
    return info;
}

std::vector<std::pair<std::string, MetadataValue>> makeMetadata(const std::string& status,
                                                                std::size_t idx) {
    return {
        {"status", MetadataValue(status)},
        {"owner", MetadataValue("agent-" + std::to_string(idx % 16))},
        {"topic", MetadataValue("topic-" + std::to_string(idx % 32))},
        {"kind", MetadataValue("finding")},
        {"run_id", MetadataValue("run-bench-001")},
        {"priority", MetadataValue(std::to_string(idx % 5))},
    };
}

std::string make4KiBText(std::size_t idx) {
    std::string text;
    text.reserve(4096);
    const std::string base =
        "Scratchpad finding " + std::to_string(idx) +
        ": contentless FTS5 ingestion benchmark with realistic markdown prose, code tokens "
        "insertDocumentWithMetadataCas, setMetadataBatchCas, applyDocumentPathMetadata, "
        "queryDocumentsForListProjection, and SessionWatcher path resolution metrics.\n";
    while (text.size() < 4096) {
        text.append(base);
    }
    text.resize(4096);
    return text;
}

void printExplainPlan(Database& db, const std::string& label, const std::string& sql) {
    std::cout << "\n[EXPLAIN QUERY PLAN] " << label << "\n";
    auto stmtRes = db.prepare("EXPLAIN QUERY PLAN " + sql);
    if (!stmtRes) {
        std::cout << "  ERROR: " << stmtRes.error().message << "\n";
        return;
    }
    auto& stmt = stmtRes.value();
    while (true) {
        auto stepRes = stmt.step();
        if (!stepRes) {
            std::cout << "  STEP ERROR: " << stepRes.error().message << "\n";
            break;
        }
        if (!stepRes.value()) {
            break;
        }
        std::cout << "  " << stmt.getInt(0) << "|" << stmt.getInt(1) << "|" << stmt.getInt(2)
                  << "| " << stmt.getString(3) << "\n";
    }
}

void printTable(const std::vector<BenchStats>& rows) {
    std::cout << "\n| Benchmark | Ops | p50 (us) | p95 (us) | Mean (us) | Total (ms) | Ops/sec |\n";
    std::cout << "|---|---:|---:|---:|---:|---:|---:|\n";
    for (const auto& r : rows) {
        std::cout << "| " << r.name << " | " << r.ops << " | " << std::fixed << std::setprecision(1)
                  << r.p50Us << " | " << r.p95Us << " | " << r.meanUs << " | "
                  << std::setprecision(2) << r.totalMs << " | " << std::setprecision(1)
                  << r.opsPerSec << " |\n";
    }
}

} // namespace

int main() {
    spdlog::set_level(spdlog::level::warn);

    const auto stamp = Clock::now().time_since_epoch().count();
    const auto tempDir = std::filesystem::temp_directory_path() /
                         ("yams_scratchpad_ingest_bench_" + std::to_string(::getpid()) + "_" +
                          std::to_string(stamp));
    std::filesystem::create_directories(tempDir);

    struct Cleanup {
        std::filesystem::path dir;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{tempDir};

    const auto dbPath = tempDir / "metadata.db";
    {
        Database db;
        if (auto r = db.open(dbPath.string(), ConnectionMode::Create); !r) {
            std::cerr << "Failed to open DB: " << r.error().message << "\n";
            return 1;
        }
        MigrationManager mm(db);
        if (auto r = mm.initialize(); !r) {
            std::cerr << "Failed to init migrations: " << r.error().message << "\n";
            return 1;
        }
        mm.registerMigrations(YamsMetadataMigrations::getAllMigrations());
        if (auto r = mm.migrate(); !r) {
            std::cerr << "Failed to migrate DB: " << r.error().message << "\n";
            return 1;
        }
        db.close();
    }

    ConnectionPoolConfig poolCfg;
    poolCfg.minConnections = 1;
    poolCfg.maxConnections = 4;
    auto pool = std::make_unique<ConnectionPool>(dbPath.string(), poolCfg);
    if (auto r = pool->initialize(); !r) {
        std::cerr << "Failed to initialize pool: " << r.error().message << "\n";
        return 1;
    }

    auto repo = std::make_shared<MetadataRepository>(*pool);

    ContentStoreBuilder builder;
    auto storeRes = builder.withStoragePath(tempDir / "storage")
                        .withChunkSize(65536)
                        .withCompression(false)
                        .withDeduplication(true)
                        .build();
    if (!storeRes) {
        std::cerr << "Failed to build content store: " << storeRes.error().message << "\n";
        return 1;
    }
    auto& uniqueStore = storeRes.value();
    auto contentStore = std::shared_ptr<IContentStore>(
        const_cast<std::unique_ptr<IContentStore>&>(uniqueStore).release());

    AppContext appCtx;
    appCtx.store = contentStore;
    appCtx.metadataRepo = repo;
    auto docService = makeDocumentService(appCtx);
    if (!docService) {
        std::cerr << "Failed to create DocumentService\n";
        return 1;
    }

    // Seed 10,000 realistic documents: 200 status=open, 9,800 status=corroborated.
    constexpr std::size_t kSeedCount = 10000;
    constexpr std::size_t kOpenCount = 200;
    constexpr std::size_t kSeedBatch = 500;

    std::vector<int64_t> openDocIds;
    std::vector<std::string> openDocHashes;
    std::vector<int64_t> corroboratedDocIds;
    openDocIds.reserve(kOpenCount);
    openDocHashes.reserve(kOpenCount);
    corroboratedDocIds.reserve(kSeedCount - kOpenCount);

    const auto seedStart = Clock::now();
    for (std::size_t base = 0; base < kSeedCount; base += kSeedBatch) {
        const std::size_t end = std::min(kSeedCount, base + kSeedBatch);
        std::vector<BatchDocumentInsert> batch;
        batch.reserve(end - base);
        for (std::size_t i = base; i < end; ++i) {
            const bool isOpen = (i < kOpenCount);
            BatchDocumentInsert item;
            item.info = makeDoc("/scratchpad/findings/finding_" + std::to_string(i) + ".md",
                                makeHash("seed", i), 4096, static_cast<int64_t>(i));
            item.tags = makeMetadata(isOpen ? "open" : "corroborated", i);
            batch.push_back(std::move(item));
        }
        auto outcomes = repo->batchInsertDocumentsWithMetadata(batch);
        if (!outcomes) {
            std::cerr << "Seed batch failed: " << outcomes.error().message << "\n";
            return 1;
        }
        std::vector<MetadataRepository::DocumentPathRecordInput> pathInputs;
        pathInputs.reserve(batch.size());
        for (std::size_t j = 0; j < batch.size(); ++j) {
            const int64_t docId = outcomes.value()[j].documentId;
            pathInputs.push_back(
                MetadataRepository::DocumentPathRecordInput{&batch[j].info, docId, &batch[j].tags});
            if (base + j < kOpenCount) {
                openDocIds.push_back(docId);
                openDocHashes.push_back(batch[j].info.sha256Hash);
            } else {
                corroboratedDocIds.push_back(docId);
            }
        }
        if (auto pr = repo->recordDocumentPathsBatch(pathInputs); !pr) {
            std::cerr << "Seed path heads failed: " << pr.error().message << "\n";
            return 1;
        }
    }
    const double seedMs =
        std::chrono::duration<double, std::milli>(Clock::now() - seedStart).count();
    std::cout << "Seeded " << kSeedCount << " documents (" << kOpenCount << " status=open, "
              << (kSeedCount - kOpenCount) << " status=corroborated) in " << std::fixed
              << std::setprecision(1) << seedMs << " ms\n";

    std::vector<BenchStats> results;

    // 1. cas_claim_uncontested: insertDocumentWithMetadataCas (expectHash="none", TTL 15m)
    {
        constexpr std::size_t kIters = 200;
        std::vector<double> samples;
        samples.reserve(kIters);
        const auto ttl =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
            std::chrono::minutes(15);
        for (std::size_t i = 0; i < kIters; ++i) {
            auto doc = makeDoc("/claims/bench_claim_" + std::to_string(i) + ".json",
                               makeHash("claim_uncontested", i), 256);
            doc.expiresAt = ttl;
            auto tags = makeMetadata("open", i);
            const auto t0 = Clock::now();
            auto res = repo->insertDocumentWithMetadataCas(doc, tags, "none");
            const auto t1 = Clock::now();
            if (!res) {
                std::cerr << "cas_claim_uncontested failed: " << res.error().message << "\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("cas_claim_uncontested", std::move(samples)));
    }

    // 2. cas_claim_conflict: insertDocumentWithMetadataCas (expectHash="none" on existing live
    // lease)
    {
        constexpr std::size_t kIters = 300;
        std::vector<double> samples;
        samples.reserve(kIters);
        const auto ttl =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
            std::chrono::minutes(15);
        for (std::size_t i = 0; i < kIters; ++i) {
            auto doc = makeDoc("/claims/bench_claim_0.json", makeHash("claim_conflict", i), 256);
            doc.expiresAt = ttl;
            auto tags = makeMetadata("open", i);
            const auto t0 = Clock::now();
            auto res = repo->insertDocumentWithMetadataCas(doc, tags, "none");
            const auto t1 = Clock::now();
            if (res || res.error().code != ErrorCode::Conflict) {
                std::cerr << "cas_claim_conflict expected Conflict\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("cas_claim_conflict", std::move(samples)));
    }

    // 3. cas_board_update: insertDocumentWithMetadataCas (expectHash=<prev> across 50 versions)
    {
        constexpr std::size_t kVersions = 50;
        std::vector<double> samples;
        samples.reserve(kVersions);
        std::string prevHash = "none";
        for (std::size_t v = 0; v < kVersions; ++v) {
            const std::string nextHash = makeHash("board_bench", v);
            auto doc = makeDoc("/board/bench", nextHash, 1024, static_cast<int64_t>(v));
            auto tags = makeMetadata("open", v);
            const auto t0 = Clock::now();
            auto res = repo->insertDocumentWithMetadataCas(doc, tags, prevHash);
            const auto t1 = Clock::now();
            if (!res) {
                std::cerr << "cas_board_update v=" << v << " failed: " << res.error().message
                          << "\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
            prevHash = nextHash;
        }
        results.push_back(computeStats("cas_board_update", std::move(samples)));
    }

    // 4. list_latest_meta_open (run before flipping open docs so ~200 rows match)
    {
        constexpr std::size_t kIters = 50;
        std::vector<double> samples;
        samples.reserve(kIters);
        DocumentQueryOptions opts;
        opts.usePathLocations = true;
        opts.currentPathsOnly = true;
        opts.metadataFilters = {{"status", "open"}};
        opts.orderByIndexedDesc = true;
        opts.limit = 20;
        // Warmup
        auto warm = repo->queryDocumentsForListProjection(opts);
        if (!warm || warm.value().size() != 20) {
            std::cerr << "list_latest_meta_open warmup unexpected count="
                      << (warm ? warm.value().size() : 0) << "\n";
            return 1;
        }
        for (std::size_t i = 0; i < kIters; ++i) {
            const auto t0 = Clock::now();
            auto res = repo->queryDocumentsForListProjection(opts);
            const auto t1 = Clock::now();
            if (!res || res.value().size() != 20) {
                std::cerr << "list_latest_meta_open failed\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("list_latest_meta_open", std::move(samples)));
    }

    // 5. cas_meta_flip_win: DocumentService::updateMetadata (--expect-meta status=open ->
    // corroborated)
    {
        constexpr std::size_t kIters = 100;
        std::vector<double> samples;
        samples.reserve(kIters);
        for (std::size_t i = 0; i < kIters; ++i) {
            UpdateMetadataRequest req;
            req.hash = openDocHashes[i];
            req.keyValues = {{"status", "corroborated"}};
            req.expectMetadata = {{"status", "open"}};
            const auto t0 = Clock::now();
            auto res = docService->updateMetadata(req);
            const auto t1 = Clock::now();
            if (!res || !res.value().success) {
                std::cerr << "cas_meta_flip_win failed: "
                          << (res ? "unsuccessful" : res.error().message) << "\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("cas_meta_flip_win", std::move(samples)));
    }

    // 6. cas_meta_flip_conflict: setMetadataBatchCas (--expect-meta status=open on corroborated
    // doc)
    {
        constexpr std::size_t kIters = 300;
        std::vector<double> samples;
        samples.reserve(kIters);
        const int64_t docId = corroboratedDocIds.front();
        const std::vector<std::pair<std::string, MetadataValue>> updates = {
            {"status", MetadataValue("corroborated")}};
        const std::vector<std::pair<std::string, std::string>> expect = {{"status", "open"}};
        for (std::size_t i = 0; i < kIters; ++i) {
            const auto t0 = Clock::now();
            auto res = repo->setMetadataBatchCas(docId, updates, expect);
            const auto t1 = Clock::now();
            if (res || res.error().code != ErrorCode::Conflict) {
                std::cerr << "cas_meta_flip_conflict expected Conflict\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("cas_meta_flip_conflict", std::move(samples)));
    }

    // 7. ingest_single_doc_meta: insertDocumentWithMetadata (500 docs x 6 metadata KVs)
    {
        constexpr std::size_t kDocs = 500;
        std::vector<double> samples;
        samples.reserve(kDocs);
        for (std::size_t i = 0; i < kDocs; ++i) {
            auto doc = makeDoc("/ingest/single/doc_" + std::to_string(i) + ".md",
                               makeHash("ingest_single", i), 4096);
            auto tags = makeMetadata("corroborated", i);
            const auto t0 = Clock::now();
            auto res = repo->insertDocumentWithMetadata(doc, tags);
            const auto t1 = Clock::now();
            if (!res) {
                std::cerr << "ingest_single_doc_meta failed: " << res.error().message << "\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("ingest_single_doc_meta", std::move(samples)));
    }

    // 8. ingest_batch_doc_meta: batchInsertDocumentsWithMetadata (1,000 docs in batches of 50 x 6
    // KVs)
    std::vector<int64_t> ftsDocIds;
    ftsDocIds.reserve(500);
    {
        constexpr std::size_t kTotalDocs = 1000;
        constexpr std::size_t kBatchSize = 50;
        std::vector<double> batchSamples;
        batchSamples.reserve(kTotalDocs / kBatchSize);
        for (std::size_t base = 0; base < kTotalDocs; base += kBatchSize) {
            std::vector<BatchDocumentInsert> batch;
            batch.reserve(kBatchSize);
            for (std::size_t i = 0; i < kBatchSize; ++i) {
                const std::size_t idx = base + i;
                BatchDocumentInsert item;
                item.info = makeDoc("/ingest/batch/doc_" + std::to_string(idx) + ".md",
                                    makeHash("ingest_batch", idx), 4096);
                item.tags = makeMetadata("corroborated", idx);
                batch.push_back(std::move(item));
            }
            const auto t0 = Clock::now();
            auto res = repo->batchInsertDocumentsWithMetadata(batch);
            const auto t1 = Clock::now();
            if (!res) {
                std::cerr << "ingest_batch_doc_meta failed: " << res.error().message << "\n";
                return 1;
            }
            batchSamples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
            for (const auto& outcome : res.value()) {
                if (ftsDocIds.size() < 500) {
                    ftsDocIds.push_back(outcome.documentId);
                }
            }
        }
        results.push_back(
            computeStats("ingest_batch_doc_meta (batch=50)", std::move(batchSamples), kTotalDocs));
    }

    // 9. ingest_content_and_fts: batchInsertContentAndIndex (500 docs x 4 KiB text on v51 FTS5)
    {
        constexpr std::size_t kBatchSize = 50;
        std::vector<double> batchSamples;
        batchSamples.reserve(ftsDocIds.size() / kBatchSize);
        for (std::size_t base = 0; base < ftsDocIds.size(); base += kBatchSize) {
            const std::size_t end = std::min(ftsDocIds.size(), base + kBatchSize);
            std::vector<BatchContentEntry> entries;
            entries.reserve(end - base);
            for (std::size_t i = base; i < end; ++i) {
                BatchContentEntry e;
                e.documentId = ftsDocIds[i];
                e.title = "Benchmark Document " + std::to_string(i);
                e.contentText = make4KiBText(i);
                e.mimeType = "text/markdown";
                e.extractionMethod = "plain_text";
                e.language = "en";
                entries.push_back(std::move(e));
            }
            const auto t0 = Clock::now();
            auto res = repo->batchInsertContentAndIndex(entries);
            const auto t1 = Clock::now();
            if (!res) {
                std::cerr << "ingest_content_and_fts failed: " << res.error().message << "\n";
                return 1;
            }
            batchSamples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("ingest_content_and_fts (batch=50)", std::move(batchSamples),
                                       ftsDocIds.size()));
    }

    // 10. watcher_delete_missing: DocumentService::deleteByName for missing absolute path
    {
        constexpr std::size_t kIters = 50;
        std::vector<double> samples;
        samples.reserve(kIters);
        for (std::size_t i = 0; i < kIters; ++i) {
            DeleteByNameRequest req;
            req.name = "/watched/workspace/src/missing_file_" + std::to_string(i) + ".cpp";
            req.force = true;
            req.exactPathOnly = true;
            const auto t0 = Clock::now();
            auto res = docService->deleteByName(req);
            const auto t1 = Clock::now();
            // Missing path returns NotFound (or empty deleted list)
            if (res && !res.value().deleted.empty()) {
                std::cerr << "watcher_delete_missing unexpectedly deleted a document\n";
                return 1;
            }
            samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
        results.push_back(computeStats("watcher_delete_missing", std::move(samples)));
    }

    printTable(results);

    // Print SQLite EXPLAIN QUERY PLAN for the key queries on the live seeded DB.
    pool->withConnection([&](Database& db) -> Result<void> {
        printExplainPlan(db, "list_latest_meta_open (current UNION ALL metadataPredicate)",
                         R"(WITH documents AS (
                SELECT h.file_path AS file_path, h.file_name AS file_name,
                       h.file_extension AS file_extension, h.modified_time AS modified_time,
                       h.indexed_time AS indexed_time, h.path_prefix AS path_prefix,
                       h.reverse_path AS reverse_path, h.path_hash AS path_hash,
                       h.parent_hash AS parent_hash, h.path_depth AS path_depth,
                       h.metadata_json AS location_metadata, 1 AS location_current, d.*
                FROM main.documents d JOIN document_path_heads h ON h.document_id = d.id
                WHERE h.deleted = 0
                  AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                UNION ALL
                SELECT d.file_path, d.file_name, d.file_extension, d.modified_time,
                       d.indexed_time, d.path_prefix, d.reverse_path, d.path_hash,
                       d.parent_hash, d.path_depth, NULL, 1, d.*
                FROM main.documents d
                WHERE NOT EXISTS (SELECT 1 FROM document_path_heads h WHERE h.file_path = d.file_path)
                  AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                  AND d.id = (SELECT candidate.id FROM main.documents candidate
                              WHERE candidate.path_hash = d.path_hash AND candidate.file_path = d.file_path
                                AND (candidate.expires_at IS NULL OR candidate.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                              ORDER BY COALESCE((SELECT value FROM metadata WHERE document_id = candidate.id AND key = 'is_latest'), '0') IN ('1', 'true') DESC,
                                       COALESCE((SELECT CAST(value AS INTEGER) FROM metadata WHERE document_id = candidate.id AND key = 'version'), 0) DESC,
                                       candidate.indexed_time DESC, candidate.id DESC LIMIT 1)
            )
            SELECT documents.id, documents.file_path
            FROM documents
            WHERE (expires_at IS NULL OR expires_at > 0)
              AND EXISTS (SELECT 1 FROM (
                    SELECT m.key, m.value FROM metadata m WHERE m.document_id = documents.id AND documents.location_metadata IS NULL
                    UNION ALL
                    SELECT key, value FROM json_each(documents.location_metadata)
                  ) effective_metadata WHERE key = 'status' AND value = 'open')
            ORDER BY indexed_time DESC, id DESC LIMIT 20)");

        printExplainPlan(
            db, "list_latest_meta_open (AFTER: pushed json_extract + idx_metadata_key_value_doc)",
            R"(WITH documents AS (
                SELECT h.file_path AS file_path, h.file_name AS file_name,
                       h.file_extension AS file_extension, h.modified_time AS modified_time,
                       h.indexed_time AS indexed_time, h.path_prefix AS path_prefix,
                       h.reverse_path AS reverse_path, h.path_hash AS path_hash,
                       h.parent_hash AS parent_hash, h.path_depth AS path_depth,
                       h.metadata_json AS location_metadata, 1 AS location_current, d.*
                FROM main.documents d JOIN document_path_heads h ON h.document_id = d.id
                WHERE h.deleted = 0
                  AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                  AND json_extract(h.metadata_json, '$."status"') = 'open'
                UNION ALL
                SELECT d.file_path, d.file_name, d.file_extension, d.modified_time,
                       d.indexed_time, d.path_prefix, d.reverse_path, d.path_hash,
                       d.parent_hash, d.path_depth, NULL, 1, d.*
                FROM main.documents d
                WHERE NOT EXISTS (SELECT 1 FROM document_path_heads h WHERE h.file_path = d.file_path)
                  AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                  AND d.id IN (SELECT m.document_id FROM metadata m WHERE m.key = 'status' AND m.value = 'open')
                  AND d.id = (SELECT candidate.id FROM main.documents candidate
                              WHERE candidate.path_hash = d.path_hash AND candidate.file_path = d.file_path
                                AND (candidate.expires_at IS NULL OR candidate.expires_at > CAST(strftime('%s', 'now') AS INTEGER))
                              ORDER BY COALESCE((SELECT value FROM metadata WHERE document_id = candidate.id AND key = 'is_latest'), '0') IN ('1', 'true') DESC,
                                       COALESCE((SELECT CAST(value AS INTEGER) FROM metadata WHERE document_id = candidate.id AND key = 'version'), 0) DESC,
                                       candidate.indexed_time DESC, candidate.id DESC LIMIT 1)
            )
            SELECT documents.id, documents.file_path
            FROM documents
            WHERE (expires_at IS NULL OR expires_at > 0)
            ORDER BY indexed_time DESC, id DESC LIMIT 20)");

        printExplainPlan(
            db, "watcher_delete_missing LIKE fallback (tryPathPatterns)",
            "SELECT id, file_path FROM documents WHERE file_path LIKE '%/missing_file_0.cpp'");

        printExplainPlan(
            db, "watcher_delete_missing exactPathOnly (findDocumentByExactPath)",
            "SELECT d.id, d.file_path FROM main.documents d "
            "JOIN document_path_heads h ON h.document_id = d.id "
            "WHERE h.deleted = 0 AND h.file_path = '/watched/workspace/src/missing_file_0.cpp'");

        printExplainPlan(db, "cas_claim head lookup",
                         "SELECT d.id, d.sha256_hash, d.expires_at, h.deleted, h.metadata_json "
                         "FROM document_path_heads h "
                         "LEFT JOIN main.documents d ON d.id = h.document_id "
                         "WHERE h.file_path = '/claims/bench_claim_0.json' LIMIT 1");

        return {};
    });

    docService.reset();
    contentStore.reset();
    repo.reset();
    pool->shutdown();
    pool.reset();
    return 0;
}
