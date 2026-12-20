// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/services.hpp>
#include <yams/daemon/components/DocumentRequestMapper.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/storage/corpus_stats.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace yams;
using namespace yams::metadata;
using namespace yams::search;

namespace {

struct TempRepoFixture {
    std::filesystem::path dir;
    std::filesystem::path dbPath;
    std::unique_ptr<ConnectionPool> pool;
    std::shared_ptr<MetadataRepository> repo;

    TempRepoFixture() {
        auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              ("yams_dir_prior_test_" + std::to_string(stamp));
        std::filesystem::create_directories(dir);
        dbPath = dir / "yams.db";

        ConnectionPoolConfig cfg;
        cfg.minConnections = 1;
        cfg.maxConnections = 4;
        pool = std::make_unique<ConnectionPool>(dbPath.string(), cfg);
        auto initRes = pool->initialize();
        REQUIRE(initRes.has_value());
        repo = std::make_shared<MetadataRepository>(*pool);
    }

    ~TempRepoFixture() {
        repo.reset();
        if (pool) {
            pool->shutdown();
            pool.reset();
        }
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    int64_t addDoc(const std::string& filePath, const std::string& content,
                   const std::vector<std::string>& docTags = {}) {
        DocumentInfo doc;
        doc.filePath = filePath;
        auto slash = filePath.rfind('/');
        doc.fileName = (slash != std::string::npos) ? filePath.substr(slash + 1) : filePath;
        auto dot = doc.fileName.rfind('.');
        doc.fileExtension = (dot != std::string::npos) ? doc.fileName.substr(dot) : "";
        doc.fileSize = static_cast<int64_t>(content.size());
        doc.sha256Hash = "hash_" + std::to_string(++counter_) + "_" + doc.fileName;
        doc.mimeType = "text/plain";
        doc.contentExtracted = true;
        doc.extractionStatus = ExtractionStatus::Success;
        auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        doc.createdTime = now;
        doc.modifiedTime = now;
        doc.indexedTime = now;

        auto idRes = repo->insertDocument(doc);
        REQUIRE(idRes.has_value());
        const int64_t docId = idRes.value();

        auto ptRes = repo->upsertPathTreeForDocument(doc, docId, /*isNewDocument=*/true, {});
        REQUIRE(ptRes.has_value());

        auto idxRes = repo->indexDocumentContent(docId, doc.fileName, content, "text/plain");
        REQUIRE(idxRes.has_value());

        for (const auto& t : docTags) {
            auto metaRes = repo->setMetadata(docId, "tag:" + t, MetadataValue(t));
            REQUIRE(metaRes.has_value());
        }
        return docId;
    }

    int64_t counter_{0};
};

} // namespace

TEST_CASE("Path-tree directory tags: storage, inheritance, and findDocumentsByTags",
          "[search][directory_prior][metadata]") {
    TempRepoFixture fix;

    const int64_t d1 = fix.addDoc("/ws/billing/v2/invoice.cpp", "invoice ledger", {"critical"});
    const int64_t d2 = fix.addDoc("/ws/billing/receipt.cpp", "receipt ledger");
    const int64_t d3 = fix.addDoc("/ws/auth/oauth/token.cpp", "oauth token", {"critical"});
    (void)d1;
    (void)d2;
    (void)d3;

    auto setRes = fix.repo->setPathTreeNodeTags("/ws/billing", {"finance", "payments"});
    REQUIRE(setRes.has_value());

    // listPathTreeDirectoriesWithTags returns directory nodes only (never file leaf nodes).
    auto dirsRes = fix.repo->listPathTreeDirectoriesWithTags();
    REQUIRE(dirsRes.has_value());
    bool foundBilling = false;
    for (const auto& entry : dirsRes.value()) {
        CHECK(entry.fullPath.find(".cpp") == std::string::npos);
        if (entry.fullPath == "/ws/billing") {
            foundBilling = true;
            CHECK(entry.tags == std::vector<std::string>{"finance", "payments"});
        }
    }
    CHECK(foundBilling);

    // Explicit directory tag inherits to nested descendants.
    auto byDirTag = fix.repo->findDocumentsByDirectoryTag("finance");
    REQUIRE(byDirTag.has_value());
    REQUIRE(byDirTag.value().size() == 2);

    // findDocumentsByTags resolves explicit directory tags + per-doc tags with matchAll=true.
    auto andRes = fix.repo->findDocumentsByTags({"finance", "critical"}, /*matchAll=*/true);
    REQUIRE(andRes.has_value());
    REQUIRE(andRes.value().size() == 1);
    CHECK(andRes.value()[0].filePath == "/ws/billing/v2/invoice.cpp");

    // Virtual dir:<prefix> tag resolves via path_tree prefix without per-doc metadata duplication.
    auto virtualRes = fix.repo->findDocumentsByTags({"dir:/ws/auth"}, /*matchAll=*/false);
    REQUIRE(virtualRes.has_value());
    REQUIRE(virtualRes.value().size() == 1);
    CHECK(virtualRes.value()[0].filePath == "/ws/auth/oauth/token.cpp");
}

TEST_CASE("SearchEngine directory prior lifts matching subsystem and strips common prefix",
          "[search][directory_prior]") {
    TempRepoFixture fix;

    // 6 distinct directories under a shared absolute prefix /Users/demo/repo/.
    fix.addDoc("/Users/demo/repo/src/storage/retry.cpp",
               "retry policy exponential backoff timeout handler");
    fix.addDoc("/Users/demo/repo/src/network/retry.cpp",
               "retry policy exponential backoff timeout handler");
    fix.addDoc("/Users/demo/repo/src/mcp/protocol.cpp", "json rpc transport framing");
    fix.addDoc("/Users/demo/repo/src/daemon/service.cpp", "background worker lifecycle");
    fix.addDoc("/Users/demo/repo/src/cli/main.cpp", "command line argument parser");
    fix.addDoc("/Users/demo/repo/src/vector/index.cpp", "nearest neighbor cosine distance");

    SearchEngineConfig cfg;
    cfg.v2.enableSimeonLexical = false;
    cfg.v2.enableVector = false;
    cfg.enableDirectoryPrior = true;
    cfg.directoryPriorWeight = 0.15f;
    cfg.directoryPriorMinDirs = 4;

    SearchEngine engine(fix.repo, nullptr, nullptr, nullptr, cfg);

    // Query naming "storage" lifts /src/storage/retry.cpp over identical /src/network/retry.cpp.
    SearchParams params;
    params.limit = 10;
    auto resp = engine.searchWithResponse("storage retry policy backoff", params);
    REQUIRE(resp.has_value());
    REQUIRE(resp.value().results.size() >= 2);
    CHECK(resp.value().results[0].document.filePath == "/Users/demo/repo/src/storage/retry.cpp");
    CHECK(resp.value().debugStats["dir_prior_active"] == "1");

    // Query naming "network" lifts /src/network/retry.cpp to #1.
    auto netResp = engine.searchWithResponse("network retry policy backoff", params);
    REQUIRE(netResp.has_value());
    REQUIRE(netResp.value().results.size() >= 2);
    CHECK(netResp.value().results[0].document.filePath == "/Users/demo/repo/src/network/retry.cpp");
    CHECK(netResp.value().debugStats["dir_prior_active"] == "1");

    // Shared root prefix tokens ("users", "demo", "repo") are filtered out (>40% dir frequency).
    auto prefixResp = engine.searchWithResponse("demo retry policy backoff", params);
    REQUIRE(prefixResp.has_value());
    CHECK(prefixResp.value().debugStats["dir_prior_active"] == "0");

    // Turning enableDirectoryPrior off disables the stage cleanly.
    cfg.enableDirectoryPrior = false;
    engine.setConfig(cfg);
    auto offResp = engine.searchWithResponse("storage retry policy backoff", params);
    REQUIRE(offResp.has_value());
    CHECK(offResp.value().debugStats["dir_prior_active"] == "0");
}

TEST_CASE("Explicit directory tags direct unscoped search and scope tag filters",
          "[search][directory_prior]") {
    TempRepoFixture fix;

    // Only 2 directories (< default minDirs=4), but explicitly tagged.
    fix.addDoc("/ws/team_alpha/v2/handler.cpp", "process webhook payload retry queue");
    fix.addDoc("/ws/team_beta/v2/handler.cpp", "process webhook payload retry queue");

    REQUIRE(fix.repo->setPathTreeNodeTags("/ws/team_alpha", {"billing"}).has_value());
    REQUIRE(fix.repo->setPathTreeNodeTags("/ws/team_beta", {"notifications"}).has_value());

    SearchEngineConfig cfg;
    cfg.v2.enableSimeonLexical = false;
    cfg.v2.enableVector = false;
    cfg.enableDirectoryPrior = true;
    cfg.directoryPriorWeight = 0.15f;
    cfg.directoryPriorMinDirs = 4;

    SearchEngine engine(fix.repo, nullptr, nullptr, nullptr, cfg);

    // Unscoped query mentioning "billing" lifts /ws/team_alpha/v2/handler.cpp via inherited dir
    // tag.
    SearchParams unscoped;
    unscoped.limit = 5;
    auto resp = engine.searchWithResponse("billing webhook payload", unscoped);
    REQUIRE(resp.has_value());
    REQUIRE(resp.value().results.size() == 2);
    CHECK(resp.value().results[0].document.filePath == "/ws/team_alpha/v2/handler.cpp");
    CHECK(resp.value().debugStats["dir_prior_active"] == "1");

    // Scoped tag search uses the explicit directory tag seamlessly.
    SearchParams scoped;
    scoped.limit = 5;
    scoped.tags = {"notifications"};
    auto scopedResp = engine.searchWithResponse("webhook payload", scoped);
    REQUIRE(scopedResp.has_value());
    REQUIRE(scopedResp.value().results.size() == 1);
    CHECK(scopedResp.value().results[0].document.filePath == "/ws/team_beta/v2/handler.cpp");
}

TEST_CASE("Flat corpus self-gates directory prior OFF with zero score delta",
          "[search][directory_prior]") {
    TempRepoFixture fix;

    for (int i = 0; i < 16; ++i) {
        fix.addDoc("/beir_flat/doc_" + std::to_string(i) + ".txt",
                   "clinical trial biomarker analysis cohort " + std::to_string(i));
    }

    SearchEngineConfig cfgOn;
    cfgOn.v2.enableSimeonLexical = false;
    cfgOn.v2.enableVector = false;
    cfgOn.enableDirectoryPrior = true;
    cfgOn.directoryPriorWeight = 0.15f;
    cfgOn.directoryPriorMinDirs = 4;

    SearchEngineConfig cfgOff = cfgOn;
    cfgOff.enableDirectoryPrior = false;

    SearchEngine engineOn(fix.repo, nullptr, nullptr, nullptr, cfgOn);
    SearchEngine engineOff(fix.repo, nullptr, nullptr, nullptr, cfgOff);

    SearchParams params;
    params.limit = 10;
    auto rOn = engineOn.searchWithResponse("beir_flat clinical trial biomarker", params);
    auto rOff = engineOff.searchWithResponse("beir_flat clinical trial biomarker", params);
    REQUIRE(rOn.has_value());
    REQUIRE(rOff.has_value());
    CHECK(rOn.value().debugStats["dir_prior_active"] == "0");
    CHECK(rOn.value().debugStats["dir_prior_dirs"] == "0");
    REQUIRE(rOn.value().results.size() == rOff.value().results.size());
    for (size_t i = 0; i < rOn.value().results.size(); ++i) {
        CHECK(rOn.value().results[i].document.id == rOff.value().results[i].document.id);
        CHECK(rOn.value().results[i].score == Catch::Approx(rOff.value().results[i].score));
    }
}

TEST_CASE("Selectivity-gated tag pushdown rescues selective doc buried past poolLimit",
          "[search][directory_prior][pushdown]") {
    TempRepoFixture fix;

    // Insert 450 high-TF bulk docs matching "aurora_signal" (> kFilteredMinPool = 400).
    for (int i = 0; i < 450; ++i) {
        fix.addDoc("/bulk/part_" + std::to_string(i % 10) + "/doc_" + std::to_string(i) + ".txt",
                   "aurora_signal aurora_signal aurora_signal aurora_signal aurora_signal "
                   "bulk filler document " +
                       std::to_string(i));
    }
    // Insert 1 long doc with a single occurrence of "aurora_signal" (lowest BM25 in global pool)
    // inside a tagged directory.
    std::string longNoise;
    for (int i = 0; i < 200; ++i) {
        longNoise += "background telemetry prose filler word" + std::to_string(i) + " ";
    }
    fix.addDoc("/rare/needle.txt", longNoise + " aurora_signal");
    REQUIRE(fix.repo->setPathTreeNodeTags("/rare", {"needle_dir"}).has_value());

    // Refresh CorpusStats cache after bulk inserts.
    (void)fix.repo->getCorpusStats();

    SearchEngineConfig cfg;
    cfg.v2.enableSimeonLexical = false;
    cfg.v2.enableVector = false;
    cfg.v2.candidateLimit = 50; // filtered poolLimit becomes max(50*4, 400) = 400 < 451 total docs
    cfg.enableSelectiveFilterPushdown = true;

    SearchEngine engine(fix.repo, nullptr, nullptr, nullptr, cfg);

    SearchParams params;
    params.limit = 10;
    params.tags = {"needle_dir"};
    auto resp = engine.searchWithResponse("aurora_signal", params);
    REQUIRE(resp.has_value());
    CHECK(resp.value().debugStats["tag_filter_pushdown"] == "1");
    REQUIRE(resp.value().results.size() == 1);
    CHECK(resp.value().results[0].document.filePath == "/rare/needle.txt");
}

TEST_CASE("Directory tags tunnel cleanly through AddOptions and strip from single-doc metadata",
          "[search][directory_prior][ingest]") {
    app::services::AddOptions opts;
    opts.path = "/tmp/example_dir";
    opts.recursive = true;
    opts.directoryTags = {"storage", "critical-path"};
    opts.metadata["owner"] = "core";

    auto ipcReq = app::services::DocumentIngestionService::buildRequest(opts);
    auto it = ipcReq.metadata.find(std::string(app::services::kDirectoryTagsMetadataKey));
    REQUIRE(it != ipcReq.metadata.end());
    CHECK(app::services::decodeDirectoryTagsMetadata(it->second) ==
          std::vector<std::string>{"storage", "critical-path"});

    // Single-document request mapping strips the internal tunneling key.
    auto storeReq = daemon::dispatch::mapStoreDocumentRequest(ipcReq);
    CHECK(storeReq.metadata.find(std::string(app::services::kDirectoryTagsMetadataKey)) ==
          storeReq.metadata.end());
    CHECK(storeReq.metadata["owner"] == "core");
}
