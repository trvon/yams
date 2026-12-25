// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors
//
// Regression coverage for Slice 4: full-corpus repair scans (orphans, mime, downloads) must
// honor ResourceGovernor pressure levels and host-pressure deferral (DeferrableWork::RepairScan).

#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store_builder.h>
#include <yams/daemon/components/HostPressure.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>

using namespace yams;
using namespace yams::daemon;

namespace {

HostPressureSample psiSample(double cpuSome10, double memSome10, double ioSome10) {
    HostPressureSample s;
    s.source = HostPressureSource::Psi;
    s.cpuSomeAvg10 = cpuSome10;
    s.memorySomeAvg10 = memSome10;
    s.ioSomeAvg10 = ioSome10;
    return s;
}

class GovernorResetGuard {
public:
    GovernorResetGuard()
        : prevMaxDeferral_(TuneAdvisor::backgroundMaxDeferralMs()),
          savedStartupTime_(ResourceGovernor::instance().testing_endStartupGrace()) {}
    ~GovernorResetGuard() {
        auto& gov = ResourceGovernor::instance();
        gov.testing_setHostPressureSampler(nullptr);
        gov.testing_setPressureState(ResourcePressureLevel::Normal,
                                     std::chrono::steady_clock::now());
        gov.testing_updateScalingCaps(ResourcePressureLevel::Normal);
        TuneAdvisor::setBackgroundMaxDeferralMs(prevMaxDeferral_);
        gov.testing_setHostPressureSampler([] { return psiSample(0.0, 0.0, 0.0); });
        gov.tick(nullptr);
        (void)gov.admitDeferrable(DeferrableWork::RepairScan);
        gov.testing_setHostPressureSampler(nullptr);
        gov.testing_restoreStartupTime(savedStartupTime_);
    }

private:
    std::uint32_t prevMaxDeferral_;
    std::chrono::steady_clock::time_point savedStartupTime_;
};

struct RepairScanFixture {
    std::filesystem::path tempDir;
    std::shared_ptr<metadata::ConnectionPool> pool;
    std::shared_ptr<metadata::MetadataRepository> repo;
    std::shared_ptr<api::IContentStore> store;
    std::unique_ptr<RepairService> repair;

    RepairScanFixture() {
        tempDir = std::filesystem::temp_directory_path() /
                  ("yams_repair_gov_" +
                   std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(tempDir / "storage");

        metadata::ConnectionPoolConfig poolCfg{};
        poolCfg.minConnections = 1;
        poolCfg.maxConnections = 2;
        pool = std::make_shared<metadata::ConnectionPool>((tempDir / "yams.db").string(), poolCfg);
        REQUIRE(pool->initialize().has_value());
        repo = std::make_shared<metadata::MetadataRepository>(*pool);

        auto storeRes = api::ContentStoreBuilder()
                            .withStoragePath(tempDir / "storage")
                            .withChunkSize(65536)
                            .withCompression(false)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        store = std::shared_ptr<api::IContentStore>(std::move(storeRes).value());

        RepairServiceContext ctx;
        ctx.getMetadataRepo = [this]() { return repo; };
        ctx.getContentStore = [this]() { return store; };
        RepairService::Config cfg;
        cfg.dataDir = tempDir;
        repair = std::make_unique<RepairService>(std::move(ctx), nullptr, std::function<size_t()>{},
                                                 cfg);
    }

    ~RepairScanFixture() {
        repair.reset();
        store.reset();
        repo.reset();
        pool.reset();
        std::error_code ec;
        std::filesystem::remove_all(tempDir, ec);
    }

    void seedDocs() {
        // 1. Orphan doc (no blob in content store)
        metadata::DocumentInfo orphan;
        orphan.filePath = "/tmp/orphan.txt";
        orphan.fileName = "orphan.txt";
        orphan.fileExtension = ".txt";
        orphan.sha256Hash = "0000000000000000000000000000000000000000000000000000000000000001";
        orphan.mimeType = "text/plain";
        orphan.fileSize = 16;
        REQUIRE(repo->insertDocument(orphan).has_value());

        // 2. MIME-repairable doc (generic octet-stream on a .md file)
        metadata::DocumentInfo mimeDoc;
        mimeDoc.filePath = "/tmp/readme.md";
        mimeDoc.fileName = "readme.md";
        mimeDoc.fileExtension = ".md";
        mimeDoc.sha256Hash = "0000000000000000000000000000000000000000000000000000000000000002";
        mimeDoc.mimeType = "application/octet-stream";
        mimeDoc.fileSize = 32;
        REQUIRE(repo->insertDocument(mimeDoc).has_value());

        // 3. URL download doc
        metadata::DocumentInfo dlDoc;
        dlDoc.filePath = "https://example.com/files/report.pdf";
        dlDoc.fileName = "https://example.com/files/report.pdf";
        dlDoc.fileExtension = "";
        dlDoc.sha256Hash = "0000000000000000000000000000000000000000000000000000000000000003";
        dlDoc.mimeType = "application/pdf";
        dlDoc.fileSize = 64;
        REQUIRE(repo->insertDocument(dlDoc).has_value());
    }
};

} // namespace

TEST_CASE("Repair scans defer under elevated host pressure and resume when pressure clears",
          "[daemon][repair][governance]") {
    GovernorResetGuard guard;
    RepairScanFixture fx;
    fx.seedDocs();

    auto& gov = ResourceGovernor::instance();
    TuneAdvisor::setBackgroundMaxDeferralMs(60'000);
    gov.testing_setPressureState(ResourcePressureLevel::Normal, std::chrono::steady_clock::now());
    gov.testing_updateScalingCaps(ResourcePressureLevel::Normal);
    gov.testing_setHostPressureSampler([] { return psiSample(95.0, 0.0, 0.0); });
    gov.tick(nullptr);

    // All three full-corpus scans must defer without scanning or mutating documents,
    // and report failed >= 1 so callers never mistake deferral for clean success.
    const auto orphanDeferred = fx.repair->testing_cleanOrphanedMetadata(/*dryRun=*/false);
    CHECK(orphanDeferred.processed == 0);
    CHECK(orphanDeferred.succeeded == 0);
    CHECK(orphanDeferred.failed >= 1);
    CHECK(orphanDeferred.message.find("deferred") != std::string::npos);

    const auto mimeDeferred = fx.repair->testing_repairMimeTypes();
    CHECK(mimeDeferred.processed == 0);
    CHECK(mimeDeferred.succeeded == 0);
    CHECK(mimeDeferred.failed >= 1);
    CHECK(mimeDeferred.message.find("deferred") != std::string::npos);

    const auto dlDeferred = fx.repair->testing_repairDownloads(/*dryRun=*/false);
    CHECK(dlDeferred.processed == 0);
    CHECK(dlDeferred.succeeded == 0);
    CHECK(dlDeferred.failed >= 1);
    CHECK(dlDeferred.message.find("deferred") != std::string::npos);

    const auto deferred = gov.deferredWork();
    CHECK(std::find(deferred.begin(), deferred.end(), DeferrableWork::RepairScan) !=
          deferred.end());

    // Once host pressure clears, all three scans proceed normally.
    gov.testing_setHostPressureSampler([] { return psiSample(1.0, 0.0, 0.0); });
    gov.tick(nullptr);

    const auto mimeRan = fx.repair->testing_repairMimeTypes();
    CHECK(mimeRan.processed >= 3);

    const auto dlRan = fx.repair->testing_repairDownloads(/*dryRun=*/true);
    CHECK(dlRan.processed == 1);
    CHECK(dlRan.skipped == 1);

    const auto orphanRan = fx.repair->testing_cleanOrphanedMetadata(/*dryRun=*/true);
    CHECK(orphanRan.processed >= 3);
}

TEST_CASE("Repair scans defer under Critical and Emergency daemon resource pressure",
          "[daemon][repair][governance]") {
    GovernorResetGuard guard;
    RepairScanFixture fx;
    fx.seedDocs();

    auto& gov = ResourceGovernor::instance();
    gov.testing_setHostPressureSampler([] { return psiSample(1.0, 0.0, 0.0); });
    gov.tick(nullptr);

    for (auto level : {ResourcePressureLevel::Critical, ResourcePressureLevel::Emergency}) {
        gov.testing_setPressureState(level, std::chrono::steady_clock::now());
        gov.testing_updateScalingCaps(level);

        const auto orphanRes = fx.repair->testing_cleanOrphanedMetadata(/*dryRun=*/true);
        CHECK(orphanRes.processed == 0);
        CHECK(orphanRes.failed >= 1);
        CHECK(orphanRes.message.find("deferred") != std::string::npos);

        const auto mimeRes = fx.repair->testing_repairMimeTypes();
        CHECK(mimeRes.processed == 0);
        CHECK(mimeRes.failed >= 1);
        CHECK(mimeRes.message.find("deferred") != std::string::npos);

        const auto dlRes = fx.repair->testing_repairDownloads(/*dryRun=*/true);
        CHECK(dlRes.processed == 0);
        CHECK(dlRes.failed >= 1);
        CHECK(dlRes.message.find("deferred") != std::string::npos);
    }
}

TEST_CASE("executeRepair surfaces deferred status, honors foreground, and shares one DeferralGate "
          "pass across repairAll operations",
          "[daemon][repair][governance]") {
    GovernorResetGuard guard;
    RepairScanFixture fx;
    fx.seedDocs();

    auto& gov = ResourceGovernor::instance();
    TuneAdvisor::setBackgroundMaxDeferralMs(60'000);
    gov.testing_setPressureState(ResourcePressureLevel::Normal, std::chrono::steady_clock::now());
    gov.testing_updateScalingCaps(ResourcePressureLevel::Normal);
    gov.testing_setHostPressureSampler([] { return psiSample(95.0, 0.0, 0.0); });
    gov.tick(nullptr);

    SECTION("background repair deferral reports success=false with explicit error messages") {
        RepairRequest req;
        req.repairOrphans = true;
        req.repairMime = true;
        req.dryRun = true;
        req.foreground = false;

        const auto resp = fx.repair->executeRepair(req, {});
        CHECK_FALSE(resp.success);
        CHECK(resp.totalFailed >= 2);
        REQUIRE(resp.errors.size() >= 2);
        CHECK(resp.errors[0].find("deferred") != std::string::npos);
    }

    SECTION("foreground repair bypasses host-pressure deferral") {
        RepairRequest req;
        req.repairOrphans = true;
        req.repairMime = true;
        req.repairDownloads = true;
        req.repairPathTree = true;
        req.repairDedupe = true;
        req.dryRun = true;
        req.foreground = true;

        const auto resp = fx.repair->executeRepair(req, {});
        CHECK(resp.success);
        CHECK(resp.errors.empty());
        CHECK(resp.totalOperations == 5);
    }

    SECTION("forced DeferralGate pass after max deferral covers all 5 scans in one run") {
        TuneAdvisor::setBackgroundMaxDeferralMs(1);
        // Prime the deferral gate so it enters the deferring state.
        CHECK_FALSE(gov.admitDeferrable(DeferrableWork::RepairScan));
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

        RepairRequest req;
        req.repairOrphans = true;
        req.repairMime = true;
        req.repairDownloads = true;
        req.repairPathTree = true;
        req.repairDedupe = true;
        req.dryRun = true;
        req.foreground = false;

        // With a single per-run DeferralGate admission, all 5 scans share the forced pass
        // instead of orphans consuming it and re-deferring the remaining 4.
        const auto resp = fx.repair->executeRepair(req, {});
        CHECK(resp.success);
        CHECK(resp.errors.empty());
        REQUIRE(resp.operationResults.size() == 5);
        for (const auto& op : resp.operationResults) {
            INFO("operation=" << op.operation << " message=" << op.message);
            CHECK(op.message.find("deferred") == std::string::npos);
        }
    }
}

TEST_CASE("Repair scans cancel cleanly on service shutdown", "[daemon][repair][governance]") {
    GovernorResetGuard guard;
    RepairScanFixture fx;
    fx.seedDocs();

    auto& gov = ResourceGovernor::instance();
    gov.testing_setHostPressureSampler([] { return psiSample(1.0, 0.0, 0.0); });
    gov.tick(nullptr);

    fx.repair->stop();

    const auto orphanRes = fx.repair->testing_cleanOrphanedMetadata(/*dryRun=*/true);
    CHECK(orphanRes.failed >= 1);
    CHECK(orphanRes.message.find("cancelled") != std::string::npos);

    const auto mimeRes = fx.repair->testing_repairMimeTypes();
    CHECK(mimeRes.failed >= 1);
    CHECK(mimeRes.message.find("cancelled") != std::string::npos);

    const auto dlRes = fx.repair->testing_repairDownloads(/*dryRun=*/true);
    CHECK(dlRes.failed >= 1);
    CHECK(dlRes.message.find("cancelled") != std::string::npos);

    const auto pathRes = fx.repair->testing_rebuildPathTree(/*dryRun=*/false, {}, nullptr);
    CHECK(pathRes.failed >= 1);
    CHECK(pathRes.message.find("cancelled") != std::string::npos);

    RepairRequest req;
    req.repairOrphans = true;
    req.repairDedupe = true;
    req.dryRun = true;
    const auto resp = fx.repair->executeRepair(req, {});
    CHECK_FALSE(resp.success);
    CHECK_FALSE(resp.errors.empty());
}

TEST_CASE("Repair scans enforce mid-scan governance in MIME, dedupe, and path-tree loops",
          "[daemon][repair][governance]") {
    GovernorResetGuard guard;
    RepairScanFixture fx;

    auto& gov = ResourceGovernor::instance();
    gov.testing_setPressureState(ResourcePressureLevel::Normal, std::chrono::steady_clock::now());
    gov.testing_updateScalingCaps(ResourcePressureLevel::Normal);
    gov.testing_setHostPressureSampler([] { return psiSample(1.0, 0.0, 0.0); });
    gov.tick(nullptr);

    SECTION("repairMimeTypes aborts inside a 5000-doc batch when Critical pressure hits") {
        for (int i = 0; i < 300; ++i) {
            metadata::DocumentInfo doc;
            doc.filePath = "/tmp/mime_" + std::to_string(i) + ".md";
            doc.fileName = "mime_" + std::to_string(i) + ".md";
            doc.fileExtension = ".md";
            std::string suffix = std::to_string(1000 + i);
            doc.sha256Hash = std::string(64 - suffix.size(), 'a') + suffix;
            doc.mimeType = "application/octet-stream";
            doc.fileSize = 16;
            REQUIRE(fx.repo->insertDocument(doc).has_value());
        }

        RepairRequest req;
        req.repairMime = true;
        req.dryRun = false;
        req.foreground = false;

        // First progress event fires at 100 docs; flip pressure to Critical before stride 256.
        std::atomic<bool> tripped{false};
        const auto resp = fx.repair->executeRepair(req, [&](const RepairEvent& ev) {
            if (ev.operation == "mime" && ev.phase == "repairing" && ev.processed >= 100 &&
                !tripped.exchange(true)) {
                gov.testing_setPressureState(ResourcePressureLevel::Critical,
                                             std::chrono::steady_clock::now());
                gov.testing_updateScalingCaps(ResourcePressureLevel::Critical);
            }
        });

        CHECK_FALSE(resp.success);
        REQUIRE(resp.operationResults.size() == 1);
        const auto& mimeRes = resp.operationResults[0];
        CHECK(mimeRes.failed >= 1);
        CHECK(mimeRes.processed == 256);
        CHECK(mimeRes.message.find("deferred mid-scan") != std::string::npos);
    }

    SECTION("applySemanticDedupe aborts mid-loop when Critical pressure hits") {
        const auto now =
            std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
        for (int g = 0; g < 3; ++g) {
            metadata::DocumentInfo canon;
            canon.filePath = "/tmp/dedupe_c_" + std::to_string(g) + ".txt";
            canon.fileName = "dedupe_c_" + std::to_string(g) + ".txt";
            canon.fileExtension = ".txt";
            canon.sha256Hash = std::string(63, 'b') + std::to_string(g);
            canon.mimeType = "text/plain";
            canon.fileSize = 10;
            auto canonId = fx.repo->insertDocument(canon);
            REQUIRE(canonId.has_value());

            metadata::DocumentInfo dup;
            dup.filePath = "/tmp/dedupe_d_" + std::to_string(g) + ".txt";
            dup.fileName = "dedupe_d_" + std::to_string(g) + ".txt";
            dup.fileExtension = ".txt";
            dup.sha256Hash = std::string(63, 'c') + std::to_string(g);
            dup.mimeType = "text/plain";
            dup.fileSize = 10;
            auto dupId = fx.repo->insertDocument(dup);
            REQUIRE(dupId.has_value());

            metadata::SemanticDuplicateGroup grp;
            grp.groupKey = "semantic:gov-group-" + std::to_string(g);
            grp.algorithmVersion = "v1";
            grp.status = "suggested";
            grp.reviewState = "pending";
            grp.canonicalDocumentId = canonId.value();
            grp.memberCount = 2;
            grp.maxPairScore = 0.98;
            grp.threshold = 0.90;
            grp.createdAt = now;
            grp.updatedAt = now;
            grp.lastComputedAt = now;
            auto grpId = fx.repo->upsertSemanticDuplicateGroup(grp);
            REQUIRE(grpId.has_value());

            metadata::SemanticDuplicateGroupMember mCanon;
            mCanon.documentId = canonId.value();
            mCanon.role = "canonical";
            mCanon.decision = "keep";
            mCanon.createdAt = now;
            mCanon.updatedAt = now;

            metadata::SemanticDuplicateGroupMember mDup;
            mDup.documentId = dupId.value();
            mDup.role = "duplicate";
            mDup.decision = "unknown";
            mDup.createdAt = now;
            mDup.updatedAt = now;
            REQUIRE(fx.repo->replaceSemanticDuplicateGroupMembers(grpId.value(), {mCanon, mDup})
                        .has_value());
        }

        RepairRequest req;
        req.repairDedupe = true;
        req.dryRun = true;
        req.foreground = false;

        std::atomic<bool> tripped{false};
        const auto resp = fx.repair->executeRepair(req, [&](const RepairEvent& ev) {
            if (ev.operation == "dedupe" && ev.phase == "repairing" && ev.processed >= 1 &&
                !tripped.exchange(true)) {
                gov.testing_setPressureState(ResourcePressureLevel::Critical,
                                             std::chrono::steady_clock::now());
                gov.testing_updateScalingCaps(ResourcePressureLevel::Critical);
            }
        });

        CHECK_FALSE(resp.success);
        REQUIRE(resp.operationResults.size() == 1);
        const auto& dedupeRes = resp.operationResults[0];
        CHECK(dedupeRes.failed >= 1);
        CHECK(dedupeRes.processed == 1);
        CHECK(dedupeRes.message.find("deferred mid-scan") != std::string::npos);
    }

    SECTION("rebuildPathTree aborts mid-scan when Critical pressure hits") {
        // Default PathTreeRepairOptions::batchSize is 500, so 520 docs spans 2 batches and lets
        // the progress callback after batch 1 flip ResourceGovernor to Critical before batch 2.
        constexpr int kDocs = 520;
        for (int i = 0; i < kDocs; ++i) {
            metadata::DocumentInfo doc;
            doc.filePath = "/tmp/ptree_" + std::to_string(i) + ".txt";
            doc.fileName = "ptree_" + std::to_string(i) + ".txt";
            doc.fileExtension = ".txt";
            std::string suffix = std::to_string(2000 + i);
            doc.sha256Hash = std::string(64 - suffix.size(), 'd') + suffix;
            doc.mimeType = "text/plain";
            doc.fileSize = 12;
            REQUIRE(fx.repo->insertDocument(doc).has_value());
        }

        RepairRequest req;
        req.repairPathTree = true;
        req.dryRun = false;
        req.foreground = false;

        std::atomic<bool> tripped{false};
        const auto resp = fx.repair->executeRepair(req, [&](const RepairEvent& ev) {
            if (ev.operation == "path_tree" && ev.phase == "repairing" && ev.processed > 0 &&
                !tripped.exchange(true)) {
                gov.testing_setPressureState(ResourcePressureLevel::Critical,
                                             std::chrono::steady_clock::now());
                gov.testing_updateScalingCaps(ResourcePressureLevel::Critical);
            }
        });

        CHECK_FALSE(resp.success);
        REQUIRE(resp.operationResults.size() == 1);
        const auto& ptRes = resp.operationResults[0];
        CHECK(ptRes.failed >= 1);
        CHECK(ptRes.succeeded == 500);
        CHECK(ptRes.succeeded < static_cast<uint64_t>(kDocs));
        CHECK(ptRes.message.find("deferred mid-scan") != std::string::npos);
    }

    SECTION("newly governed operations (fts5, stuck_docs) defer under Critical pressure") {
        fx.seedDocs();
        gov.testing_setPressureState(ResourcePressureLevel::Critical,
                                     std::chrono::steady_clock::now());
        gov.testing_updateScalingCaps(ResourcePressureLevel::Critical);

        RepairRequest req;
        req.repairFts5 = true;
        req.repairStuckDocs = true;
        req.dryRun = true;
        req.foreground = false;

        const auto resp = fx.repair->executeRepair(req, {});
        CHECK_FALSE(resp.success);
        REQUIRE(resp.operationResults.size() == 2);
        for (const auto& opRes : resp.operationResults) {
            CHECK(opRes.failed >= 1);
            CHECK(opRes.message.find("deferred") != std::string::npos);
        }
    }
}
