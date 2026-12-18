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
#include <chrono>
#include <filesystem>
#include <memory>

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

    // All three full-corpus scans must defer without scanning or mutating documents.
    const auto orphanDeferred = fx.repair->testing_cleanOrphanedMetadata(/*dryRun=*/false);
    CHECK(orphanDeferred.processed == 0);
    CHECK(orphanDeferred.succeeded == 0);
    CHECK(orphanDeferred.message.find("deferred") != std::string::npos);

    const auto mimeDeferred = fx.repair->testing_repairMimeTypes();
    CHECK(mimeDeferred.processed == 0);
    CHECK(mimeDeferred.succeeded == 0);
    CHECK(mimeDeferred.message.find("deferred") != std::string::npos);

    const auto dlDeferred = fx.repair->testing_repairDownloads(/*dryRun=*/false);
    CHECK(dlDeferred.processed == 0);
    CHECK(dlDeferred.succeeded == 0);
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
        CHECK(orphanRes.message.find("deferred") != std::string::npos);

        const auto mimeRes = fx.repair->testing_repairMimeTypes();
        CHECK(mimeRes.processed == 0);
        CHECK(mimeRes.message.find("deferred") != std::string::npos);

        const auto dlRes = fx.repair->testing_repairDownloads(/*dryRun=*/true);
        CHECK(dlRes.processed == 0);
        CHECK(dlRes.message.find("deferred") != std::string::npos);
    }
}
