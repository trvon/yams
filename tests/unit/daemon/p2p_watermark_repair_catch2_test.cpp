#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/ipc/proto_serializer.h>

#include <nlohmann/json.hpp>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>

#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

std::atomic<std::uint64_t> gTempDirSeq{0};

struct ScopedTempDir {
    std::filesystem::path path;
    ScopedTempDir() {
        const auto seq = gTempDirSeq.fetch_add(1, std::memory_order_relaxed);
#ifdef _WIN32
        const long long pid = 0;
#else
        const auto pid = static_cast<long long>(::getpid());
#endif
        path = std::filesystem::temp_directory_path() /
               ("yams-p2p-repair-test-" + std::to_string(pid) + "-" + std::to_string(seq) + "-" +
                std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(path);
    }
    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

void writeFile(const std::filesystem::path& p, const std::string& content) {
    std::filesystem::create_directories(p.parent_path());
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    REQUIRE(out.is_open());
    out << content;
}

std::string readFile(const std::filesystem::path& p) {
    std::ifstream in(p, std::ios::binary);
    REQUIRE(in.is_open());
    std::ostringstream buf;
    buf << in.rdbuf();
    return buf.str();
}

} // namespace

TEST_CASE("P2P watermark repair: healthy aligned epoch is a no-op without force",
          "[daemon][p2p][repair]") {
    ScopedTempDir tmp;
    const auto dataDir = tmp.path / "data";
    const auto configPath = tmp.path / "config.toml";
    const auto manifestPath = tmp.path / "sync-writers.json";

    writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
    writeFile(manifestPath,
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","trusted_writers":[]})");
    writeFile(configPath, "[memory_sync]\nenabled = true\ncorpus_epoch = 1\n");

    yams::daemon::P2pEpochRepairSpec spec;
    spec.dataDir = dataDir;
    spec.configFilePath = configPath;
    spec.writerAuthManifestPath = manifestPath;
    spec.corpusId = "personal-memory";
    spec.configuredEpoch = 1;

    auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
    REQUIRE(res.has_value());
    CHECK_FALSE(res.value().divergenceDetected);
    CHECK_FALSE(res.value().repaired);
    CHECK(res.value().previousEpoch == 1);
    CHECK(res.value().nextEpoch == 1);
    CHECK(std::filesystem::exists(dataDir / "p2p" / "authenticated-store-v1.json"));
}

TEST_CASE("P2P watermark repair: dry-run reports divergence without mutating disk",
          "[daemon][p2p][repair]") {
    ScopedTempDir tmp;
    const auto dataDir = tmp.path / "data";
    const auto configPath = tmp.path / "config.toml";
    const auto manifestPath = tmp.path / "sync-writers.json";

    writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
    writeFile(manifestPath,
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","trusted_writers":[]})");
    writeFile(configPath, "[memory_sync]\nenabled = true\ncorpus_epoch = 1\n");

    yams::daemon::P2pEpochRepairSpec spec;
    spec.dataDir = dataDir;
    spec.configFilePath = configPath;
    spec.writerAuthManifestPath = manifestPath;
    spec.corpusId = "personal-memory";
    spec.configuredEpoch = 1;
    spec.handshakeWatermarkDiverged = true;
    spec.dryRun = true;

    auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
    REQUIRE(res.has_value());
    CHECK(res.value().divergenceDetected);
    CHECK_FALSE(res.value().repaired);
    CHECK(res.value().previousEpoch == 1);
    CHECK(res.value().nextEpoch == 2);
    CHECK(std::filesystem::exists(dataDir / "p2p" / "authenticated-store-v1.json"));
    CHECK_FALSE(std::filesystem::exists(dataDir / "p2p.epoch1.bak"));
}

TEST_CASE("P2P watermark repair: archives retired store and aligns epoch triple atomically",
          "[daemon][p2p][repair]") {
    ScopedTempDir tmp;
    const auto dataDir = tmp.path / "data";
    const auto configPath = tmp.path / "config.toml";
    const auto manifestPath = tmp.path / "sync-writers.json";

    writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
    writeFile(dataDir / "p2p" / "op-store" / "sentinel.txt", "epoch1-history");
    writeFile(manifestPath,
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","trusted_writers":[]})");
    writeFile(configPath,
              "[core]\ndata_dir = \"/tmp\"\n\n[memory_sync]\nenabled = true\ncorpus_epoch = 1\n");

    yams::daemon::P2pEpochRepairSpec spec;
    spec.dataDir = dataDir;
    spec.configFilePath = configPath;
    spec.writerAuthManifestPath = manifestPath;
    spec.corpusId = "personal-memory";
    spec.configuredEpoch = 1;
    spec.handshakeWatermarkDiverged = true;
    spec.dryRun = false;

    auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
    REQUIRE(res.has_value());
    CHECK(res.value().divergenceDetected);
    CHECK(res.value().repaired);
    CHECK(res.value().previousEpoch == 1);
    CHECK(res.value().nextEpoch == 2);

    // TLA+ RetiredEpochsArchived
    CHECK_FALSE(std::filesystem::exists(dataDir / "p2p"));
    REQUIRE(std::filesystem::exists(res.value().archivedStorePath / "op-store" / "sentinel.txt"));
    CHECK(readFile(res.value().archivedStorePath / "op-store" / "sentinel.txt") ==
          "epoch1-history");

    // TLA+ EpochTripleAligned (manifest + config both at epoch 2)
    const auto manifestJson = nlohmann::json::parse(readFile(manifestPath));
    CHECK(manifestJson.at("corpus_epoch").get<std::uint64_t>() == 2);
    CHECK(readFile(configPath).find("corpus_epoch = 2") != std::string::npos);

#ifndef _WIN32
    const auto perms = std::filesystem::status(manifestPath).permissions();
    CHECK((perms & std::filesystem::perms::group_all) == std::filesystem::perms::none);
    CHECK((perms & std::filesystem::perms::others_all) == std::filesystem::perms::none);
#endif
}

TEST_CASE("P2P watermark repair: malformed manifest fails closed without touching p2p store",
          "[daemon][p2p][repair]") {
    ScopedTempDir tmp;
    const auto dataDir = tmp.path / "data";
    const auto configPath = tmp.path / "config.toml";
    const auto manifestPath = tmp.path / "sync-writers.json";

    writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
              R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
    writeFile(manifestPath, "{not valid json");
    writeFile(configPath, "[memory_sync]\ncorpus_epoch = 1\n");

    yams::daemon::P2pEpochRepairSpec spec;
    spec.dataDir = dataDir;
    spec.configFilePath = configPath;
    spec.writerAuthManifestPath = manifestPath;
    spec.corpusId = "personal-memory";
    spec.configuredEpoch = 1;
    spec.handshakeWatermarkDiverged = true;

    auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
    REQUIRE_FALSE(res.has_value());
    CHECK(std::filesystem::exists(dataDir / "p2p" / "authenticated-store-v1.json"));
    CHECK_FALSE(std::filesystem::exists(dataDir / "p2p.epoch1.bak"));
    CHECK(readFile(configPath).find("corpus_epoch = 1") != std::string::npos);
}

TEST_CASE("RepairService runs p2p operation only on explicit repairP2p flag and round-trips IPC",
          "[daemon][p2p][repair]") {
    int p2pCalls = 0;
    yams::daemon::RepairServiceContext ctx;
    ctx.repairP2pWatermark =
        [&p2pCalls](bool dryRun, bool force) -> yams::Result<yams::daemon::P2pEpochRepairResult> {
        ++p2pCalls;
        yams::daemon::P2pEpochRepairResult out;
        out.divergenceDetected = true;
        out.repaired = !dryRun;
        out.previousEpoch = 1;
        out.nextEpoch = 2;
        out.message = force ? "forced" : "repaired";
        return out;
    };

    yams::daemon::RepairService svc(ctx, nullptr, nullptr, yams::daemon::RepairService::Config{});

    // TLA+ NoUnauthenticatedEpochAdvance: repairAll must NOT trigger p2p epoch advance.
    yams::daemon::RepairRequest allReq;
    allReq.repairAll = true;
    allReq.dryRun = true;
    (void)svc.executeRepair(allReq, nullptr);
    CHECK(p2pCalls == 0);

    // Explicit repairP2p triggers the registered "p2p" operation.
    yams::daemon::RepairRequest p2pReq;
    p2pReq.repairP2p = true;
    p2pReq.dryRun = false;
    auto resp = svc.executeRepair(p2pReq, nullptr);
    CHECK(p2pCalls == 1);
    REQUIRE(resp.operationResults.size() == 1);
    CHECK(resp.operationResults[0].operation == "p2p");
    CHECK(resp.operationResults[0].succeeded == 1);

    // Protobuf IPC round-trip preserves repairP2p.
    yams::daemon::Message msg;
    msg.payload = yams::daemon::Request{p2pReq};
    auto encoded = yams::daemon::ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());
    auto decoded = yams::daemon::ProtoSerializer::decode_payload(encoded.value());
    REQUIRE(decoded.has_value());
    auto* reqVariant = std::get_if<yams::daemon::Request>(&decoded.value().payload);
    REQUIRE(reqVariant != nullptr);
    auto* decodedReq = std::get_if<yams::daemon::RepairRequest>(reqVariant);
    REQUIRE(decodedReq != nullptr);
    CHECK(decodedReq->repairP2p);
}

TEST_CASE("P2P watermark repair: rejects negative epoch, malformed store JSON, symlinks, and "
          "deduplicates TOML corpus_epoch keys",
          "[daemon][p2p][repair]") {
    SECTION("negative corpus_epoch in config.toml fails closed") {
        ScopedTempDir tmp;
        const auto dataDir = tmp.path / "data";
        const auto configPath = tmp.path / "config.toml";
        writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
                  R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
        writeFile(configPath, "[memory_sync]\ncorpus_epoch = -1\n");

        yams::daemon::P2pEpochRepairSpec spec;
        spec.dataDir = dataDir;
        spec.configFilePath = configPath;
        spec.configuredEpoch = 1;
        spec.handshakeWatermarkDiverged = true;

        auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
        REQUIRE_FALSE(res.has_value());
        CHECK(std::filesystem::exists(dataDir / "p2p" / "authenticated-store-v1.json"));
    }

    SECTION("malformed authenticated-store-v1.json fails closed") {
        ScopedTempDir tmp;
        const auto dataDir = tmp.path / "data";
        writeFile(dataDir / "p2p" / "authenticated-store-v1.json", "{corrupt");

        yams::daemon::P2pEpochRepairSpec spec;
        spec.dataDir = dataDir;
        spec.configuredEpoch = 1;
        spec.dryRun = true;

        auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
        REQUIRE_FALSE(res.has_value());
    }

    SECTION("duplicate corpus_epoch keys in [memory_sync] collapse to single aligned key") {
        ScopedTempDir tmp;
        const auto dataDir = tmp.path / "data";
        const auto configPath = tmp.path / "config.toml";
        writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
                  R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
        writeFile(configPath,
                  "[memory_sync]\ncorpus_epoch = 1\nenabled = true\ncorpus_epoch = 1\n");

        yams::daemon::P2pEpochRepairSpec spec;
        spec.dataDir = dataDir;
        spec.configFilePath = configPath;
        spec.configuredEpoch = 1;
        spec.handshakeWatermarkDiverged = true;

        auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
        REQUIRE(res.has_value());
        CHECK(res.value().repaired);
        const auto cfg = readFile(configPath);
        const auto firstPos = cfg.find("corpus_epoch = 2");
        REQUIRE(firstPos != std::string::npos);
        CHECK(cfg.find("corpus_epoch", firstPos + 1) == std::string::npos);
    }

#ifndef _WIN32
    SECTION("symlink writer_auth_manifest is rejected fail-closed") {
        ScopedTempDir tmp;
        const auto dataDir = tmp.path / "data";
        const auto realManifest = tmp.path / "real-writers.json";
        const auto linkManifest = tmp.path / "link-writers.json";
        writeFile(dataDir / "p2p" / "authenticated-store-v1.json",
                  R"({"corpus_epoch":1,"corpus_id":"personal-memory","schema_version":1})");
        writeFile(realManifest, R"({"corpus_epoch":1,"corpus_id":"personal-memory"})");
        std::filesystem::create_symlink(realManifest, linkManifest);

        yams::daemon::P2pEpochRepairSpec spec;
        spec.dataDir = dataDir;
        spec.writerAuthManifestPath = linkManifest;
        spec.configuredEpoch = 1;
        spec.handshakeWatermarkDiverged = true;

        auto res = yams::daemon::advanceDirectP2pEpochOnDisk(spec);
        REQUIRE_FALSE(res.has_value());
        CHECK(std::filesystem::exists(dataDir / "p2p" / "authenticated-store-v1.json"));
    }
#endif
}
