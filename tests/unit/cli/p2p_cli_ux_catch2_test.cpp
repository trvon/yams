// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <nlohmann/json.hpp>
#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#ifndef _WIN32
#include <sys/stat.h>
#endif

#include <yams/cli/p2p_pair_ux.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/memory_sync/sync_trust.h>

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

namespace {

std::filesystem::path makeTempConfigPath(std::string_view tag) {
    const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    const auto dir = std::filesystem::temp_directory_path() /
                     ("yams_p2p_cli_ux_test_" + std::string(tag) + "_" + std::to_string(now));
    std::filesystem::create_directories(dir);
#ifndef _WIN32
    std::filesystem::permissions(dir, std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace);
#endif
    return dir / "config.toml";
}

std::string readWholeFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

std::vector<std::string> splitLines(const std::string& text) {
    std::vector<std::string> lines;
    std::istringstream ss(text);
    std::string line;
    while (std::getline(ss, line)) {
        lines.push_back(line);
    }
    return lines;
}

std::string generateTestEd25519PrivateKeyPem() {
    yams::crypto::PkeyCtxPtr kctx(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr));
    REQUIRE(kctx != nullptr);
    REQUIRE(EVP_PKEY_keygen_init(kctx.get()) == 1);
    EVP_PKEY* rawKey = nullptr;
    REQUIRE(EVP_PKEY_keygen(kctx.get(), &rawKey) == 1);
    yams::crypto::PkeyPtr key(rawKey);

    yams::crypto::BioPtr bio(BIO_new(BIO_s_mem()));
    REQUIRE(bio != nullptr);
    REQUIRE(PEM_write_bio_PrivateKey(bio.get(), key.get(), nullptr, nullptr, 0, nullptr, nullptr) ==
            1);
    char* data = nullptr;
    const long len = BIO_get_mem_data(bio.get(), &data);
    REQUIRE(data != nullptr);
    REQUIRE(len > 0);
    return std::string(data, static_cast<std::size_t>(len));
}

} // namespace

TEST_CASE("renderTerminalQrUtf8 produces deterministic half-block QR with quiet zone",
          "[cli][p2p][qr]") {
    const std::string payload =
        "yams://192.168.1.42:9721?ring=team-memory&epoch=3"
        "&node=123e4567-e89b-42d3-a456-426614174000"
        "&pin=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        "&wk=MCowBQYDK2VwAyEAbcdef0123456789ABCDEF&tok=yams-invite-v1:abc123&role=writer";
    REQUIRE(payload.size() >= 210);

    const auto qr1 = yams::cli::renderTerminalQrUtf8(payload);
    const auto qr2 = yams::cli::renderTerminalQrUtf8(payload);
    REQUIRE(qr1.has_value());
    REQUIRE(qr2.has_value());
    CHECK(qr1.value() == qr2.value());
    CHECK(!qr1.value().empty());

    // Must contain UTF-8 half-block characters
    const auto& rendered = qr1.value();
    CHECK((rendered.find("\xE2\x96\x88") != std::string::npos ||
           rendered.find("\xE2\x96\x80") != std::string::npos ||
           rendered.find("\xE2\x96\x84") != std::string::npos));

    // Top 2 rows are pure quiet zone (4 light modules stacked -> all spaces)
    const auto lines = splitLines(rendered);
    REQUIRE(lines.size() > 12);
    CHECK(lines[0].find_first_not_of(' ') == std::string::npos);
    CHECK(lines[1].find_first_not_of(' ') == std::string::npos);
    // Left and right 4-module quiet zone on every row (ISO/IEC 18004)
    for (const auto& line : lines) {
        REQUIRE(line.size() >= 8);
        CHECK(line.substr(0, 4) == "    ");
        CHECK(line.substr(line.size() - 4) == "    ");
    }

    // Rejects empty and oversized payloads (> Version 22 ECC-L 1003-byte capacity)
    CHECK(!yams::cli::renderTerminalQrUtf8("").has_value());
    CHECK(!yams::cli::renderTerminalQrUtf8(std::string(1004, 'a')).has_value());
}

TEST_CASE("renderTerminalQrUtf8 supports QR versions 16 through 22 payloads", "[cli][p2p][qr]") {
    for (const std::size_t len :
         {std::size_t{600}, std::size_t{750}, std::size_t{900}, std::size_t{1003}}) {
        const std::string payload(len, 'Q');
        const auto qr = yams::cli::renderTerminalQrUtf8(payload);
        REQUIRE(qr.has_value());
        const auto lines = splitLines(qr.value());
        REQUIRE(lines.size() > 40);
        CHECK(lines[0].find_first_not_of(' ') == std::string::npos);
        CHECK(lines[1].find_first_not_of(' ') == std::string::npos);
        for (const auto& line : lines) {
            REQUIRE(line.size() >= 8);
            CHECK(line.substr(0, 4) == "    ");
            CHECK(line.substr(line.size() - 4) == "    ");
        }
    }
    CHECK(!yams::cli::renderTerminalQrUtf8(std::string(1004, 'Q')).has_value());
}

TEST_CASE("mintSignedInviteToken signs verifiable yams-invite-v1 tokens and round-trips in URI+QR",
          "[cli][p2p][invite]") {
    const auto cfgPath = makeTempConfigPath("signed_invite");
    const auto dir = cfgPath.parent_path();
    const auto keyPath = dir / "writer_ed25519.pem";
    const auto manifestPath = dir / "writer_auth_manifest.json";

    {
        std::ofstream out(keyPath, std::ios::binary);
        out << generateTestEd25519PrivateKeyPem();
    }
#ifndef _WIN32
    std::filesystem::permissions(
        keyPath, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write,
        std::filesystem::perm_options::replace);
#endif
    {
        nlohmann::json manifest = {
            {"schema_version", 1},
            {"corpus_id", "team-memory"},
            {"corpus_epoch", 4},
            {"local_key",
             {
                 {"writer_id", "123e4567-e89b-42d3-a456-426614174000"},
                 {"key_id", "k1"},
                 {"private_key_path", "writer_ed25519.pem"},
             }},
        };
        std::ofstream out(manifestPath);
        out << manifest.dump(2);
    }
    {
        std::ofstream out(cfgPath);
        out << "[memory_sync]\n"
            << "enabled = true\n"
            << "node_id = \"123e4567-e89b-42d3-a456-426614174000\"\n"
            << "corpus_id = \"team-memory\"\n"
            << "corpus_epoch = 4\n"
            << "writer_auth_manifest = \"" << manifestPath.string() << "\"\n"
            << "identity_key = \"" << keyPath.string() << "\"\n";
    }

    const auto summary = yams::cli::readMemorySyncConfigSummary(cfgPath);
    CHECK(summary.writerAuthManifestPath == manifestPath.string());
    CHECK(summary.identityKeyPath == keyPath.string());

    // 1. Mint via writer_auth_manifest
    yams::cli::SignedInviteRequest req;
    req.corpusId = "team-memory";
    req.epoch = 4;
    req.role = yams::memory_sync::SyncRole::Writer;
    req.inviterNodeId = "123e4567-e89b-42d3-a456-426614174000";
    req.ttlSeconds = 1800;
    req.writerAuthManifestPath = manifestPath;

    const auto nowBefore = std::chrono::duration_cast<std::chrono::seconds>(
                               std::chrono::system_clock::now().time_since_epoch())
                               .count();
    const auto minted = yams::cli::mintSignedInviteToken(req);
    REQUIRE(minted.has_value());
    CHECK(minted.value().tokenString.starts_with("yams-invite-v1:"));
    CHECK(minted.value().expiresAtUnixSec >= nowBefore + 1800);

    const auto parsedToken =
        yams::memory_sync::SyncInviteToken::fromTokenString(minted.value().tokenString);
    REQUIRE(parsedToken.has_value());
    CHECK(parsedToken.value().version == 1);
    CHECK(parsedToken.value().corpusId == "team-memory");
    CHECK(parsedToken.value().epoch == 4);
    CHECK(parsedToken.value().role == yams::memory_sync::SyncRole::Writer);
    CHECK(parsedToken.value().inviterNodeId == "123e4567-e89b-42d3-a456-426614174000");
    CHECK(parsedToken.value().inviterPubKey == minted.value().inviterPubKeyPem);
    CHECK(parsedToken.value().verifySignature());
    CHECK_FALSE(parsedToken.value().isExpired(nowBefore));

    // Round-trip through buildPairingUri / parsePairingUri and render as QR
    yams::cli::PairingUri uri;
    uri.host = "192.168.1.42";
    uri.port = 9721;
    uri.ring = req.corpusId;
    uri.epoch = req.epoch;
    uri.nodeId = req.inviterNodeId;
    uri.spkiPin = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    uri.inviteToken = minted.value().tokenString;
    uri.role = req.role;

    const auto builtUri = yams::cli::buildPairingUri(uri);
    REQUIRE(builtUri.has_value());
    CHECK(builtUri.value().find("tok=yams-invite-v1%3A") != std::string::npos);

    const auto parsedUri = yams::cli::parsePairingUri(builtUri.value());
    REQUIRE(parsedUri.has_value());
    CHECK(parsedUri.value().inviteToken == minted.value().tokenString);

    const auto qr = yams::cli::renderTerminalQrUtf8(builtUri.value());
    REQUIRE(qr.has_value());

    // 2. Mint directly via identityKeyPath
    yams::cli::SignedInviteRequest idReq = req;
    idReq.writerAuthManifestPath.clear();
    idReq.identityKeyPath = keyPath;
    const auto mintedFromId = yams::cli::mintSignedInviteToken(idReq);
    REQUIRE(mintedFromId.has_value());
    const auto parsedFromId =
        yams::memory_sync::SyncInviteToken::fromTokenString(mintedFromId.value().tokenString);
    REQUIRE(parsedFromId.has_value());
    CHECK(parsedFromId.value().verifySignature());

    // 3. Reject out-of-range TTL and missing keys
    auto badTtlLow = idReq;
    badTtlLow.ttlSeconds = 59;
    CHECK_FALSE(yams::cli::mintSignedInviteToken(badTtlLow).has_value());

    auto badTtlHigh = idReq;
    badTtlHigh.ttlSeconds = 86401;
    CHECK_FALSE(yams::cli::mintSignedInviteToken(badTtlHigh).has_value());

    auto noKey = idReq;
    noKey.identityKeyPath.clear();
    CHECK_FALSE(yams::cli::mintSignedInviteToken(noKey).has_value());

    std::filesystem::remove_all(dir);
}

TEST_CASE("buildPairingUri and parsePairingUri round-trip with roles and legacy query params",
          "[cli][p2p][uri]") {
    yams::cli::PairingUri input;
    input.host = "sync.example.local";
    input.port = 9721;
    input.ring = "team-memory";
    input.epoch = 7;
    input.nodeId = "123e4567-e89b-42d3-a456-426614174000";
    input.spkiPin = "sha256:ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    input.writerPubKey = "ed25519-pub+key/test==";
    input.inviteToken = "yams-invite-v1:eyJ2IjoxfQ";
    input.role = yams::memory_sync::SyncRole::Reader;

    const auto built = yams::cli::buildPairingUri(input);
    REQUIRE(built.has_value());
    CHECK(built.value().starts_with("yams://sync.example.local:9721?"));
    CHECK(built.value().find("ring=team-memory") != std::string::npos);
    CHECK(built.value().find("role=reader") != std::string::npos);

    const auto parsed = yams::cli::parsePairingUri(built.value());
    REQUIRE(parsed.has_value());
    CHECK(parsed.value().host == input.host);
    CHECK(parsed.value().port == input.port);
    CHECK(parsed.value().ring == input.ring);
    CHECK(parsed.value().epoch == input.epoch);
    CHECK(parsed.value().nodeId == input.nodeId);
    CHECK(parsed.value().spkiPin ==
          "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789");
    CHECK(parsed.value().writerPubKey == input.writerPubKey);
    CHECK(parsed.value().inviteToken == input.inviteToken);
    CHECK(parsed.value().role == yams::memory_sync::SyncRole::Reader);

    // Legacy URIs carrying an optional mbox parameter still parse cleanly.
    const auto legacyParsed =
        yams::cli::parsePairingUri(built.value() + "&mbox=https%3A%2F%2Frelay.example.com%2Fmb");
    REQUIRE(legacyParsed.has_value());
    CHECK(legacyParsed.value().host == input.host);

    const auto connectUri = yams::cli::toDaemonConnectUri(parsed.value());
    REQUIRE(connectUri.has_value());
    CHECK(connectUri.value() ==
          "yams://sync.example.local:9721?corpus=team-memory&epoch=7"
          "&pin=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
          "&remember=true");

    const std::string sas1 = yams::cli::derivePairingSas(parsed.value());
    const std::string sas2 = yams::cli::derivePairingSas(parsed.value());
    CHECK(sas1 == sas2);
    CHECK(sas1.size() == 6);
    for (char c : sas1) {
        CHECK((c >= '0' && c <= '9'));
    }
}

TEST_CASE("parsePairingUri rejects malformed URIs and invalid roles", "[cli][p2p][uri]") {
    CHECK(!yams::cli::parsePairingUri("http://host:9721?ring=r&epoch=1&node=n&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:0?ring=r&epoch=1&node=n&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:70000?ring=r&epoch=1&node=n&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?epoch=1&node=n&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=r&epoch=0&node=n&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=r&epoch=1&node=n&pin=p&role=admin")
               .has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=r&epoch=1&node=n&pin=p&unknown=1")
               .has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=r&ring=r2&epoch=1&node=n&pin=p")
               .has_value());
    CHECK(
        !yams::cli::parsePairingUri("yams://host:9721?ring=r&epoch=1&node=%ZZ&pin=p").has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=r&epoch=1&node=n&pin=p#frag")
               .has_value());
    // Non-canonical corpus/ring IDs (spaces, slashes) must be rejected on parse and build
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=bad%20ring&epoch=1&node=n&pin=p")
               .has_value());
    CHECK(!yams::cli::parsePairingUri("yams://host:9721?ring=team%2Fmem&epoch=1&node=n&pin=p")
               .has_value());

    yams::cli::PairingUri badRing;
    badRing.host = "sync.example.local";
    badRing.port = 9721;
    badRing.ring = "bad ring/id";
    badRing.epoch = 1;
    badRing.nodeId = "node-1";
    badRing.spkiPin = "0123456789abcdef";
    CHECK(!yams::cli::buildPairingUri(badRing).has_value());
    CHECK(!yams::cli::toDaemonConnectUri(badRing).has_value());
}

TEST_CASE("setMemorySyncEnabledInConfig toggles enabled while preserving unrelated TOML",
          "[cli][p2p][config]") {
    const auto cfgPath = makeTempConfigPath("toggle");
    {
        std::ofstream out(cfgPath);
        out << "# Top comment\n"
            << "[core]\n"
            << "data_dir = \"/tmp/yams-data\"\n\n"
            << "[memory_sync]\n"
            << "enabled = true\n"
            << "node_id = \"123e4567-e89b-42d3-a456-426614174000\"\n"
            << "corpus_id = \"team-memory\"\n"
            << "corpus_epoch = 2\n\n"
            << "[embeddings]\n"
            << "preferred_model = \"all-MiniLM-L6-v2\"\n";
    }

#ifndef _WIN32
    REQUIRE(::chmod(cfgPath.string().c_str(), 0600) == 0);
#endif

    // true -> false
    const auto paused = yams::cli::setMemorySyncEnabledInConfig(cfgPath, false);
    REQUIRE(paused.has_value());
    CHECK(paused.value().previousEnabled == true);
    CHECK(paused.value().newEnabled == false);
    CHECK(paused.value().sectionCreated == false);

#ifndef _WIN32
    {
        struct stat st{};
        REQUIRE(::stat(cfgPath.string().c_str(), &st) == 0);
        CHECK((st.st_mode & 0777) == 0600);
    }
#endif

    auto summary = yams::cli::readMemorySyncConfigSummary(cfgPath);
    CHECK(summary.configExists);
    CHECK(summary.sectionPresent);
    CHECK(summary.enabled == false);
    CHECK(summary.corpusId == "team-memory");
    CHECK(summary.corpusEpoch == 2);

    const std::string afterPause = readWholeFile(cfgPath);
    CHECK(afterPause.find("# Top comment") != std::string::npos);
    CHECK(afterPause.find("data_dir = \"/tmp/yams-data\"") != std::string::npos);
    CHECK(afterPause.find("preferred_model = \"all-MiniLM-L6-v2\"") != std::string::npos);
    CHECK(afterPause.find("enabled = false") != std::string::npos);

    // false -> true
    const auto resumed = yams::cli::setMemorySyncEnabledInConfig(cfgPath, true);
    REQUIRE(resumed.has_value());
    CHECK(resumed.value().previousEnabled == false);
    CHECK(resumed.value().newEnabled == true);
    CHECK(resumed.value().sectionCreated == false);

    summary = yams::cli::readMemorySyncConfigSummary(cfgPath);
    CHECK(summary.enabled == true);
    CHECK(summary.corpusId == "team-memory");

    std::filesystem::remove_all(cfgPath.parent_path());
}

TEST_CASE("setMemorySyncEnabledInConfig rejects incomplete resume and allows pause creation",
          "[cli][p2p][config]") {
    const auto cfgPath = makeTempConfigPath("create");
    {
        std::ofstream out(cfgPath);
        out << "[core]\n"
            << "data_dir = \"/tmp/yams-data\"\n";
    }

    // Resuming without [memory_sync] must fail with InvalidState instead of falsely succeeding
    const auto resumeAbsent = yams::cli::setMemorySyncEnabledInConfig(cfgPath, true);
    REQUIRE_FALSE(resumeAbsent.has_value());
    CHECK(resumeAbsent.error().code == yams::ErrorCode::InvalidState);

    // Pausing when absent creates [memory_sync] with enabled = false
    const auto pausedRes = yams::cli::setMemorySyncEnabledInConfig(cfgPath, false);
    REQUIRE(pausedRes.has_value());
    CHECK(pausedRes.value().sectionCreated == true);
    CHECK(pausedRes.value().newEnabled == false);

    // Resuming with missing node_id/corpus_id/corpus_epoch must still fail
    const auto resumeIncomplete = yams::cli::setMemorySyncEnabledInConfig(cfgPath, true);
    REQUIRE_FALSE(resumeIncomplete.has_value());
    CHECK(resumeIncomplete.error().code == yams::ErrorCode::InvalidState);
    CHECK(resumeIncomplete.error().message.find("node_id") != std::string::npos);
    CHECK(resumeIncomplete.error().message.find("corpus_id") != std::string::npos);
    CHECK(resumeIncomplete.error().message.find("corpus_epoch") != std::string::npos);

    const auto summary = yams::cli::readMemorySyncConfigSummary(cfgPath);
    CHECK(summary.sectionPresent);
    CHECK(summary.enabled == false);
    const std::string content = readWholeFile(cfgPath);
    CHECK(content.find("data_dir = \"/tmp/yams-data\"") != std::string::npos);
    CHECK(content.find("[memory_sync]") != std::string::npos);

    std::filesystem::remove_all(cfgPath.parent_path());
}

TEST_CASE("evaluateSyncDoctorHealth reports disabled, daemon-stopped, healthy, and quarantined",
          "[cli][p2p][doctor]") {
    // 1. Disabled / not configured
    {
        yams::cli::SyncDoctorInput input;
        const auto report = yams::cli::evaluateSyncDoctorHealth(input);
        CHECK(report.level == yams::cli::SyncHealthLevel::Disabled);
        const auto text = yams::cli::formatSyncDoctorReportText(report);
        CHECK(text.find("yams p2p pair") != std::string::npos);
    }

    // 2. Enabled in config, daemon stopped
    {
        yams::cli::SyncDoctorInput input;
        input.config.configExists = true;
        input.config.sectionPresent = true;
        input.config.enabled = true;
        input.daemonReachable = false;
        input.socketPath = "/tmp/yams-daemon.sock";
        const auto report = yams::cli::evaluateSyncDoctorHealth(input);
        CHECK(report.level == yams::cli::SyncHealthLevel::Error);
        const auto text = yams::cli::formatSyncDoctorReportText(report);
        CHECK(text.find("yams daemon start") != std::string::npos);
        CHECK(text.find("yams daemon log -n 50 --level warn") != std::string::npos);
    }

    // 3. Healthy
    {
        yams::cli::SyncDoctorInput input;
        input.config.configExists = true;
        input.config.sectionPresent = true;
        input.config.enabled = true;
        input.daemonReachable = true;
        yams::daemon::MemorySyncResponse st;
        st.started = true;
        st.corpusId = "team-memory";
        st.corpusEpoch = 3;
        st.peerCount = 2;
        st.records = 42;
        input.syncStatus = st;
        const auto report = yams::cli::evaluateSyncDoctorHealth(input);
        CHECK(report.level == yams::cli::SyncHealthLevel::Healthy);
        const auto json = yams::cli::formatSyncDoctorReportJson(report);
        CHECK(json.at("level") == "healthy");
    }

    // 4. Quarantined / apply failures
    {
        yams::cli::SyncDoctorInput input;
        input.config.configExists = true;
        input.config.sectionPresent = true;
        input.config.enabled = true;
        input.daemonReachable = true;
        yams::daemon::MemorySyncResponse st;
        st.started = true;
        st.corpusId = "team-memory";
        st.corpusEpoch = 3;
        st.peerCount = 1;
        st.quarantinedWriters = 1;
        st.applyFailuresMetadata = 4;
        st.lastApplyFailureStage = "metadata";
        st.lastApplyFailure = "checksum mismatch";
        input.syncStatus = st;
        const auto report = yams::cli::evaluateSyncDoctorHealth(input);
        CHECK(report.level == yams::cli::SyncHealthLevel::Error);
        const auto text = yams::cli::formatSyncDoctorReportText(report);
        CHECK(text.find("Durably quarantined writers: 1") != std::string::npos);
        CHECK(text.find("Apply failures: 4") != std::string::npos);
        CHECK(text.find("yams daemon log -n 50 --level warn") != std::string::npos);
    }
}

TEST_CASE("buildSyncStatusSummary formats paused and enabled states cleanly",
          "[cli][p2p][status]") {
    yams::cli::MemorySyncConfigSummary cfg;
    const auto paused = yams::cli::buildSyncStatusSummary(cfg, std::nullopt);
    CHECK(paused.enabled == false);
    CHECK(paused.oneLine == "paused (on-device only)");
    CHECK(paused.json.at("enabled") == false);
    CHECK(paused.json.at("state") == "paused");

    cfg.sectionPresent = true;
    cfg.enabled = true;
    cfg.corpusId = "team-memory";
    cfg.corpusEpoch = 2;
    yams::daemon::MemorySyncResponse st;
    st.started = true;
    st.corpusId = "team-memory";
    st.corpusEpoch = 2;
    st.peerCount = 3;
    st.records = 128;
    const auto active = yams::cli::buildSyncStatusSummary(cfg, st);
    CHECK(active.enabled == true);
    CHECK(active.started == true);
    CHECK(active.oneLine == "enabled (ring=team-memory, peers=3, records=128)");
    CHECK(active.json.at("state") == "enabled");
    CHECK(active.json.at("peers") == 3);
    CHECK(active.json.at("records") == 128);

    // Config paused before daemon restart still reflects live running daemon status
    cfg.enabled = false;
    const auto liveWhilePaused = yams::cli::buildSyncStatusSummary(cfg, st);
    CHECK(liveWhilePaused.enabled == true);
    CHECK(liveWhilePaused.started == true);
    CHECK(liveWhilePaused.json.at("state") == "enabled");
}

TEST_CASE("stepPairWatch transitions cleanly across Waiting, Connected, Synced, AuthError, "
          "Timeout, and Cancel",
          "[cli][p2p][pair][watch]") {
    yams::cli::PairWatchSnapshot baseline;
    baseline.peerCount = 1;
    baseline.inboundSessions = 2;
    baseline.inboundFailures = 0;
    baseline.successfulCycles = 5;
    baseline.records = 10;
    baseline.authFailures = 0;
    baseline.connectedPeerIds = {"existing-peer"};

    const auto init = yams::cli::makeInitialPairWatchState(baseline);
    CHECK(init.phase == yams::cli::PairWatchPhase::Waiting);
    CHECK(!init.done);

    SECTION("Waiting -> Connected -> Synced") {
        const auto s1 = yams::cli::stepPairWatch(init, baseline, 1, 60, 0);
        CHECK(s1.phase == yams::cli::PairWatchPhase::Waiting);
        CHECK(!s1.done);
        CHECK(s1.statusLine.find("1s / 60s") != std::string::npos);

        auto connectedSnap = baseline;
        connectedSnap.peerCount = 2;
        connectedSnap.connectedPeerIds.push_back("phone-node-1");
        const auto s2 = yams::cli::stepPairWatch(s1, connectedSnap, 3, 60, 1);
        CHECK(s2.phase == yams::cli::PairWatchPhase::Connected);
        CHECK(!s2.done);
        CHECK(s2.connectedPeerId == "phone-node-1");
        CHECK(s2.statusLine.find("phone-node-1") != std::string::npos);

        auto syncedSnap = connectedSnap;
        syncedSnap.inboundSessions = 3;
        syncedSnap.records = 14;
        const auto s3 = yams::cli::stepPairWatch(s2, syncedSnap, 4, 60, 2);
        CHECK(s3.phase == yams::cli::PairWatchPhase::Synced);
        CHECK(s3.done);
        CHECK(s3.statusLine.find("Synced with phone-node-1") != std::string::npos);
        CHECK(s3.statusLine.find("14 records") != std::string::npos);
    }

    SECTION("Auth/SPKI failure yields AuthError with actionable yams p2p enroll hint") {
        auto errSnap = baseline;
        errSnap.inboundFailures = 1;
        errSnap.lastInboundFailureStage = "handshake";
        errSnap.lastInboundFailure = "peer SPKI pin not enrolled (allow_first_contact=false)";
        const auto s = yams::cli::stepPairWatch(init, errSnap, 2, 60, 1);
        CHECK(s.phase == yams::cli::PairWatchPhase::AuthError);
        CHECK(s.done);
        CHECK(s.hint.find("yams p2p enroll") != std::string::npos);
    }

    SECTION("Timeout transitions to TimedOut with done=true") {
        const auto s = yams::cli::stepPairWatch(init, baseline, 60, 60, 5);
        CHECK(s.phase == yams::cli::PairWatchPhase::TimedOut);
        CHECK(s.done);
        CHECK(s.statusLine.find("60s") != std::string::npos);
    }

    SECTION("Cancellation transitions to Cancelled with done=true") {
        const auto s = yams::cli::stepPairWatch(init, baseline, 5, 60, 2, /*cancelled=*/true);
        CHECK(s.phase == yams::cli::PairWatchPhase::Cancelled);
        CHECK(s.done);
    }
}
