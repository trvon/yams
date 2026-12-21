// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Deterministic Release microbenchmark + profiling workload for direct-P2P
// protocol handshake, control-frame validation, delta exchange, and inbound
// query sessions. Prints machine-readable JSON with latency KPIs and a
// deterministic correctness oracle so old-vs-new interleaved runs verify exact
// behavioral parity.

#include <nlohmann/json.hpp>

#include <yams/crypto/hasher.h>
#include <yams/daemon/p2p/p2p_delta.h>
#include <yams/daemon/p2p/p2p_protocol.h>
#include <yams/daemon/p2p/peer_registry.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

#include "../../src/daemon/p2p/p2p_frame_source.h"
#include "../../src/daemon/p2p/p2p_json.h"
#include "../../src/daemon/p2p/p2p_session_internal.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
namespace p2p = yams::daemon::p2p;
namespace ms = yams::memory_sync;

namespace {

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

class InMemoryBackend final : public yams::storage::IStorageBackend {
public:
    yams::Result<void> initialize(const yams::storage::BackendConfig&) override { return {}; }

    yams::Result<void> store(std::string_view key, std::span<const std::byte> data) override {
        std::lock_guard<std::mutex> lock(mutex_);
        objects_[std::string(key)] = std::vector<std::byte>(data.begin(), data.end());
        return {};
    }

    yams::Result<std::vector<std::byte>> retrieve(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found = objects_.find(std::string(key));
        if (found == objects_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "absent"};
        }
        return found->second;
    }

    yams::Result<bool> exists(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return objects_.contains(std::string(key));
    }

    yams::Result<void> remove(std::string_view key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        objects_.erase(std::string(key));
        return {};
    }

    yams::Result<std::vector<std::string>> list(std::string_view prefix = "") const override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<std::string> out;
        for (const auto& [key, _] : objects_) {
            if (key.starts_with(prefix)) {
                out.push_back(key);
            }
        }
        return out;
    }

    yams::Result<yams::StorageStats> getStats() const override { return yams::StorageStats{}; }

    std::future<yams::Result<void>> storeAsync(std::string_view key,
                                               std::span<const std::byte> data) override {
        auto ownedKey = std::string(key);
        auto ownedData = std::vector<std::byte>(data.begin(), data.end());
        return std::async(
            std::launch::deferred,
            [this, k = std::move(ownedKey), d = std::move(ownedData)] { return store(k, d); });
    }

    std::future<yams::Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view key) const override {
        auto ownedKey = std::string(key);
        return std::async(std::launch::deferred,
                          [this, k = std::move(ownedKey)] { return retrieve(k); });
    }

    std::string getType() const override { return "bench-memory"; }
    bool isRemote() const override { return false; }
    yams::Result<void> flush() override { return {}; }

private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<std::byte>> objects_;
};

struct PipeQueue {
    std::mutex mutex;
    std::condition_variable cv;
    std::deque<std::vector<std::byte>> frames;
    bool closed{false};
};

class PipeFrameSource final : public p2p::detail::FrameSource {
public:
    PipeFrameSource(std::shared_ptr<PipeQueue> rx, std::shared_ptr<PipeQueue> tx)
        : rx_(std::move(rx)), tx_(std::move(tx)) {}

    yams::Result<std::vector<std::byte>> readFrame(std::chrono::milliseconds timeout,
                                                   std::size_t maxFrameBytes) override {
        std::unique_lock<std::mutex> lock(rx_->mutex);
        const bool ready = rx_->cv.wait_for(
            lock, timeout, [&] { return !rx_->frames.empty() || rx_->closed || localClosed_; });
        if (!ready) {
            return yams::Error{yams::ErrorCode::Timeout, "pipe read timeout"};
        }
        if (localClosed_) {
            return yams::Error{yams::ErrorCode::OperationCancelled, "pipe closed"};
        }
        if (rx_->frames.empty()) {
            return yams::Error{yams::ErrorCode::NotFound, "pipe eof"};
        }
        auto frame = std::move(rx_->frames.front());
        rx_->frames.pop_front();
        if (frame.size() > maxFrameBytes) {
            return yams::Error{yams::ErrorCode::InvalidData, "frame too large"};
        }
        return frame;
    }

    yams::Result<void> writeFrame(std::span<const std::byte> payload, std::chrono::milliseconds,
                                  std::size_t maxFrameBytes) override {
        if (payload.size() > maxFrameBytes) {
            return yams::Error{yams::ErrorCode::InvalidArgument, "frame too large"};
        }
        {
            std::lock_guard<std::mutex> lock(tx_->mutex);
            if (tx_->closed || localClosed_) {
                return yams::Error{yams::ErrorCode::OperationCancelled, "pipe closed"};
            }
            tx_->frames.emplace_back(payload.begin(), payload.end());
        }
        tx_->cv.notify_one();
        return {};
    }

    void close() noexcept override {
        localClosed_ = true;
        {
            std::lock_guard<std::mutex> lock(tx_->mutex);
            tx_->closed = true;
        }
        tx_->cv.notify_all();
        {
            std::lock_guard<std::mutex> lock(rx_->mutex);
            rx_->closed = true;
        }
        rx_->cv.notify_all();
    }

private:
    std::shared_ptr<PipeQueue> rx_;
    std::shared_ptr<PipeQueue> tx_;
    std::atomic<bool> localClosed_{false};
};

struct PipePair {
    std::unique_ptr<PipeFrameSource> a;
    std::unique_ptr<PipeFrameSource> b;
};

PipePair makePipePair() {
    auto aToB = std::make_shared<PipeQueue>();
    auto bToA = std::make_shared<PipeQueue>();
    return {std::make_unique<PipeFrameSource>(bToA, aToB),
            std::make_unique<PipeFrameSource>(aToB, bToA)};
}

struct ScopedTempDir {
    std::filesystem::path path;
    explicit ScopedTempDir(std::string_view label) {
        path = std::filesystem::temp_directory_path() /
               ("yams-p2p-bench-" + std::string(label) + "-" +
                std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(path);
    }
    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

struct BenchArgs {
    std::size_t handshakeIters{1000};
    std::size_t validateIters{20000};
    std::size_t deltaRounds{10};
    std::size_t deltasPerRound{48};
    std::size_t querySessions{400};
};

BenchArgs parseArgs(int argc, char** argv) {
    BenchArgs args;
    for (int i = 1; i < argc; ++i) {
        std::string_view flag(argv[i]);
        auto nextVal = [&]() -> std::size_t {
            return (i + 1 < argc) ? static_cast<std::size_t>(std::stoull(argv[++i])) : 0;
        };
        if (flag == "--handshakes") {
            args.handshakeIters = nextVal();
        } else if (flag == "--validates") {
            args.validateIters = nextVal();
        } else if (flag == "--delta-rounds") {
            args.deltaRounds = nextVal();
        } else if (flag == "--deltas-per-round") {
            args.deltasPerRound = nextVal();
        } else if (flag == "--queries") {
            args.querySessions = nextVal();
        }
    }
    return args;
}

double elapsedMs(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start)
        .count();
}

} // namespace

int main(int argc, char** argv) {
    const auto args = parseArgs(argc, argv);

    const std::string pinA(64, 'a');
    const std::string pinB(64, 'b');
    const std::string digestA(64, '1');
    const std::string digestB(64, '2');

    // 1. Control-frame encode + decode + validate throughput
    const nlohmann::json sampleHello{
        {"type", "hello"},
        {"protocol", p2p::kP2pProtocolVersion},
        {"schema_version", p2p::kP2pEnvelopeSchemaVersion},
        {"node_id", "node-a"},
        {"corpus_id", "bench-corpus"},
        {"corpus_epoch", 7},
        {"max_writer_advance", p2p::kMaxP2pWriterAdvance},
        {"max_writer_window_bytes", p2p::kMaxP2pWriterWindowBytes},
    };
    ms::VersionVector sampleVv;
    sampleVv.observe("node-a", 12);
    sampleVv.observe("node-b", 9);
    ms::VersionVector sampleAckVv;
    sampleAckVv.observe("node-a", 44);
    sampleAckVv.observe("node-b", 9);
    const nlohmann::json sampleState{
        {"type", "state"},
        {"vv", sampleVv},
        {"seen", sampleVv.counters()},
        {"commitments",
         nlohmann::json::array({{{"writer_id", "node-a"}, {"counter", 12}, {"digest", digestA}},
                                {{"writer_id", "node-b"}, {"counter", 9}, {"digest", digestB}}})},
        {"quarantined_writers", nlohmann::json::array()},
    };
    const nlohmann::json sampleWindow{
        {"type", "writer_window"},
        {"writer_id", "node-a"},
        {"counter", 12},
        {"digest", digestA},
    };
    const nlohmann::json sampleProof{
        {"type", "history_proof"},
        {"writer_id", "node-a"},
        {"counter", 9},
        {"digest", digestA},
    };
    const nlohmann::json sampleBatch{
        {"type", "delta_batch"},
        {"count", 32},
        {"has_more", true},
    };
    const nlohmann::json sampleAck{
        {"type", "delta_ack"},
        {"received", 32},
        {"merged", 32},
        {"replayed", 0},
        {"quarantined", nlohmann::json::object()},
        {"vv", sampleAckVv},
    };
    const std::vector<std::vector<std::byte>> handshakeFrames = {
        toBytes(sampleHello.dump()),
        toBytes(sampleState.dump()),
        toBytes(sampleWindow.dump()),
        toBytes(sampleProof.dump()),
    };
    const std::vector<std::vector<std::byte>> deltaFrames = {
        toBytes(sampleBatch.dump()),
        toBytes(sampleAck.dump()),
    };
    const p2p::DeltaExchangeOptions deltaOpts{};

    std::size_t framesValidated = 0;
    const auto tValidate = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < args.validateIters; ++i) {
        for (const auto& f : handshakeFrames) {
            auto r = p2p::detail::validateHandshakeControlFrame(f);
            if (!r) {
                std::cerr << "validateHandshakeControlFrame failed: " << r.error().message << "\n";
                return 2;
            }
            ++framesValidated;
        }
        for (const auto& f : deltaFrames) {
            auto r = p2p::detail::validateDeltaControlFrame(f, deltaOpts);
            if (!r) {
                std::cerr << "validateDeltaControlFrame failed: " << r.error().message << "\n";
                return 2;
            }
            ++framesValidated;
        }
    }
    const double validateMs = elapsedMs(tValidate);

    // 2. Full 4-round handshake throughput
    p2p::InMemoryPeerTrustStore trustA;
    p2p::InMemoryPeerTrustStore trustB;
    (void)trustA.enrollOperatorPeer("node-b", pinB);
    (void)trustB.enrollOperatorPeer("node-a", pinA);

    p2p::PeerHandshakeConfig cfgA;
    cfgA.nodeId = "node-a";
    cfgA.corpusId = "bench-corpus";
    cfgA.corpusEpoch = 7;
    cfgA.localVersion.observe("node-a", 12);
    cfgA.localVersion.observe("node-b", 9);
    cfgA.localCommitments["node-a"] = ms::WriterHistoryCommitment{.counter = 12, .digest = digestA};
    cfgA.localCommitments["node-b"] = ms::WriterHistoryCommitment{.counter = 9, .digest = digestB};
    cfgA.resolveLocalCommitment = [&](std::uint64_t counter) {
        return yams::Result<ms::WriterHistoryCommitment>{
            ms::WriterHistoryCommitment{.counter = counter, .digest = digestA}};
    };
    cfgA.resolveLocalWindow = [&](std::uint64_t, std::size_t, std::size_t) {
        return yams::Result<ms::WriterHistoryCommitment>{
            ms::WriterHistoryCommitment{.counter = 12, .digest = digestA}};
    };

    p2p::PeerHandshakeConfig cfgB;
    cfgB.nodeId = "node-b";
    cfgB.corpusId = "bench-corpus";
    cfgB.corpusEpoch = 7;
    cfgB.localVersion.observe("node-a", 12);
    cfgB.localVersion.observe("node-b", 9);
    cfgB.localCommitments["node-a"] = ms::WriterHistoryCommitment{.counter = 12, .digest = digestA};
    cfgB.localCommitments["node-b"] = ms::WriterHistoryCommitment{.counter = 9, .digest = digestB};
    cfgB.resolveLocalCommitment = [&](std::uint64_t counter) {
        return yams::Result<ms::WriterHistoryCommitment>{
            ms::WriterHistoryCommitment{.counter = counter, .digest = digestB}};
    };
    cfgB.resolveLocalWindow = [&](std::uint64_t, std::size_t, std::size_t) {
        return yams::Result<ms::WriterHistoryCommitment>{
            ms::WriterHistoryCommitment{.counter = 9, .digest = digestB}};
    };

    const p2p::detail::ChannelIdentity idA{
        .localNodeId = "node-a", .peerCertCn = "node-b", .peerSpkiPin = pinB};
    const p2p::detail::ChannelIdentity idB{
        .localNodeId = "node-b", .peerCertCn = "node-a", .peerSpkiPin = pinA};

    std::size_t handshakesOk = 0;
    const auto tHandshake = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < args.handshakeIters; ++i) {
        auto pipes = makePipePair();
        std::thread serverThread([&] {
            auto r = p2p::detail::acceptPeerHandshake(*pipes.b, idB, cfgB, trustB);
            if (!r || !r.value().peerPrefixMatches || r.value().peerNodeId != "node-a") {
                std::cerr << "acceptPeerHandshake failed\n";
                std::exit(3);
            }
        });
        auto clientRes = p2p::detail::initiatePeerHandshake(*pipes.a, idA, cfgA, trustA);
        serverThread.join();
        if (!clientRes || !clientRes.value().peerPrefixMatches ||
            clientRes.value().peerNodeId != "node-b") {
            std::cerr << "initiatePeerHandshake failed: "
                      << (clientRes ? "bad result" : clientRes.error().message) << "\n";
            return 3;
        }
        ++handshakesOk;
    }
    const double handshakeMs = elapsedMs(tHandshake);

    // 3. End-to-end signed delta exchange (handshake + multi-batch send/receive/verify/apply)
    auto kpA = ms::generateWriterKeyPair();
    auto kpB = ms::generateWriterKeyPair();
    if (!kpA || !kpB) {
        std::cerr << "keygen failed\n";
        return 4;
    }
    auto keyA = p2p::TlsIdentity::fromPrivateKeyPem("node-a", kpA.value().privateKeyPem);
    auto keyB = p2p::TlsIdentity::fromPrivateKeyPem("node-b", kpB.value().privateKeyPem);
    if (!keyA || !keyB) {
        std::cerr << "tls identity failed\n";
        return 4;
    }
    ms::WriterAuthConfig authCfgA;
    authCfgA.required = true;
    authCfgA.localWriterId = "node-a";
    authCfgA.localKeyId = "node-a-v1";
    authCfgA.localPrivateKeyPem = kpA.value().privateKeyPem;
    authCfgA.trustedKeys.push_back(
        {.writerId = "node-a", .keyId = "node-a-v1", .publicKeyPem = kpA.value().publicKeyPem});
    authCfgA.trustedKeys.push_back(
        {.writerId = "node-b", .keyId = "node-b-v1", .publicKeyPem = kpB.value().publicKeyPem});

    ms::WriterAuthConfig authCfgB;
    authCfgB.required = true;
    authCfgB.localWriterId = "node-b";
    authCfgB.localKeyId = "node-b-v1";
    authCfgB.localPrivateKeyPem = kpB.value().privateKeyPem;
    authCfgB.trustedKeys = authCfgA.trustedKeys;

    auto authA = ms::WriterAuthenticator::create(authCfgA, "bench-corpus", 7);
    auto authB = ms::WriterAuthenticator::create(authCfgB, "bench-corpus", 7);
    if (!authA || !authB) {
        std::cerr << "auth create failed\n";
        return 4;
    }

    auto backendA = std::make_unique<InMemoryBackend>();
    auto backendB = std::make_unique<InMemoryBackend>();
    ms::MemorySyncConfig syncCfgA;
    syncCfgA.nodeId = "node-a";
    syncCfgA.corpusId = "bench-corpus";
    syncCfgA.corpusEpoch = 7;
    syncCfgA.writerAuth = authA.value();

    ms::MemorySyncConfig syncCfgB;
    syncCfgB.nodeId = "node-b";
    syncCfgB.corpusId = "bench-corpus";
    syncCfgB.corpusEpoch = 7;
    syncCfgB.writerAuth = authB.value();

    ms::MemorySyncService svcA(std::move(backendA), syncCfgA);
    ms::MemorySyncService svcB(std::move(backendB), syncCfgB);

    p2p::InMemoryPeerTrustStore deltaTrustA;
    p2p::InMemoryPeerTrustStore deltaTrustB;
    (void)deltaTrustA.enrollOperatorPeer("node-b", keyB.value().spkiPin());
    (void)deltaTrustB.enrollOperatorPeer("node-a", keyA.value().spkiPin());
    const p2p::detail::ChannelIdentity deltaIdA{
        .localNodeId = "node-a",
        .peerCertCn = "node-b",
        .peerSpkiPin = keyB.value().spkiPin(),
        .peerPublicKeyPem = kpB.value().publicKeyPem,
    };
    const p2p::detail::ChannelIdentity deltaIdB{
        .localNodeId = "node-b",
        .peerCertCn = "node-a",
        .peerSpkiPin = keyA.value().spkiPin(),
        .peerPublicKeyPem = kpA.value().publicKeyPem,
    };

    const auto makeSyncHandshakeCfg = [&](ms::MemorySyncService& svc, const std::string& nodeId) {
        const auto rep = svc.replicationState();
        p2p::PeerHandshakeConfig cfg;
        cfg.nodeId = nodeId;
        cfg.corpusId = "bench-corpus";
        cfg.corpusEpoch = 7;
        cfg.localVersion = rep.version;
        cfg.localCommitments = rep.commitments;
        cfg.localQuarantinedWriters = rep.quarantinedWriters;
        cfg.resolveLocalCommitment = [&svc](std::uint64_t c) {
            return svc.localHistoryCommitmentAt(c);
        };
        cfg.resolveLocalWindow = [&svc](std::uint64_t after, std::size_t maxRec,
                                        std::size_t maxBytes) {
            return svc.localHistoryWindowAfter(after, maxRec, maxBytes);
        };
        return cfg;
    };

    std::size_t totalDeltasMerged = 0;
    std::size_t pubCounter = 0;
    const std::vector<std::byte> payload(256, std::byte{0x5A});
    const auto tDelta = std::chrono::steady_clock::now();
    for (std::size_t round = 0; round < args.deltaRounds; ++round) {
        for (std::size_t d = 0; d < args.deltasPerRound; ++d) {
            const std::string key = "doc/bench/" + std::to_string(pubCounter++);
            auto r = svcA.publish(key, payload);
            if (!r) {
                std::cerr << "publish failed: " << r.error().message << "\n";
                return 5;
            }
        }
        auto hcA = makeSyncHandshakeCfg(svcA, "node-a");
        auto hcB = makeSyncHandshakeCfg(svcB, "node-b");
        auto pipes = makePipePair();

        p2p::DeltaExchangeStats serverStats{};
        std::thread serverThread([&] {
            auto hs = p2p::detail::acceptPeerHandshake(*pipes.b, deltaIdB, hcB, deltaTrustB);
            if (!hs) {
                std::cerr << "delta server hs failed: " << hs.error().message << "\n";
                std::exit(6);
            }
            auto ex =
                p2p::detail::acceptDeltaExchange(*pipes.b, "node-b", svcB, hs.value(), deltaOpts);
            if (!ex) {
                std::cerr << "delta server ex failed: " << ex.error().message << "\n";
                std::exit(6);
            }
            serverStats = ex.value();
        });
        auto hsA = p2p::detail::initiatePeerHandshake(*pipes.a, deltaIdA, hcA, deltaTrustA);
        if (!hsA) {
            std::cerr << "delta client hs failed: " << hsA.error().message << "\n";
            return 6;
        }
        auto exA =
            p2p::detail::initiateDeltaExchange(*pipes.a, "node-a", svcA, hsA.value(), deltaOpts);
        serverThread.join();
        if (!exA) {
            std::cerr << "delta client ex failed: " << exA.error().message << "\n";
            return 6;
        }
        totalDeltasMerged += serverStats.merged;
    }
    const double deltaMs = elapsedMs(tDelta);

    // 4. Inbound query session throughput (remote_search + remote_fetch + bye)
    ScopedTempDir regDir("reg");
    auto registryRes = p2p::PeerRegistry::open(regDir.path / "peers.sqlite", 64);
    if (!registryRes) {
        std::cerr << "registry open failed: " << registryRes.error().message << "\n";
        return 7;
    }
    auto& registry = *registryRes.value();
    if (auto pin = registry.verifyOrPin("node-a", keyA.value().spkiPin(), true); !pin) {
        std::cerr << "registry pin failed: " << pin.error().message << "\n";
        return 7;
    }

    const std::vector<std::byte> fetchPayload = toBytes("benchmark-remote-fetch-payload-content");
    const std::string fetchHash =
        yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(fetchPayload));

    p2p::detail::InboundSessionOptions qOpts;
    qOpts.nodeId = "node-b";
    qOpts.corpusId = "bench-corpus";
    qOpts.corpusEpoch = 7;
    qOpts.timeout = 5000ms;
    qOpts.sessionTimeout = 10000ms;
    qOpts.onRemoteSearch = [&](const nlohmann::json& req, const p2p::P2pQueryContext&) {
        return yams::Result<nlohmann::json>{nlohmann::json{
            {"results",
             nlohmann::json::array(
                 {{{"hash", fetchHash}, {"title", req.value("query", "")}, {"score", 1}}})},
            {"total", 1},
        }};
    };
    qOpts.onRemoteFetch = [&](const nlohmann::json&, const p2p::P2pQueryContext&) {
        return yams::Result<std::pair<nlohmann::json, std::vector<std::byte>>>{
            {nlohmann::json{{"title", "bench"}, {"mime_type", "text/plain"}}, fetchPayload}};
    };

    const nlohmann::json qHello{
        {"type", "hello"},
        {"mode", "query"},
        {"protocol", p2p::kP2pProtocolVersion},
        {"schema_version", p2p::kP2pEnvelopeSchemaVersion},
        {"node_id", "node-a"},
        {"corpus_id", "bench-corpus"},
        {"corpus_epoch", 7},
        {"max_writer_advance", p2p::kMaxP2pWriterAdvance},
        {"max_writer_window_bytes", p2p::kMaxP2pWriterWindowBytes},
    };
    const nlohmann::json qSearch{
        {"type", "remote_search"},
        {"query", "benchmark"},
        {"limit", 10},
        {"tags", nlohmann::json::array({"t1", "t2"})},
        {"search_type", "hybrid"},
    };
    const nlohmann::json qFetch{
        {"type", "remote_fetch"},
        {"hash", fetchHash},
        {"max_bytes", 65536},
    };
    const nlohmann::json qBye{{"type", "bye"}};

    std::size_t queriesOk = 0;
    const auto tQuery = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < args.querySessions; ++i) {
        auto pipes = makePipePair();
        std::thread serverThread([&] {
            auto outcome =
                p2p::detail::runInboundSession(*pipes.b, deltaIdB, svcB, registry, qOpts);
            if (!outcome.result) {
                std::cerr << "query server failed: " << outcome.result.error().message << "\n";
                std::exit(8);
            }
        });
        if (!p2p::detail::writeJson(*pipes.a, qHello, 5000ms) ||
            !p2p::detail::readJson(*pipes.a, 5000ms) ||
            !p2p::detail::writeJson(*pipes.a, qSearch, 5000ms) ||
            !p2p::detail::readJson(*pipes.a, 5000ms) ||
            !p2p::detail::writeJson(*pipes.a, qFetch, 5000ms) ||
            !p2p::detail::readJson(*pipes.a, 5000ms)) {
            std::cerr << "query client control exchange failed\n";
            return 8;
        }
        auto gotPayload = pipes.a->readFrame(5000ms, p2p::kP2pMaxValuePayloadBytes);
        if (!gotPayload || gotPayload.value() != fetchPayload) {
            std::cerr << "query client fetch payload mismatch\n";
            return 8;
        }
        (void)p2p::detail::writeJson(*pipes.a, qBye, 5000ms);
        pipes.a->close();
        serverThread.join();
        ++queriesOk;
    }
    const double queryMs = elapsedMs(tQuery);

    const std::string oracleSummary =
        "v=" + std::to_string(framesValidated) + ";h=" + std::to_string(handshakesOk) +
        ";d=" + std::to_string(totalDeltasMerged) +
        ";vvA=" + std::to_string(svcB.currentVersion().get("node-a")) +
        ";q=" + std::to_string(queriesOk);

    nlohmann::json out{
        {"validate_ms", validateMs},
        {"validate_us_per_frame", (validateMs * 1000.0) / static_cast<double>(framesValidated)},
        {"handshake_ms", handshakeMs},
        {"handshake_us_per_op", (handshakeMs * 1000.0) / static_cast<double>(handshakesOk)},
        {"delta_ms", deltaMs},
        {"delta_us_per_record", (deltaMs * 1000.0) / static_cast<double>(totalDeltasMerged)},
        {"query_ms", queryMs},
        {"query_us_per_session", (queryMs * 1000.0) / static_cast<double>(queriesOk)},
        {"oracle",
         {
             {"frames_validated", framesValidated},
             {"handshakes_ok", handshakesOk},
             {"deltas_merged", totalDeltasMerged},
             {"peer_vv_node_a", svcB.currentVersion().get("node-a")},
             {"queries_ok", queriesOk},
             {"summary", oracleSummary},
         }},
    };
    std::cout << out.dump() << "\n";
    return 0;
}
