// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
// Clean-room Slice 5 benchmark: MemorySyncLoop publish/sync, multi-writer delta export/apply,
// staged erase outbox + tombstone GC, cold bootstrap export/apply, and runtime-trust verification.

#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace yams::memory_sync;
using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

double usSince(Clock::time_point start) {
    return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

std::vector<std::byte> toBytes(std::string_view s) {
    std::vector<std::byte> out(s.size());
    std::memcpy(out.data(), s.data(), s.size());
    return out;
}

struct ScopedDir {
    std::filesystem::path dir;
    explicit ScopedDir(std::string_view tag) {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              ("yams_slice5_memsync_" + std::string(tag) + "_" + std::to_string(stamp));
        std::filesystem::create_directories(dir);
    }
    ~ScopedDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

struct KeyPair {
    std::string privPem;
    std::string pubPem;
};

KeyPair makeKey() {
    auto res = generateWriterKeyPair();
    if (!res) {
        std::cerr << "generateWriterKeyPair failed: " << res.error().message << "\n";
        std::exit(1);
    }
    return {std::move(res.value().privateKeyPem), std::move(res.value().publicKeyPem)};
}

std::shared_ptr<const WriterAuthenticator> makeAuth(std::string writerId, std::string keyId,
                                                    const KeyPair& local,
                                                    std::vector<TrustedWriterKey> trusted,
                                                    bool required = true) {
    WriterAuthConfig cfg;
    cfg.required = required;
    cfg.localWriterId = std::move(writerId);
    cfg.localKeyId = std::move(keyId);
    cfg.localPrivateKeyPem = local.privPem;
    cfg.trustedKeys = std::move(trusted);
    auto auth = WriterAuthenticator::create(std::move(cfg), "bench-corpus", 1);
    if (!auth) {
        std::cerr << "WriterAuthenticator::create failed: " << auth.error().message << "\n";
        std::exit(1);
    }
    return auth.value();
}

void initFsBackend(yams::storage::FilesystemBackend& backend, const std::filesystem::path& path) {
    std::filesystem::create_directories(path);
    yams::storage::BackendConfig cfg;
    cfg.type = "filesystem";
    cfg.localPath = path;
    if (auto res = backend.initialize(cfg); !res) {
        std::cerr << "FilesystemBackend init failed: " << res.error().message << "\n";
        std::exit(1);
    }
}

struct BenchMetrics {
    double publishSyncUs{0.0};
    double deltaExportApplyUs{0.0};
    double eraseOutboxUs{0.0};
    double coldBootstrapUs{0.0};
    double runtimeTrustUs{0.0};
    std::uint64_t publishCount{0};
    std::uint64_t appliedCount{0};
    std::uint64_t erasedCount{0};
    std::uint64_t bootstrapCount{0};
    std::uint64_t trustCount{0};
};

BenchMetrics runAll(std::size_t scale) {
    BenchMetrics m{};
    ScopedDir root("run");

    const auto keyA = makeKey();
    const auto keyB = makeKey();
    const auto keyRuntime = makeKey();

    std::vector<TrustedWriterKey> trustedAB{
        {.writerId = "writer-a", .keyId = "k-a", .publicKeyPem = keyA.pubPem, .revoked = false},
        {.writerId = "writer-b", .keyId = "k-b", .publicKeyPem = keyB.pubPem, .revoked = false},
    };
    auto authA = makeAuth("writer-a", "k-a", keyA, trustedAB);
    auto authB = makeAuth("writer-b", "k-b", keyB, trustedAB);
    auto authRuntime = makeAuth(
        "writer-rt", "k-rt", keyRuntime,
        {{.writerId = "writer-rt", .keyId = "k-rt", .publicKeyPem = keyRuntime.pubPem}}, true);

    MemorySyncLimits limits{};
    MemorySyncControl exclCtrl{};
    exclCtrl.exclusiveBackend = true;

    const std::size_t kPublishOps = 60 * scale;
    const std::size_t kEraseOps = 20 * scale;
    const std::size_t kTrustOps = 40 * scale;

    // 1. Signed publish + exclusive syncFully (with history entries + checkpoint + SweepStore)
    yams::storage::FilesystemBackend backendA;
    initFsBackend(backendA, root.dir / "node_a");
    MemorySyncLoop loopA(backendA, "writer-a", "bench-corpus", 1, false, limits, exclCtrl, {},
                         authA);
    if (auto s = loopA.syncFully(); !s) {
        std::cerr << "initial syncA failed: " << s.error().message << "\n";
        std::exit(1);
    }

    const auto t1 = Clock::now();
    for (std::size_t i = 0; i < kPublishOps; ++i) {
        const std::string key = "doc/key_" + std::to_string(i);
        const std::string payload = "payload_body_" + std::to_string(i) + "_0123456789abcdef";
        if (auto p = loopA.publish(key, toBytes(payload)); !p) {
            std::cerr << "publish A failed: " << p.error().message << "\n";
            std::exit(1);
        }
        ++m.publishCount;
    }
    if (auto s = loopA.syncFully(); !s) {
        std::cerr << "syncA failed: " << s.error().message << "\n";
        std::exit(1);
    }
    m.publishSyncUs = usSince(t1) / static_cast<double>(kPublishOps);

    // 2. Delta export + validateHistoryExtension + applyDeltas onto replica B
    yams::storage::FilesystemBackend backendB;
    initFsBackend(backendB, root.dir / "node_b");
    MemorySyncLoop loopB(backendB, "writer-b", "bench-corpus", 1, false, limits, exclCtrl, {},
                         authB);
    if (auto s = loopB.syncFully(); !s) {
        std::cerr << "initial syncB failed: " << s.error().message << "\n";
        std::exit(1);
    }

    const auto t2 = Clock::now();
    VersionVector cursorB = loopB.currentVersion();
    for (;;) {
        auto exported = loopA.exportAllDeltasAfter(cursorB, 32);
        if (!exported) {
            std::cerr << "exportAllDeltasAfter failed: " << exported.error().message << "\n";
            std::exit(1);
        }
        if (exported.value().deltas.empty()) {
            break;
        }
        const auto lastCounter = exported.value().deltas.back().record.vv.get("writer-a");
        auto commitment = loopA.localHistoryCommitmentAt(lastCounter);
        if (!commitment) {
            std::cerr << "localHistoryCommitmentAt failed: " << commitment.error().message << "\n";
            std::exit(1);
        }
        auto validExt =
            loopB.validateHistoryExtension("writer-a", exported.value().deltas, commitment.value());
        if (!validExt || validExt.value().has_value()) {
            std::cerr << "validateHistoryExtension failed\n";
            std::exit(1);
        }
        auto applied = loopB.applyDeltas(exported.value().deltas);
        if (!applied) {
            std::cerr << "applyDeltas failed: " << applied.error().message << "\n";
            std::exit(1);
        }
        m.appliedCount += applied.value().merged;
        cursorB = applied.value().version;
        if (!exported.value().hasMore) {
            break;
        }
    }
    m.deltaExportApplyUs = usSince(t2) / static_cast<double>(kPublishOps);

    // 3. Staged erase outbox -> publishStagedErase -> collectTombstoneGarbage
    const auto t3 = Clock::now();
    for (std::size_t i = 0; i < kEraseOps; ++i) {
        const std::string key = "doc/key_" + std::to_string(i);
        if (auto st = loopA.stageErase(key, "tomb_" + std::to_string(i), false); !st) {
            std::cerr << "stageErase failed: " << st.error().message << "\n";
            std::exit(1);
        }
        if (auto pub = loopA.publishStagedErase(key); !pub) {
            std::cerr << "publishStagedErase failed: " << pub.error().message << "\n";
            std::exit(1);
        }
        ++m.erasedCount;
    }
    if (auto s = loopA.syncFully(); !s) {
        std::cerr << "post-erase syncA failed: " << s.error().message << "\n";
        std::exit(1);
    }
    m.eraseOutboxUs = usSince(t3) / static_cast<double>(kEraseOps);

    // 4. Cold bootstrap export from A -> applyColdBootstrap onto empty replica C
    yams::storage::FilesystemBackend backendC;
    initFsBackend(backendC, root.dir / "node_c");
    MemorySyncLoop loopC(backendC, "writer-b", "bench-corpus", 1, false, limits, exclCtrl, {},
                         authB);

    const auto t4 = Clock::now();
    const auto frozenA = loopA.replicationState();
    auto snap = loopA.exportColdBootstrap(frozenA, 4096, 64 * 1024 * 1024);
    if (!snap) {
        std::cerr << "exportColdBootstrap failed: " << snap.error().message << "\n";
        std::exit(1);
    }
    auto bootRes = loopC.applyColdBootstrap(snap.value(), "writer-a", 4096, 64 * 1024 * 1024);
    if (!bootRes) {
        std::cerr << "applyColdBootstrap failed: " << bootRes.error().message << "\n";
        std::exit(1);
    }
    m.bootstrapCount = bootRes.value().merged;
    m.coldBootstrapUs =
        usSince(t4) / static_cast<double>(std::max<std::size_t>(1, m.bootstrapCount));

    // 5. Runtime-trust peer verification (writer-rt enrolled only in RuntimeTrustStore)
    yams::storage::FilesystemBackend backendRt;
    initFsBackend(backendRt, root.dir / "node_rt");
    MemorySyncLoop loopRt(backendRt, "writer-rt", "bench-corpus", 1, false, limits, exclCtrl, {},
                          authRuntime);
    for (std::size_t i = 0; i < kTrustOps; ++i) {
        if (auto p =
                loopRt.publish("rt/k_" + std::to_string(i), toBytes("rt_val_" + std::to_string(i)));
            !p) {
            std::cerr << "publish RT failed: " << p.error().message << "\n";
            std::exit(1);
        }
    }
    auto rtExport = loopRt.exportLocalDeltasAfter(VersionVector{}, kTrustOps);
    if (!rtExport) {
        std::cerr << "exportLocalDeltasAfter RT failed: " << rtExport.error().message << "\n";
        std::exit(1);
    }

    yams::storage::FilesystemBackend backendVerifier;
    initFsBackend(backendVerifier, root.dir / "node_verifier");
    auto authVerifier = makeAuth("writer-b", "k-b", keyB, trustedAB, /*required=*/false);
    MemorySyncLoop loopVerifier(backendVerifier, "writer-b", "bench-corpus", 1, false, limits,
                                exclCtrl, {}, authVerifier);
    if (auto enr = loopVerifier.enrollRuntimePeer("writer-rt", keyRuntime.pubPem, SyncRole::Writer);
        !enr) {
        std::cerr << "enrollRuntimePeer failed: " << enr.error().message << "\n";
        std::exit(1);
    }

    const auto t5 = Clock::now();
    auto rtApply = loopVerifier.applyDeltas(rtExport.value().deltas);
    if (!rtApply) {
        std::cerr << "applyDeltas RT failed: " << rtApply.error().message << "\n";
        std::exit(1);
    }
    m.trustCount = rtApply.value().merged;
    m.runtimeTrustUs = usSince(t5) / static_cast<double>(kTrustOps);

    return m;
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);
    std::size_t scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = static_cast<std::size_t>(std::stoull(argv[++i]));
        }
    }
    const auto m = runAll(scale);
    const std::string oracle =
        "pub=" + std::to_string(m.publishCount) + ";app=" + std::to_string(m.appliedCount) +
        ";ers=" + std::to_string(m.erasedCount) + ";boot=" + std::to_string(m.bootstrapCount) +
        ";rt=" + std::to_string(m.trustCount);
    std::cout << json{{"publish_sync_us_per_op", m.publishSyncUs},
                      {"delta_export_apply_us_per_op", m.deltaExportApplyUs},
                      {"erase_outbox_us_per_op", m.eraseOutboxUs},
                      {"cold_bootstrap_us_per_op", m.coldBootstrapUs},
                      {"runtime_trust_verify_us_per_op", m.runtimeTrustUs},
                      {"oracle", oracle}}
                     .dump()
              << "\n";
    return 0;
}
