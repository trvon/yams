// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/p2p/multi_corpus_router.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/daemon/p2p/portable_series.h>
#include <yams/daemon/p2p/ring_policy.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

#include <catch2/catch_test_macros.hpp>

#include "../../common/test_helpers_catch2.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace yams::daemon::p2p {
namespace {

bool isLowerHex(std::string_view text) {
    return std::all_of(text.begin(), text.end(), [](char ch) {
        return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f');
    });
}

} // namespace

TEST_CASE("RingPolicy defaults match Personal, Shared, and Collaborative semantics",
          "[p2p][ring_policy]") {
    const auto personal = RingPolicy::forKind(RingKind::Personal);
    CHECK(personal.kind == RingKind::Personal);
    CHECK(personal.conflictPolicy == ConflictPolicy::LastWriteWins);
    CHECK(personal.tombstonePolicy == TombstonePolicy::Propagate);
    CHECK_FALSE(personal.ownerOnlyWriters);
    CHECK(shouldPropagateTombstone(personal));
    CHECK(canWriterPublish(personal, /*isOwner=*/true, /*isReader=*/false));
    CHECK(canWriterPublish(personal, /*isOwner=*/false, /*isReader=*/false));
    CHECK_FALSE(canWriterPublish(personal, /*isOwner=*/false, /*isReader=*/true));

    const auto shared = RingPolicy::forKind(RingKind::Shared);
    CHECK(shared.kind == RingKind::Shared);
    CHECK(shared.conflictPolicy == ConflictPolicy::LastWriteWins);
    CHECK(shared.tombstonePolicy == TombstonePolicy::LocalOnly);
    CHECK(shared.ownerOnlyWriters);
    CHECK(shared.allowReaderPeers);
    CHECK_FALSE(shouldPropagateTombstone(shared));
    CHECK(canWriterPublish(shared, /*isOwner=*/true, /*isReader=*/false));
    CHECK_FALSE(canWriterPublish(shared, /*isOwner=*/false, /*isReader=*/false));
    CHECK_FALSE(canWriterPublish(shared, /*isOwner=*/false, /*isReader=*/true));
    CHECK_FALSE(canWriterPublish(shared, /*isOwner=*/true, /*isReader=*/true));

    const auto collab = RingPolicy::forKind(RingKind::Collaborative);
    CHECK(collab.kind == RingKind::Collaborative);
    CHECK(collab.conflictPolicy == ConflictPolicy::KeepForks);
    CHECK(collab.tombstonePolicy == TombstonePolicy::LocalOnly);
    CHECK_FALSE(collab.ownerOnlyWriters);
    CHECK(collab.allowReaderPeers);
    CHECK_FALSE(shouldPropagateTombstone(collab));
    CHECK(canWriterPublish(collab, /*isOwner=*/true, /*isReader=*/false));
    CHECK(canWriterPublish(collab, /*isOwner=*/false, /*isReader=*/false));
    CHECK_FALSE(canWriterPublish(collab, /*isOwner=*/false, /*isReader=*/true));

    CHECK(ringKindToString(RingKind::Personal) == "personal");
    CHECK(ringKindToString(RingKind::Shared) == "shared");
    CHECK(ringKindToString(RingKind::Collaborative) == "collaborative");
    CHECK(parseRingKind("personal") == RingKind::Personal);
    CHECK(parseRingKind("shared") == RingKind::Shared);
    CHECK(parseRingKind("collaborative") == RingKind::Collaborative);
    CHECK_FALSE(parseRingKind("unknown").has_value());
}

TEST_CASE(
    "MultiCorpusRouter isolates rings, rejects unknown corpora without leaks, and unregisters",
    "[p2p][multi_corpus_router]") {
    MultiCorpusRouter router;

    // Unknown corpus error on empty router must match unknown corpus error on populated router.
    const auto emptyUnknown = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "nonexistent-corpus",
        .senderNodeId = "peer-1",
        .kind = SyncFrameKind::Write,
        .payload = "hello",
    });
    REQUIRE_FALSE(emptyUnknown.has_value());
    CHECK(emptyUnknown.error().code == ErrorCode::NotFound);

    std::vector<std::string> personalPayloads;
    std::vector<std::string> sharedPayloads;
    std::vector<std::string> collabPayloads;

    REQUIRE(router
                .registerCorpus("corpus-personal", RingPolicy::forKind(RingKind::Personal),
                                [&](const InboundSyncEnvelope& env) -> Result<void> {
                                    personalPayloads.push_back(env.payload);
                                    return {};
                                })
                .has_value());
    REQUIRE(router
                .registerCorpus("corpus-shared", RingPolicy::forKind(RingKind::Shared),
                                [&](const InboundSyncEnvelope& env) -> Result<void> {
                                    sharedPayloads.push_back(env.payload);
                                    return {};
                                })
                .has_value());
    REQUIRE(router
                .registerCorpus("corpus-collab", RingPolicy::forKind(RingKind::Collaborative),
                                [&](const InboundSyncEnvelope& env) -> Result<void> {
                                    collabPayloads.push_back(env.payload);
                                    return {};
                                })
                .has_value());

    CHECK(router.corpusCount() == 3);
    CHECK(router.hasCorpus("corpus-personal"));
    CHECK(router.hasCorpus("corpus-shared"));
    CHECK(router.hasCorpus("corpus-collab"));
    CHECK_FALSE(router.hasCorpus("corpus-secret"));

    // Duplicate registration fails with Conflict.
    auto dup = router.registerCorpus("corpus-personal", RingPolicy::forKind(RingKind::Personal),
                                     [](const InboundSyncEnvelope&) -> Result<void> { return {}; });
    REQUIRE_FALSE(dup.has_value());
    CHECK(dup.error().code == ErrorCode::Conflict);

    REQUIRE(router.setPeerRole("corpus-personal", "node-a", PeerCorpusRole::Writer).has_value());
    REQUIRE(router.setPeerRole("corpus-shared", "owner-1", PeerCorpusRole::Owner).has_value());
    REQUIRE(router.setPeerRole("corpus-collab", "node-b", PeerCorpusRole::Writer).has_value());

    // Route one write to each corpus and verify strict isolation.
    REQUIRE(router
                .routeInbound(InboundSyncEnvelope{
                    .corpusId = "corpus-personal",
                    .senderNodeId = "node-a",
                    .kind = SyncFrameKind::Write,
                    .payload = "p-msg",
                })
                .has_value());
    REQUIRE(router
                .routeInbound(InboundSyncEnvelope{
                    .corpusId = "corpus-shared",
                    .senderNodeId = "owner-1",
                    .kind = SyncFrameKind::Write,
                    .payload = "s-msg",
                })
                .has_value());
    REQUIRE(router
                .routeInbound(InboundSyncEnvelope{
                    .corpusId = "corpus-collab",
                    .senderNodeId = "node-b",
                    .kind = SyncFrameKind::Write,
                    .payload = "c-msg",
                })
                .has_value());

    CHECK(personalPayloads == std::vector<std::string>{"p-msg"});
    CHECK(sharedPayloads == std::vector<std::string>{"s-msg"});
    CHECK(collabPayloads == std::vector<std::string>{"c-msg"});

    // Unknown corpus error on populated router must be identical and leak no registered names.
    const auto populatedUnknown = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "nonexistent-corpus",
        .senderNodeId = "peer-1",
        .kind = SyncFrameKind::Write,
        .payload = "probe",
    });
    REQUIRE_FALSE(populatedUnknown.has_value());
    CHECK(populatedUnknown.error().code == emptyUnknown.error().code);
    CHECK(populatedUnknown.error().message == emptyUnknown.error().message);
    CHECK(populatedUnknown.error().message.find("corpus-personal") == std::string::npos);
    CHECK(populatedUnknown.error().message.find("corpus-shared") == std::string::npos);
    CHECK(populatedUnknown.error().message.find("corpus-collab") == std::string::npos);

    // Unregistration removes route cleanly.
    REQUIRE(router.unregisterCorpus("corpus-shared").has_value());
    CHECK(router.corpusCount() == 2);
    CHECK_FALSE(router.hasCorpus("corpus-shared"));
    const auto afterUnregister = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "corpus-shared",
        .senderNodeId = "owner-1",
        .kind = SyncFrameKind::Write,
        .payload = "late",
    });
    REQUIRE_FALSE(afterUnregister.has_value());
    CHECK(afterUnregister.error().code == ErrorCode::NotFound);
    CHECK(sharedPayloads.size() == 1);
}

TEST_CASE("MultiCorpusRouter enforces per-ring tombstone propagation and role gating",
          "[p2p][multi_corpus_router][policy]") {
    MultiCorpusRouter router;
    int personalCalls = 0;
    int sharedCalls = 0;
    int collabCalls = 0;

    REQUIRE(router
                .registerCorpus("personal", RingPolicy::forKind(RingKind::Personal),
                                [&](const InboundSyncEnvelope&) -> Result<void> {
                                    ++personalCalls;
                                    return {};
                                })
                .has_value());
    REQUIRE(router
                .registerCorpus("shared", RingPolicy::forKind(RingKind::Shared),
                                [&](const InboundSyncEnvelope&) -> Result<void> {
                                    ++sharedCalls;
                                    return {};
                                })
                .has_value());
    REQUIRE(router
                .registerCorpus("collab", RingPolicy::forKind(RingKind::Collaborative),
                                [&](const InboundSyncEnvelope&) -> Result<void> {
                                    ++collabCalls;
                                    return {};
                                })
                .has_value());

    // Outbound tombstone propagation policy per ring.
    const auto personalOut = router.evaluateOutboundTombstone("personal");
    REQUIRE(personalOut.has_value());
    CHECK(personalOut.value() == OutboundTombstoneDecision::Propagate);

    const auto sharedOut = router.evaluateOutboundTombstone("shared");
    REQUIRE(sharedOut.has_value());
    CHECK(sharedOut.value() == OutboundTombstoneDecision::SuppressLocalOnly);

    const auto collabOut = router.evaluateOutboundTombstone("collab");
    REQUIRE(collabOut.has_value());
    CHECK(collabOut.value() == OutboundTombstoneDecision::SuppressLocalOnly);

    // Local deletes remain allowed on all registered rings even when propagation is suppressed.
    CHECK(router.allowsLocalDelete("personal"));
    CHECK(router.allowsLocalDelete("shared"));
    CHECK(router.allowsLocalDelete("collab"));
    CHECK_FALSE(router.allowsLocalDelete("missing"));

    REQUIRE(router.setPeerRole("personal", "device-2", PeerCorpusRole::Writer).has_value());
    REQUIRE(router.setPeerRole("personal", "reader-1", PeerCorpusRole::Reader).has_value());
    REQUIRE(router.setPeerRole("shared", "owner", PeerCorpusRole::Owner).has_value());
    REQUIRE(router.setPeerRole("shared", "peer-2", PeerCorpusRole::Writer).has_value());
    REQUIRE(router.setPeerRole("shared", "reader-1", PeerCorpusRole::Reader).has_value());
    REQUIRE(router.setPeerRole("collab", "member-2", PeerCorpusRole::Writer).has_value());
    REQUIRE(router.setPeerRole("collab", "reader-1", PeerCorpusRole::Reader).has_value());

    // Inbound tombstones: propagate in Personal, dropped in Shared and Collaborative.
    const auto personalTomb = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "personal",
        .senderNodeId = "device-2",
        .kind = SyncFrameKind::Tombstone,
        .payload = "tomb-1",
    });
    REQUIRE(personalTomb.has_value());
    CHECK(personalTomb.value().disposition == RouteDisposition::Dispatched);
    CHECK(personalCalls == 1);

    const auto sharedTomb = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "shared",
        .senderNodeId = "owner",
        .kind = SyncFrameKind::Tombstone,
        .payload = "tomb-2",
    });
    REQUIRE(sharedTomb.has_value());
    CHECK(sharedTomb.value().disposition == RouteDisposition::DroppedLocalTombstone);
    CHECK(sharedCalls == 0);

    const auto collabTomb = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "collab",
        .senderNodeId = "member-2",
        .kind = SyncFrameKind::Tombstone,
        .payload = "tomb-3",
    });
    REQUIRE(collabTomb.has_value());
    CHECK(collabTomb.value().disposition == RouteDisposition::DroppedLocalTombstone);
    CHECK(collabCalls == 0);

    // Unregistered peers fail closed on all frame kinds.
    const auto unknownPeerWrite = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "shared",
        .senderNodeId = "imposter",
        .kind = SyncFrameKind::Write,
        .payload = "forged",
    });
    REQUIRE_FALSE(unknownPeerWrite.has_value());
    CHECK(unknownPeerWrite.error().code == ErrorCode::PermissionDenied);

    // Role gating: readers and non-owners blocked from writes in Shared; readers allowed ReadSync.
    const auto readerWriteShared = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "shared",
        .senderNodeId = "reader-1",
        .kind = SyncFrameKind::Write,
        .payload = "blocked",
    });
    REQUIRE_FALSE(readerWriteShared.has_value());
    CHECK(readerWriteShared.error().code == ErrorCode::PermissionDenied);

    const auto nonOwnerWriteShared = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "shared",
        .senderNodeId = "peer-2",
        .kind = SyncFrameKind::Write,
        .payload = "blocked",
    });
    REQUIRE_FALSE(nonOwnerWriteShared.has_value());
    CHECK(nonOwnerWriteShared.error().code == ErrorCode::PermissionDenied);

    const auto readerReadSyncShared = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "shared",
        .senderNodeId = "reader-1",
        .kind = SyncFrameKind::ReadSync,
        .payload = "pull",
    });
    REQUIRE(readerReadSyncShared.has_value());
    CHECK(readerReadSyncShared.value().disposition == RouteDisposition::Dispatched);
    CHECK(sharedCalls == 1);

    // Personal ring sets allowReaderPeers = false, so reader ReadSync is also denied.
    const auto readerReadSyncPersonal = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "personal",
        .senderNodeId = "reader-1",
        .kind = SyncFrameKind::ReadSync,
        .payload = "pull",
    });
    REQUIRE_FALSE(readerReadSyncPersonal.has_value());
    CHECK(readerReadSyncPersonal.error().code == ErrorCode::PermissionDenied);

    // Readers are also blocked from writes in Personal and Collaborative.
    const auto readerWritePersonal = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "personal",
        .senderNodeId = "reader-1",
        .kind = SyncFrameKind::Write,
        .payload = "blocked",
    });
    REQUIRE_FALSE(readerWritePersonal.has_value());
    CHECK(readerWritePersonal.error().code == ErrorCode::PermissionDenied);

    const auto readerWriteCollab = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "collab",
        .senderNodeId = "reader-1",
        .kind = SyncFrameKind::Write,
        .payload = "blocked",
    });
    REQUIRE_FALSE(readerWriteCollab.has_value());
    CHECK(readerWriteCollab.error().code == ErrorCode::PermissionDenied);

    // Fallback RoleResolver authorizes peers not in the explicit table (e.g. trust store).
    router.setRoleResolver([](std::string_view corpusId,
                              std::string_view senderNodeId) -> std::optional<PeerCorpusRole> {
        if (corpusId == "collab" && senderNodeId == "resolver-reader") {
            return PeerCorpusRole::Reader;
        }
        return std::nullopt;
    });
    const auto resolverReadCollab = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "collab",
        .senderNodeId = "resolver-reader",
        .kind = SyncFrameKind::ReadSync,
        .payload = "pull",
    });
    REQUIRE(resolverReadCollab.has_value());
    CHECK(collabCalls == 1);

    // Unknown SyncFrameKind fails closed with InvalidArgument.
    const auto unknownKind = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "collab",
        .senderNodeId = "resolver-reader",
        .kind = static_cast<SyncFrameKind>(0xFF),
        .payload = "bad-kind",
    });
    REQUIRE_FALSE(unknownKind.has_value());
    CHECK(unknownKind.error().code == ErrorCode::InvalidArgument);

    // Empty senderNodeId fails identically for registered and unregistered corpora.
    const auto emptySenderRegistered = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "collab",
        .senderNodeId = "",
        .kind = SyncFrameKind::ReadSync,
        .payload = "probe",
    });
    const auto emptySenderUnregistered = router.routeInbound(InboundSyncEnvelope{
        .corpusId = "does-not-exist",
        .senderNodeId = "",
        .kind = SyncFrameKind::ReadSync,
        .payload = "probe",
    });
    REQUIRE_FALSE(emptySenderRegistered.has_value());
    REQUIRE_FALSE(emptySenderUnregistered.has_value());
    CHECK(emptySenderRegistered.error().code == ErrorCode::PermissionDenied);
    CHECK(emptySenderUnregistered.error().code == emptySenderRegistered.error().code);
    CHECK(emptySenderUnregistered.error().message == emptySenderRegistered.error().message);
}

TEST_CASE("MultiCorpusRouter supports concurrent routing and reentrant handler queries",
          "[p2p][multi_corpus_router][concurrency]") {
    MultiCorpusRouter router;
    std::atomic<int> dispatched{0};
    std::atomic<bool> callbackOk{true};
    std::atomic<bool> routeOk{true};

    REQUIRE(router
                .registerCorpus("collab-mt", RingPolicy::forKind(RingKind::Collaborative),
                                [&](const InboundSyncEnvelope& env) -> Result<void> {
                                    // Reentrant read must not deadlock (lock released before call).
                                    // Avoid Catch2 assertions on worker threads (OutputRedirect is
                                    // not thread-safe in Catch2 3.16+).
                                    if (!router.hasCorpus(env.corpusId) ||
                                        !router.policyFor(env.corpusId).has_value()) {
                                        callbackOk.store(false, std::memory_order_relaxed);
                                    }
                                    dispatched.fetch_add(1, std::memory_order_relaxed);
                                    return {};
                                })
                .has_value());

    constexpr int kThreads = 4;
    constexpr int kIters = 50;
    for (int t = 0; t < kThreads; ++t) {
        REQUIRE(router.setPeerRole("collab-mt", "peer-" + std::to_string(t), PeerCorpusRole::Writer)
                    .has_value());
    }
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            for (int i = 0; i < kIters; ++i) {
                auto res = router.routeInbound(InboundSyncEnvelope{
                    .corpusId = "collab-mt",
                    .senderNodeId = "peer-" + std::to_string(t),
                    .kind = SyncFrameKind::Write,
                    .payload = "msg-" + std::to_string(i),
                });
                if (!res.has_value()) {
                    routeOk.store(false, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    CHECK(callbackOk.load(std::memory_order_relaxed));
    CHECK(routeOk.load(std::memory_order_relaxed));
    CHECK(dispatched.load(std::memory_order_relaxed) == kThreads * kIters);
}

TEST_CASE("Portable seriesId is deterministic and never embeds device-local paths",
          "[p2p][portable_series]") {
    const auto id1 = makePortableSeriesId("node-macbook", "doc-uuid-42");
    const auto id2 = makePortableSeriesId("node-macbook", "doc-uuid-42");
    const auto idDifferentNode = makePortableSeriesId("node-iphone", "doc-uuid-42");
    const auto idDifferentDoc = makePortableSeriesId("node-macbook", "doc-uuid-43");

    REQUIRE(id1.has_value());
    REQUIRE(id2.has_value());
    REQUIRE(idDifferentNode.has_value());
    REQUIRE(idDifferentDoc.has_value());

    CHECK(id1.value() == id2.value());
    CHECK(id1.value() != idDifferentNode.value());
    CHECK(id1.value() != idDifferentDoc.value());
    REQUIRE(id1.value().starts_with("series:"));
    CHECK(id1.value().size() == std::string_view("series:").size() + 64);
    CHECK(isLowerHex(std::string_view(id1.value()).substr(7)));

    // Even if a caller passes a path-like logicalDocId, the resulting seriesId never leaks it.
    const auto fromPathLike =
        makePortableSeriesId("node-a", "/Users/alice/private/vault/secret.md");
    REQUIRE(fromPathLike.has_value());
    CHECK(fromPathLike.value().find("/Users/") == std::string::npos);
    CHECK(fromPathLike.value().find("alice") == std::string::npos);
    CHECK(fromPathLike.value().find("secret.md") == std::string::npos);
    CHECK(fromPathLike.value().starts_with("series:"));
    CHECK(isLowerHex(std::string_view(fromPathLike.value()).substr(7)));

    // Empty inputs are rejected.
    CHECK_FALSE(makePortableSeriesId("", "doc-1").has_value());
    CHECK_FALSE(makePortableSeriesId("node-1", "").has_value());
}

TEST_CASE("sanitizePortableMetadata strips device-local keys and OS path prefixes",
          "[p2p][portable_series]") {
    const std::map<std::string, std::string> rawMap = {
        {"seriesId", "series:0123456789abcdef"},
        {"parents", "head-0,head-1"},
        {"title", "Architecture Notes"},
        {"mime", "text/markdown"},
        {"tags", "design,p2p"},
        {"content_hash", "sha256:abcdef123456"},
        // Device-local path keys (must be stripped regardless of value)
        {"file_path", "relative/notes.md"},
        {"abs_path", "/opt/data/notes.md"},
        {"local_path", "local/cache/notes.md"},
        {"device_path", "storage/notes.md"},
        {"source_path", "src/notes.md"},
        {"working_dir", "/tmp/workspace"},
        {"hostname", "trevons-macbook.local"},
        // Arbitrary custom keys with device-local path prefixes across platforms
        {"mac_ref", "/Users/alice/Documents/secret.md"},
        {"mac_uri", "file:///Users/alice/Documents/secret.md"},
        {"linux_ref", "/home/bob/notes/todo.md"},
        {"win_ref", R"(C:\Users\carol\Desktop\plan.txt)"},
        {"win_drive_d", R"(D:\vault\entry.md)"},
        {"win_uri", "file:///C:/Users/carol/Desktop/plan.txt"},
        {"ios_ref", "/var/mobile/Containers/Data/Application/UUID/doc.md"},
        {"ios_private_ref", "/private/var/mobile/Library/doc.md"},
        {"android_ref", "/data/user/0/dev.yams.app/files/doc.md"},
        {"android_shared", "/storage/emulated/0/Documents/doc.md"},
    };

    const auto cleanedMap = sanitizePortableMetadata(rawMap);
    CHECK(cleanedMap.size() == 6);
    CHECK(cleanedMap.at("seriesId") == "series:0123456789abcdef");
    CHECK(cleanedMap.at("parents") == "head-0,head-1");
    CHECK(cleanedMap.at("title") == "Architecture Notes");
    CHECK(cleanedMap.at("mime") == "text/markdown");
    CHECK(cleanedMap.at("tags") == "design,p2p");
    CHECK(cleanedMap.at("content_hash") == "sha256:abcdef123456");

    for (const char* strippedKey :
         {"file_path", "abs_path", "local_path", "device_path", "source_path", "working_dir",
          "hostname", "mac_ref", "mac_uri", "linux_ref", "win_ref", "win_drive_d", "win_uri",
          "ios_ref", "ios_private_ref", "android_ref", "android_shared"}) {
        CHECK_FALSE(cleanedMap.contains(strippedKey));
    }

    // JSON overload preserves arrays/nested portable fields and strips local keys/paths.
    const nlohmann::json rawJson = {
        {"seriesId", "series:deadbeef"},
        {"parents", nlohmann::json::array({"head-a", "head-b"})},
        {"title", "Shared Spec"},
        {"mime", "text/markdown"},
        {"tags", nlohmann::json::array({"sync", "/Users/alice/leak", "portable"})},
        {"contentHash", "sha256:9999"},
        {"file_path", "/Users/alice/spec.md"},
        {"hostname", "laptop-01"},
        {"nested",
         {
             {"working_dir", "/home/bob/repo"},
             {"origin", "C:\\Users\\carol\\spec.md"},
             {"author", "alice"},
         }},
    };

    const auto cleanedJson = sanitizePortableMetadata(rawJson);
    CHECK(cleanedJson.at("seriesId") == "series:deadbeef");
    CHECK(cleanedJson.at("parents") == nlohmann::json::array({"head-a", "head-b"}));
    CHECK(cleanedJson.at("title") == "Shared Spec");
    CHECK(cleanedJson.at("mime") == "text/markdown");
    CHECK(cleanedJson.at("tags") == nlohmann::json::array({"sync", "portable"}));
    CHECK(cleanedJson.at("contentHash") == "sha256:9999");
    CHECK_FALSE(cleanedJson.contains("file_path"));
    CHECK_FALSE(cleanedJson.contains("hostname"));
    REQUIRE(cleanedJson.contains("nested"));
    CHECK_FALSE(cleanedJson.at("nested").contains("working_dir"));
    CHECK_FALSE(cleanedJson.at("nested").contains("origin"));
    CHECK(cleanedJson.at("nested").at("author") == "alice");
}

TEST_CASE("resolveSeriesHeads preserves forks in Collaborative rings and resolves merges",
          "[p2p][portable_series][forks]") {
    const auto collab = RingPolicy::forKind(RingKind::Collaborative);
    const std::string sid = "series:00112233";

    // Empty input.
    const auto empty = resolveSeriesHeads(collab, {});
    CHECK_FALSE(empty.isForked);
    CHECK(empty.activeHeads.empty());
    CHECK_FALSE(empty.selectedHead.has_value());

    const SeriesHead h0{
        .headId = "h0",
        .seriesId = sid,
        .parents = {},
        .lamport = 1,
        .writerId = "writer-a",
        .contentHash = "hash-0",
    };
    const SeriesHead h1{
        .headId = "h1",
        .seriesId = sid,
        .parents = {"h0"},
        .lamport = 2,
        .writerId = "writer-a",
        .contentHash = "hash-1",
    };

    // Linear history -> no fork.
    const auto linear = resolveSeriesHeads(collab, {h0, h1});
    CHECK_FALSE(linear.isForked);
    REQUIRE(linear.activeHeads.size() == 1);
    CHECK(linear.activeHeads.front().headId == "h1");
    REQUIRE(linear.selectedHead.has_value());
    CHECK(linear.selectedHead->headId == "h1");

    // 2-way concurrent fork from h0.
    const SeriesHead hA{
        .headId = "hA",
        .seriesId = sid,
        .parents = {"h0"},
        .lamport = 2,
        .writerId = "writer-a",
        .contentHash = "hash-a",
    };
    const SeriesHead hB{
        .headId = "hB",
        .seriesId = sid,
        .parents = {"h0"},
        .lamport = 2,
        .writerId = "writer-b",
        .contentHash = "hash-b",
    };

    const auto fork2Forward = resolveSeriesHeads(collab, {h0, hA, hB});
    const auto fork2Reverse = resolveSeriesHeads(collab, {hB, h0, hA});
    CHECK(fork2Forward.isForked);
    REQUIRE(fork2Forward.activeHeads.size() == 2);
    CHECK(fork2Forward.activeHeads == fork2Reverse.activeHeads);
    CHECK(fork2Forward.selectedHead == fork2Reverse.selectedHead);

    std::set<std::string> fork2Ids;
    for (const auto& h : fork2Forward.activeHeads) {
        fork2Ids.insert(h.headId);
    }
    CHECK(fork2Ids == std::set<std::string>{"hA", "hB"});

    // 3-way concurrent fork from h0.
    const SeriesHead hC{
        .headId = "hC",
        .seriesId = sid,
        .parents = {"h0"},
        .lamport = 3,
        .writerId = "writer-c",
        .contentHash = "hash-c",
    };
    const auto fork3 = resolveSeriesHeads(collab, {h0, hA, hB, hC});
    CHECK(fork3.isForked);
    REQUIRE(fork3.activeHeads.size() == 3);
    std::set<std::string> fork3Ids;
    for (const auto& h : fork3.activeHeads) {
        fork3Ids.insert(h.headId);
    }
    CHECK(fork3Ids == std::set<std::string>{"hA", "hB", "hC"});

    // Merge commit referencing both hA and hB resolves the 2-way fork cleanly.
    const SeriesHead hMergeAB{
        .headId = "hMergeAB",
        .seriesId = sid,
        .parents = {"hA", "hB"},
        .lamport = 4,
        .writerId = "writer-a",
        .contentHash = "hash-merge-ab",
    };
    const auto merged2 = resolveSeriesHeads(collab, {h0, hA, hB, hMergeAB});
    CHECK_FALSE(merged2.isForked);
    REQUIRE(merged2.activeHeads.size() == 1);
    CHECK(merged2.activeHeads.front().headId == "hMergeAB");
    REQUIRE(merged2.selectedHead.has_value());
    CHECK(merged2.selectedHead->headId == "hMergeAB");

    // Partial merge in 3-way fork leaves hMergeAB and hC active until a final merge covers both.
    const auto partialMerge3 = resolveSeriesHeads(collab, {h0, hA, hB, hC, hMergeAB});
    CHECK(partialMerge3.isForked);
    REQUIRE(partialMerge3.activeHeads.size() == 2);

    const SeriesHead hMergeAll{
        .headId = "hMergeAll",
        .seriesId = sid,
        .parents = {"hMergeAB", "hC"},
        .lamport = 5,
        .writerId = "writer-c",
        .contentHash = "hash-merge-all",
    };
    const auto resolved3 = resolveSeriesHeads(collab, {h0, hA, hB, hC, hMergeAB, hMergeAll});
    CHECK_FALSE(resolved3.isForked);
    REQUIRE(resolved3.activeHeads.size() == 1);
    CHECK(resolved3.activeHeads.front().headId == "hMergeAll");
}

TEST_CASE("resolveSeriesHeads applies deterministic LWW tie-breaking in Personal rings",
          "[p2p][portable_series][lww]") {
    const auto personal = RingPolicy::forKind(RingKind::Personal);
    const std::string sid = "series:ffeeddcc";

    const SeriesHead base{
        .headId = "base",
        .seriesId = sid,
        .parents = {},
        .lamport = 1,
        .writerId = "node-a",
        .contentHash = "0000",
    };

    // 1. Higher lamport wins.
    const SeriesHead lowerLamport{
        .headId = "h-low",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 5,
        .writerId = "node-z",
        .contentHash = "ffff",
    };
    const SeriesHead higherLamport{
        .headId = "h-high",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 6,
        .writerId = "node-a",
        .contentHash = "0001",
    };
    const auto byLamport1 = resolveSeriesHeads(personal, {base, lowerLamport, higherLamport});
    const auto byLamport2 = resolveSeriesHeads(personal, {higherLamport, lowerLamport, base});
    CHECK_FALSE(byLamport1.isForked);
    REQUIRE(byLamport1.activeHeads.size() == 1);
    CHECK(byLamport1.selectedHead->headId == "h-high");
    CHECK(byLamport1.activeHeads == byLamport2.activeHeads);

    // 2. Equal lamport -> higher writerId wins deterministically.
    const SeriesHead writerA{
        .headId = "h-wa",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 10,
        .writerId = "node-a",
        .contentHash = "ffff",
    };
    const SeriesHead writerB{
        .headId = "h-wb",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 10,
        .writerId = "node-b",
        .contentHash = "0001",
    };
    const auto byWriter1 = resolveSeriesHeads(personal, {base, writerA, writerB});
    const auto byWriter2 = resolveSeriesHeads(personal, {writerB, base, writerA});
    CHECK_FALSE(byWriter1.isForked);
    REQUIRE(byWriter1.activeHeads.size() == 1);
    CHECK(byWriter1.selectedHead->headId == "h-wb");
    CHECK(byWriter1.activeHeads == byWriter2.activeHeads);

    // 3. Equal lamport and writerId -> higher contentHash wins deterministically.
    const SeriesHead hashLow{
        .headId = "h-hl",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 10,
        .writerId = "node-a",
        .contentHash = "1111",
    };
    const SeriesHead hashHigh{
        .headId = "h-hh",
        .seriesId = sid,
        .parents = {"base"},
        .lamport = 10,
        .writerId = "node-a",
        .contentHash = "9999",
    };
    const auto byHash1 = resolveSeriesHeads(personal, {base, hashLow, hashHigh});
    const auto byHash2 = resolveSeriesHeads(personal, {hashHigh, hashLow, base});
    CHECK_FALSE(byHash1.isForked);
    REQUIRE(byHash1.activeHeads.size() == 1);
    CHECK(byHash1.selectedHead->headId == "h-hh");
    CHECK(byHash1.activeHeads == byHash2.activeHeads);
}

TEST_CASE("P2pManager delegates multi-corpus routing and tombstone policy to MultiCorpusRouter",
          "[p2p][multi_corpus_router][p2p_manager]") {
    yams::test::TempDirGuard tmp("yams-p2p-mc-");
    auto keyRes = memory_sync::generateWriterKeyPair();
    REQUIRE(keyRes.has_value());
    const auto& kp = keyRes.value();

    const std::string nodeId = "hub-mc-node";
    const std::string corpusId = "corpus-personal";
    constexpr std::uint64_t epoch = 1;

    memory_sync::WriterAuthConfig authCfg;
    authCfg.required = true;
    authCfg.localWriterId = nodeId;
    authCfg.localKeyId = nodeId + "-v1";
    authCfg.localPrivateKeyPem = kp.privateKeyPem;
    authCfg.trustedKeys.push_back(
        memory_sync::TrustedWriterKey{nodeId, nodeId + "-v1", kp.publicKeyPem, false});
    auto authRes = memory_sync::WriterAuthenticator::create(std::move(authCfg), corpusId, epoch);
    REQUIRE(authRes.has_value());

    storage::BackendConfig backendCfg;
    backendCfg.type = "filesystem";
    backendCfg.localPath = tmp.path() / "op_store";
    auto fsBackend = std::make_unique<storage::FilesystemBackend>();
    REQUIRE(fsBackend->initialize(backendCfg).has_value());

    memory_sync::MemorySyncConfig syncCfg(nodeId, 5000, corpusId, epoch, {}, false, authRes.value(),
                                          corpusId + ":1");
    syncCfg.exclusiveBackend = true;
    memory_sync::MemorySyncService syncService(std::move(fsBackend), std::move(syncCfg), {}, false);
    REQUIRE(syncService.syncFully().has_value());

    // 1. Legacy single-corpus mode (null router): dispatches all and propagates tombstones.
    {
        P2pManagerOptions legacyOpts;
        legacyOpts.nodeId = nodeId;
        legacyOpts.corpusId = corpusId;
        legacyOpts.corpusEpoch = epoch;
        legacyOpts.privateKeyPem = kp.privateKeyPem;
        legacyOpts.databasePath = tmp.path() / "legacy_peers.db";
        legacyOpts.roleMode = P2pRoleMode::ClientOnly;

        auto mgrRes = P2pManager::create(std::move(legacyOpts), syncService);
        REQUIRE(mgrRes.has_value());
        auto& mgr = *mgrRes.value();

        auto disp = mgr.routeInboundEnvelope(InboundSyncEnvelope{
            .corpusId = "any-corpus",
            .senderNodeId = "any-peer",
            .kind = SyncFrameKind::Write,
            .payload = "legacy-payload",
        });
        REQUIRE(disp.has_value());
        CHECK(disp.value() == RouteDisposition::Dispatched);
        CHECK(mgr.shouldPropagateTombstone("any-corpus"));
    }

    // 2. Multi-corpus mode with attached MultiCorpusRouter.
    auto router = std::make_shared<MultiCorpusRouter>();
    std::vector<std::string> personalDispatched;
    std::vector<std::string> sharedDispatched;
    std::vector<std::string> collabDispatched;

    REQUIRE(router
                ->registerCorpus("corpus-personal", RingPolicy::forKind(RingKind::Personal),
                                 [&](const InboundSyncEnvelope& env) -> Result<void> {
                                     personalDispatched.push_back(env.payload);
                                     return {};
                                 })
                .has_value());
    REQUIRE(router
                ->registerCorpus("corpus-shared", RingPolicy::forKind(RingKind::Shared),
                                 [&](const InboundSyncEnvelope& env) -> Result<void> {
                                     sharedDispatched.push_back(env.payload);
                                     return {};
                                 })
                .has_value());
    REQUIRE(router
                ->registerCorpus("corpus-collab", RingPolicy::forKind(RingKind::Collaborative),
                                 [&](const InboundSyncEnvelope& env) -> Result<void> {
                                     collabDispatched.push_back(env.payload);
                                     return {};
                                 })
                .has_value());

    REQUIRE(router->setPeerRole("corpus-personal", "writer-1", PeerCorpusRole::Writer).has_value());
    REQUIRE(router->setPeerRole("corpus-personal", "reader-1", PeerCorpusRole::Reader).has_value());
    REQUIRE(router->setPeerRole("corpus-shared", "owner-1", PeerCorpusRole::Owner).has_value());
    REQUIRE(router->setPeerRole("corpus-shared", "writer-1", PeerCorpusRole::Writer).has_value());
    REQUIRE(router->setPeerRole("corpus-shared", "reader-1", PeerCorpusRole::Reader).has_value());
    REQUIRE(router->setPeerRole("corpus-collab", "writer-1", PeerCorpusRole::Writer).has_value());
    REQUIRE(router->setPeerRole("corpus-collab", "reader-1", PeerCorpusRole::Reader).has_value());

    P2pManagerOptions mcOpts;
    mcOpts.nodeId = nodeId;
    mcOpts.corpusId = corpusId;
    mcOpts.corpusEpoch = epoch;
    mcOpts.privateKeyPem = kp.privateKeyPem;
    mcOpts.databasePath = tmp.path() / "mc_peers.db";
    mcOpts.roleMode = P2pRoleMode::ClientOnly;
    mcOpts.multiCorpusRouter = router;

    auto mcMgrRes = P2pManager::create(std::move(mcOpts), syncService);
    REQUIRE(mcMgrRes.has_value());
    auto& mcMgr = *mcMgrRes.value();

    // Authorized writes dispatch to each respective corpus handler.
    auto pWrite = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-personal",
        .senderNodeId = "writer-1",
        .kind = SyncFrameKind::Write,
        .payload = "p-1",
    });
    REQUIRE(pWrite.has_value());
    CHECK(pWrite.value() == RouteDisposition::Dispatched);

    auto sWrite = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-shared",
        .senderNodeId = "owner-1",
        .kind = SyncFrameKind::Write,
        .payload = "s-1",
    });
    REQUIRE(sWrite.has_value());
    CHECK(sWrite.value() == RouteDisposition::Dispatched);

    auto cWrite = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-collab",
        .senderNodeId = "writer-1",
        .kind = SyncFrameKind::Write,
        .payload = "c-1",
    });
    REQUIRE(cWrite.has_value());
    CHECK(cWrite.value() == RouteDisposition::Dispatched);

    CHECK(personalDispatched == std::vector<std::string>{"p-1"});
    CHECK(sharedDispatched == std::vector<std::string>{"s-1"});
    CHECK(collabDispatched == std::vector<std::string>{"c-1"});

    // Reader writes are rejected across all three rings; non-owner writes rejected on Shared.
    for (const char* cid : {"corpus-personal", "corpus-shared", "corpus-collab"}) {
        auto rejected = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
            .corpusId = cid,
            .senderNodeId = "reader-1",
            .kind = SyncFrameKind::Write,
            .payload = "blocked",
        });
        REQUIRE_FALSE(rejected.has_value());
        CHECK(rejected.error().code == ErrorCode::PermissionDenied);
    }
    auto nonOwnerShared = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-shared",
        .senderNodeId = "writer-1",
        .kind = SyncFrameKind::Write,
        .payload = "blocked-non-owner",
    });
    REQUIRE_FALSE(nonOwnerShared.has_value());
    CHECK(nonOwnerShared.error().code == ErrorCode::PermissionDenied);

    // Remote tombstones propagate on Personal, but are dropped on Shared and Collaborative.
    auto pTomb = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-personal",
        .senderNodeId = "writer-1",
        .kind = SyncFrameKind::Tombstone,
        .payload = "p-tomb",
    });
    REQUIRE(pTomb.has_value());
    CHECK(pTomb.value() == RouteDisposition::Dispatched);
    CHECK(personalDispatched.size() == 2U);

    auto sTomb = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-shared",
        .senderNodeId = "owner-1",
        .kind = SyncFrameKind::Tombstone,
        .payload = "s-tomb",
    });
    REQUIRE(sTomb.has_value());
    CHECK(sTomb.value() == RouteDisposition::DroppedLocalTombstone);
    CHECK(sharedDispatched.size() == 1U);

    auto cTomb = mcMgr.routeInboundEnvelope(InboundSyncEnvelope{
        .corpusId = "corpus-collab",
        .senderNodeId = "writer-1",
        .kind = SyncFrameKind::Tombstone,
        .payload = "c-tomb",
    });
    REQUIRE(cTomb.has_value());
    CHECK(cTomb.value() == RouteDisposition::DroppedLocalTombstone);
    CHECK(collabDispatched.size() == 1U);

    // Outbound tombstone propagation policy matches per-ring semantics (and fails closed on
    // unknown).
    CHECK(mcMgr.shouldPropagateTombstone("corpus-personal"));
    CHECK_FALSE(mcMgr.shouldPropagateTombstone("corpus-shared"));
    CHECK_FALSE(mcMgr.shouldPropagateTombstone("corpus-collab"));
    CHECK_FALSE(mcMgr.shouldPropagateTombstone("corpus-unknown"));
}

} // namespace yams::daemon::p2p
