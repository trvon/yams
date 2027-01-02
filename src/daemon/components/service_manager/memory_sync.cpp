#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/profiling.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>

#include "p2p_protected_file.h"

#include <array>
#include <optional>
#include <span>
#include <system_error>

#include <nlohmann/json.hpp>
#include <openssl/rand.h>

#ifdef _WIN32
#include <io.h>
#include <windows.h>
#define getpid _getpid
#else
#include <unistd.h>
#endif

#include <yams/crypto/hasher.h>
#include <yams/daemon/components/DatabaseManager.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/daemon/p2p/peer_registry.h>
#include <yams/memory_sync/content_blob_sync.h>
#include <yams/memory_sync/memory_sync_config.h>
#include <yams/memory_sync/records.h>
#include <yams/memory_sync/task_record.h>
#include <yams/metadata/metadata_sync_adapter.h>
#include <yams/metadata/topology_sync_adapter.h>
#include <yams/storage/storage_runtime_resolver.h>
#include <yams/vector/vector_database.h>
#include <yams/vector/vector_sync_adapter.h>

namespace yams::daemon {

struct ServiceManager::SettledMemorySyncApplyInputs {
    memory_sync::MemorySyncService::AdapterInputs value;
};

namespace {

/// A document whose blob cannot be replicated because its stored content is
/// unrecoverable (corrupt object manifest, digest mismatch, malformed stored
/// bytes) is skipped permanently: retrying the same bytes cannot succeed. Any
/// other failure (backend unreachable, resource limits, cancellation, identity
/// misconfiguration) propagates so the document is retried on a later cycle.
bool isUnrecoverableBlobFailure(yams::ErrorCode code) {
    return code == yams::ErrorCode::ManifestInvalid || code == yams::ErrorCode::HashMismatch ||
           code == yams::ErrorCode::InvalidData;
}

yams::Result<std::string> ensureAuthenticatedDirectStore(const std::filesystem::path& dataDir,
                                                         std::string_view corpusId,
                                                         std::uint64_t corpusEpoch) {
    const auto p2pDirectory = dataDir / "p2p";
    const auto operationStore = p2pDirectory / "op-store";
    const auto marker = p2pDirectory / "authenticated-store-v1.json";
    std::error_code error;
    if (std::filesystem::exists(marker, error)) {
        if (error) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot inspect direct P2P authentication marker: " +
                                   error.message()};
        }
        auto encoded = service_manager_detail::readProtectedP2pPrivateKey(marker);
        if (!encoded) {
            return encoded.error();
        }
        try {
            const auto parsed = nlohmann::json::parse(encoded.value());
            const auto storeGeneration = parsed.at("store_generation").get<std::string>();
            const bool validGeneration =
                storeGeneration.size() == 64 &&
                std::ranges::all_of(storeGeneration, [](unsigned char ch) {
                    return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f');
                });
            if (parsed.at("schema_version").get<std::uint32_t>() != 1 ||
                parsed.at("corpus_id").get<std::string>() != corpusId ||
                parsed.at("corpus_epoch").get<std::uint64_t>() != corpusEpoch || !validGeneration) {
                return yams::Error{
                    yams::ErrorCode::InvalidState,
                    "direct P2P operation store authentication marker does not match corpus "
                    "identity"};
            }
            return storeGeneration;
        } catch (const std::exception&) {
            return yams::Error{yams::ErrorCode::DataCorruption,
                               "direct P2P operation store authentication marker is malformed"};
        }
    }
    if (error) {
        return yams::Error{yams::ErrorCode::IOError,
                           "cannot inspect direct P2P authentication marker: " + error.message()};
    }

    if (std::filesystem::exists(operationStore, error)) {
        if (error) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot inspect direct P2P operation store: " + error.message()};
        }
        const auto operationStoreStatus = std::filesystem::symlink_status(operationStore, error);
        if (error || !std::filesystem::is_directory(operationStoreStatus)) {
            return yams::Error{yams::ErrorCode::InvalidState,
                               "direct P2P operation store is not a trusted directory"};
        }
        std::filesystem::recursive_directory_iterator entry(operationStore, error);
        const std::filesystem::recursive_directory_iterator end;
        for (; !error && entry != end; entry.increment(error)) {
            const auto status = entry->symlink_status(error);
            if (error || !std::filesystem::is_directory(status)) {
                return yams::Error{
                    yams::ErrorCode::InvalidState,
                    "direct P2P operation store has unsigned or provenance-unknown history; "
                    "preserve it for audit, advance corpus_epoch, and bootstrap a fresh store"};
            }
        }
        if (error) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot scan direct P2P operation store: " + error.message()};
        }
    } else if (error) {
        return yams::Error{yams::ErrorCode::IOError,
                           "cannot inspect direct P2P operation store: " + error.message()};
    }

    std::filesystem::create_directories(p2pDirectory, error);
    if (error) {
        return yams::Error{yams::ErrorCode::IOError,
                           "cannot create direct P2P state directory: " + error.message()};
    }
    std::array<unsigned char, 32> generationBytes{};
    if (RAND_bytes(generationBytes.data(), static_cast<int>(generationBytes.size())) != 1) {
        return yams::Error{yams::ErrorCode::InternalError,
                           "cannot generate direct P2P store identity"};
    }
    static constexpr char kHex[] = "0123456789abcdef";
    std::string storeGeneration;
    storeGeneration.reserve(generationBytes.size() * 2);
    for (const auto byte : generationBytes) {
        storeGeneration.push_back(kHex[byte >> 4]);
        storeGeneration.push_back(kHex[byte & 0x0f]);
    }
    const nlohmann::json content{{"schema_version", 1},
                                 {"corpus_id", corpusId},
                                 {"corpus_epoch", corpusEpoch},
                                 {"store_generation", storeGeneration}};
    const auto temporary = marker.string() + ".tmp-" + std::to_string(::getpid());
    if (auto written =
            service_manager_detail::writeExclusiveP2pPrivateKey(temporary, content.dump());
        !written) {
        return written.error();
    }
    std::filesystem::rename(temporary, marker, error);
    if (error) {
        std::filesystem::remove(temporary, error);
        return yams::Error{yams::ErrorCode::WriteError,
                           "cannot install direct P2P authentication marker"};
    }
    return storeGeneration;
}

} // namespace

using yams::Error;
using yams::ErrorCode;
using yams::Result;

Result<void> ServiceManager::publishMemorySync(const std::string& key, const std::string& value) {
    YAMS_ZONE_SCOPED_N("memory_sync.publish_key");
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    auto namespacedKey = memory_sync::userLogicalKey(key);
    if (!namespacedKey) {
        return namespacedKey.error();
    }
    if (key.starts_with(memory_sync::kTaskRecordPrefix)) {
        const auto hash = crypto::SHA256Hasher::hash(std::as_bytes(std::span(value)));
        if (auto valid = memory_sync::validateTaskRecordPublication(key, value, hash); !valid) {
            return valid.error();
        }
    }
    std::vector<std::byte> bytes;
    bytes.reserve(value.size());
    for (const unsigned char byte : value) {
        bytes.push_back(static_cast<std::byte>(byte));
    }
    return sync->publish(namespacedKey.value(), bytes);
}

Result<void> ServiceManager::deleteMemorySync(const std::string& key) {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    auto namespacedKey = memory_sync::userLogicalKey(key);
    if (!namespacedKey) {
        return namespacedKey.error();
    }
    return sync->erase(namespacedKey.value(), key);
}

Result<std::string> ServiceManager::readMemorySyncCached(const std::string& key) const {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    auto namespacedKey = memory_sync::userLogicalKey(key);
    if (!namespacedKey) {
        return namespacedKey.error();
    }
    auto value = sync->readCached(namespacedKey.value());
    if (!value) {
        return value.error();
    }
    const auto& bytes = value.value();
    std::string text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    if (key.starts_with(memory_sync::kTaskRecordPrefix)) {
        const auto hash = crypto::SHA256Hasher::hash(std::span<const std::byte>(bytes));
        if (auto valid = memory_sync::validateTaskRecordPublication(key, text, hash); !valid) {
            return Error{ErrorCode::InvalidData, valid.error().message};
        }
    }
    return text;
}

Result<std::string> ServiceManager::readMemorySyncCommitted(const std::string& key) const {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    auto namespacedKey = memory_sync::userLogicalKey(key);
    if (!namespacedKey) {
        return namespacedKey.error();
    }
    auto& governor = ResourceGovernor::instance();
    if (governor.hostPressureElevated() || !governor.canAdmitWork()) {
        return Error{ErrorCode::ResourceBusy, "memory sync read deferred by local pressure"};
    }
    // This is an explicit disk read, not a cache miss followed by reconciliation.
    // The loop validates the current committed winner/quarantine and exact blob digest.
    auto value = sync->readCommitted(namespacedKey.value());
    if (!value) {
        return value.error();
    }
    const auto& bytes = value.value();
    std::string text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    if (key.starts_with(memory_sync::kTaskRecordPrefix)) {
        const auto hash = crypto::SHA256Hasher::hash(std::span<const std::byte>(bytes));
        if (auto valid = memory_sync::validateTaskRecordPublication(key, text, hash); !valid) {
            return Error{ErrorCode::InvalidData, valid.error().message};
        }
    }
    return text;
}

Result<ServiceManager::MemorySyncStatus> ServiceManager::getMemorySyncStatus() const {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    std::uint64_t peerCount = 0;
    p2p::P2pInboundStats inbound;
    p2p::P2pOutboundStats outbound;
    if (const auto p2p = p2pManagerSnapshot()) {
        inbound = p2p->inboundStats();
        outbound = p2p->outboundStats();
        auto peers = p2p->peers();
        if (peers) {
            peerCount = peers.value().size();
        } else {
            // A transient peer-registry read failure must not fail the whole status IPC; degrade
            // to peerCount=0 so the daemon stays observable while the registry recovers.
            spdlog::warn("[ServiceManager] p2p peer registry read failed for status: {}",
                         peers.error().message);
        }
    }
    const auto nowMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count());
    const auto ageMs = [nowMs](std::uint64_t unixMs) -> std::uint64_t {
        return unixMs > 0 && nowMs > unixMs ? nowMs - unixMs : 0;
    };
    const auto lastFailureAgeMs = ageMs(inbound.lastFailureUnixMs);
    auto syncFailure = sync->lastSyncFailure();
    const std::uint64_t syncFailureAgeMs =
        syncFailure.lastError.empty()
            ? 0
            : static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                             std::chrono::steady_clock::now() - syncFailure.lastAt)
                                             .count());
    const auto activeEpoch = activeMemorySyncEpoch_.load(std::memory_order_acquire);
    return MemorySyncStatus{
        sync->started(),
        sync->mergedRecordCount(),
        sync->quarantinedRecordCount(),
        sync->authFailureCount(),
        sync->successfulSyncCycles(),
        sync->failedSyncCycles(),
        sync->lastSuccessfulSyncAgeMs(),
        config_.memorySync.transport == "direct" ? "direct" : config_.memorySync.backend,
        config_.memorySync.nodeId,
        config_.memorySync.corpusId,
        activeEpoch != 0 ? activeEpoch : config_.memorySync.corpusEpoch,
        config_.memorySync.mode,
        config_.memorySync.transport == "direct"
            ? (config_.memorySync.allowFirstContact ? "mutual-tls-legacy-tofu"
                                                    : "mutual-tls-operator-pinned")
            : (config_.memorySync.writerAuthRequired ? "authenticated-writers" : "backend-acl"),
        peerCount,
        inbound.sessions,
        inbound.failures,
        inbound.lastFailureStage,
        inbound.lastFailure,
        lastFailureAgeMs,
        memorySyncApplyHealth_.snapshot(std::chrono::steady_clock::now()),
        sync->replicationState().quarantinedWriters.size(),
        outbound.sessions,
        outbound.failures,
        std::move(outbound.lastFailure),
        ageMs(outbound.lastFailureUnixMs),
        std::move(syncFailure.lastError),
        syncFailureAgeMs};
}

Result<void> ServiceManager::stageMemorySyncDocumentDelete(std::string_view contentHash,
                                                           bool retainContent) {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return {};
    }
    if (!memory_sync::isSha256Digest(contentHash)) {
        return Error{ErrorCode::InvalidArgument,
                     "metadata deletion requires a SHA-256 content hash"};
    }
    auto repository = getMetadataRepo();
    if (!repository) {
        return Error{ErrorCode::InvalidState,
                     "metadata repository is unavailable for replicated deletion"};
    }
    auto document = repository->getDocumentByHash(std::string(contentHash));
    if (!document) {
        return document.error();
    }
    if (retainContent && !document.value()) {
        return Error{ErrorCode::InvalidArgument, "retaining content requires an existing document"};
    }
    const std::string documentKey =
        std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::Document)) + "/" +
        std::string(contentHash);
    const std::string blobKey =
        std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::ContentBlob)) + "/" +
        std::string(contentHash);
    auto probe = memory_sync::EraseReadinessProbe::MetadataAbsent;
    if (!document.value()) {
        auto contentStore = getContentStore();
        if (!contentStore) {
            return Error{ErrorCode::InvalidState,
                         "content store is unavailable for replicated deletion"};
        }
        auto exists = contentStore->exists(std::string(contentHash));
        if (!exists) {
            return exists.error();
        }
        if (!exists.value()) {
            return Error{ErrorCode::NotFound,
                         "cannot stage replicated deletion for absent content"};
        }
        probe = memory_sync::EraseReadinessProbe::ContentAbsent;
    }
    if (retainContent) {
        const std::array requests{
            memory_sync::EraseStageRequest{documentKey, std::string(contentHash),
                                           memory_sync::EraseReadinessProbe::MetadataAbsent}};
        return sync->stageErases(requests);
    }

    // Content bytes are independently addressable by hash, so standard deletion requires two
    // durable intents. Reserve both bounded outbox slots before exposing either to the drainer.
    const std::array requests{
        memory_sync::EraseStageRequest{blobKey, std::string(contentHash),
                                       memory_sync::EraseReadinessProbe::ContentAbsent},
        memory_sync::EraseStageRequest{documentKey, std::string(contentHash), probe}};
    return sync->stageErases(requests);
}

Result<void> ServiceManager::publishMemorySyncDocumentDelete(std::string_view contentHash,
                                                             bool retainContent) {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return {};
    }
    std::lock_guard<std::mutex> deleteLock(memorySyncDeleteOutboxMutex_);
    notifyMemorySyncDeleteOutboxStage("delete_publish_locked");
    const std::string documentKey =
        std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::Document)) + "/" +
        std::string(contentHash);
    const std::string blobKey =
        std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::ContentBlob)) + "/" +
        std::string(contentHash);
    auto intents = sync->pendingErases();
    if (!intents) {
        return intents.error();
    }

    bool found = false;
    const std::vector<std::string> keys = retainContent
                                              ? std::vector<std::string>{documentKey}
                                              : std::vector<std::string>{blobKey, documentKey};
    for (const auto& key : keys) {
        const auto intent = std::ranges::find_if(
            intents.value(), [&](const auto& candidate) { return candidate.logicalKey == key; });
        if (intent == intents.value().end()) {
            continue;
        }
        found = true;
        const auto probe = intent->readinessProbe;
        if (auto published = sync->publishStagedErase(
                key, [this, contentHash = std::string(contentHash),
                      probe] { return memorySyncDeleteLocallyAbsent(contentHash, probe); });
            !published) {
            if (published.error().code == ErrorCode::NotFound) {
                auto refreshed = sync->pendingErases();
                if (!refreshed) {
                    return refreshed.error();
                }
                const bool stillPending =
                    std::ranges::any_of(refreshed.value(), [&](const auto& candidate) {
                        return candidate.logicalKey == key;
                    });
                if (!stillPending && sync->hasCommittedTombstone(key)) {
                    continue;
                }
            }
            return published.error();
        }
    }
    if (!found) {
        if (sync->hasCommittedTombstone(documentKey) &&
            (retainContent || sync->hasCommittedTombstone(blobKey))) {
            return {};
        }
        return Error{ErrorCode::NotFound, "replicated deletion was not durably staged"};
    }
    return {};
}

void ServiceManager::notifyMemorySyncEmbeddingsCommitted(
    const std::vector<std::string>& documentHashes) {
    // Runs on the embedding worker, so it only queues: the backfill publishes on the sync
    // cycle, which owns the memory-sync service's lifetime and the outbound budget.
    if (!config_.memorySync.enabled || documentHashes.empty()) {
        return;
    }
    std::size_t dropped = 0;
    {
        std::lock_guard<std::mutex> lock(memorySyncCommittedVectorsMutex_);
        for (const auto& hash : documentHashes) {
            if (memorySyncCommittedVectorDocumentSet_.contains(hash)) {
                continue;
            }
            if (memorySyncCommittedVectorDocuments_.size() >=
                kMemorySyncCommittedVectorDocumentsCap) {
                ++dropped;
                continue;
            }
            memorySyncCommittedVectorDocumentSet_.insert(hash);
            memorySyncCommittedVectorDocuments_.push_back(hash);
        }
    }
    if (dropped > 0) {
        spdlog::debug("[ServiceManager] memory_sync committed-vector queue full; {} document(s) "
                      "left to the vector sweep",
                      dropped);
    }
}

std::optional<std::string> ServiceManager::takeMemorySyncCommittedVectorDocument() {
    std::lock_guard<std::mutex> lock(memorySyncCommittedVectorsMutex_);
    if (memorySyncCommittedVectorDocuments_.empty()) {
        return std::nullopt;
    }
    auto hash = std::move(memorySyncCommittedVectorDocuments_.front());
    memorySyncCommittedVectorDocuments_.pop_front();
    memorySyncCommittedVectorDocumentSet_.erase(hash);
    return hash;
}

Result<memory_sync::ApplyStagePass> ServiceManager::applyMemorySyncContentBlobs() {
    YAMS_ZONE_SCOPED_N("memory_sync.apply_blobs");
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "memory sync service is not enabled"};
    }
    auto contentStore = getContentStore();
    if (!contentStore) {
        return Error{ErrorCode::InvalidState, "content store is not available"};
    }

    // The adapter attempts every blob, so a corrupt blob neither starves the blobs after it nor
    // hides the blobs this scan deferred: both outcomes are recorded.
    memory_sync::ContentBlobSyncAdapter adapter{*contentStore, *sync};
    auto pass = adapter.applyCommitted();
    if (!pass) {
        return pass.error();
    }
    memory_sync::ApplyStagePass out;
    out.deferredKeys = std::move(pass.value().deferredKeys);
    if (pass.value().failure) {
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        out.failure = pass.value().failure->message;
    }
    return out;
}

void ServiceManager::notifyMemorySyncStage(std::string_view stage) noexcept {
    std::function<void(std::string_view)> observer;
    {
        std::lock_guard<std::mutex> lock(memorySyncStageObserverMutex_);
        observer = memorySyncStageObserver_;
    }
    if (!observer) {
        return;
    }
    try {
        observer(stage);
    } catch (...) {
        spdlog::warn("[ServiceManager] memory_sync stage observer threw at {}", stage);
    }
}

void ServiceManager::notifyMemorySyncDeleteOutboxStage(std::string_view stage) noexcept {
    std::function<void(std::string_view)> observer;
    {
        std::lock_guard<std::mutex> lock(memorySyncDeleteOutboxObserverMutex_);
        observer = memorySyncDeleteOutboxObserver_;
    }
    if (!observer) {
        return;
    }
    try {
        observer(stage);
    } catch (...) {
        spdlog::warn("[ServiceManager] memory_sync delete outbox observer threw at {}", stage);
    }
}

Result<bool>
ServiceManager::memorySyncDeleteLocallyAbsent(std::string_view contentHash,
                                              memory_sync::EraseReadinessProbe probe) const {
    if (probe == memory_sync::EraseReadinessProbe::MetadataAbsent) {
        auto repository = getMetadataRepo();
        if (!repository) {
            return Error{ErrorCode::InvalidState, "metadata repository is unavailable"};
        }
        auto document = repository->getDocumentByHash(std::string(contentHash));
        if (!document) {
            return document.error();
        }
        return !document.value().has_value();
    }
    if (probe == memory_sync::EraseReadinessProbe::ContentAbsent) {
        auto contentStore = getContentStore();
        if (!contentStore) {
            return Error{ErrorCode::InvalidState, "content store is unavailable"};
        }
        auto exists = contentStore->exists(std::string(contentHash));
        if (!exists) {
            return exists.error();
        }
        return !exists.value();
    }
    return Error{ErrorCode::InvalidArgument,
                 "document delete outbox requires a typed absence probe"};
}

bool ServiceManager::drainMemorySyncDocumentDeleteOutbox() noexcept {
    YAMS_ZONE_SCOPED_N("memory_sync.drain_deletes");
    try {
        const auto sync = memorySyncSnapshot();
        if (!sync) {
            return false;
        }
        notifyMemorySyncDeleteOutboxStage("delete_drain_waiting");
        std::lock_guard<std::mutex> deleteLock(memorySyncDeleteOutboxMutex_);
        auto intents = sync->pendingErases();
        if (!intents) {
            spdlog::warn("[ServiceManager] memory_sync delete outbox scan failed: {}",
                         intents.error().message);
            return true;
        }
        const std::string documentPrefix =
            std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::Document)) + "/";
        const std::string blobPrefix =
            std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::ContentBlob)) + "/";
        auto pending = std::move(intents.value());
        YAMS_PLOT("memory_sync.pending_erases", static_cast<int64_t>(pending.size()));
        std::ranges::sort(pending, [](const auto& lhs, const auto& rhs) {
            const auto lhsCounter =
                lhs.prepared ? lhs.preparedCounter : std::numeric_limits<std::uint64_t>::max();
            const auto rhsCounter =
                rhs.prepared ? rhs.preparedCounter : std::numeric_limits<std::uint64_t>::max();
            return std::tuple{lhsCounter, lhs.logicalKey} < std::tuple{rhsCounter, rhs.logicalKey};
        });
        const auto validDocumentIntent = [&](const auto& intent) {
            return intent.logicalKey == documentPrefix + intent.tombstonePayload;
        };
        const auto validBlobIntent = [&](const auto& intent) {
            return intent.logicalKey == blobPrefix + intent.tombstonePayload;
        };

        bool eligible = false;
        for (const auto& intent : pending) {
            if (!memory_sync::isSha256Digest(intent.tombstonePayload) ||
                (!validDocumentIntent(intent) && !validBlobIntent(intent))) {
                continue;
            }
            auto absent =
                memorySyncDeleteLocallyAbsent(intent.tombstonePayload, intent.readinessProbe);
            if (!absent) {
                spdlog::warn("[ServiceManager] memory_sync delete outbox probe failed: {}",
                             absent.error().message);
                return true;
            }
            if (!absent.value()) {
                if (intent.ready) {
                    eligible = true;
                    if (auto cancelled = sync->cancelStagedErase(intent.logicalKey); !cancelled) {
                        spdlog::warn("[ServiceManager] stale delete outbox cancellation failed: {}",
                                     cancelled.error().message);
                    }
                }
                continue;
            }
            eligible = true;
            if (auto published = sync->publishStagedErase(
                    intent.logicalKey,
                    [this, contentHash = intent.tombstonePayload, probe = intent.readinessProbe] {
                        return memorySyncDeleteLocallyAbsent(contentHash, probe);
                    });
                !published) {
                spdlog::warn("[ServiceManager] memory_sync delete outbox retry failed: {}",
                             published.error().message);
            }
        }
        return eligible;
    } catch (const std::exception& error) {
        spdlog::warn("[ServiceManager] memory_sync delete outbox threw: {}", error.what());
        return true;
    } catch (...) {
        spdlog::warn("[ServiceManager] memory_sync delete outbox threw (unknown)");
        return true;
    }
}

// Only allocation or mutex failures can escape; terminating on those is intended.
// NOLINTNEXTLINE(bugprone-exception-escape)
void ServiceManager::applyMemorySyncWinners() noexcept {
    YAMS_ZONE_SCOPED_N("memory_sync.cycle");
    memorySyncApplyAttempts_.fetch_add(1, std::memory_order_acq_rel);
    std::lock_guard<std::mutex> applyLock(memorySyncApplyMutex_);
    const auto sync = memorySyncSnapshot();
    if (!sync || sync->stopRequested()) {
        return;
    }
    // A pre-delete intent can survive a crash between local deletion and tombstone publication.
    // Promote it only after local metadata is absent, then skip this stale callback snapshot.
    if (drainMemorySyncDocumentDeleteOutbox()) {
        // Counted so a delete outbox that keeps preempting cycles cannot silently starve the
        // outbound publish.
        memorySyncApplyHealth_.recordPublishSkipped();
        return;
    }
    try {
        // Log quarantine reasons after each cycle (the sync lock is free here, so this never
        // blocks the IPC status path).
        for (const auto& [key, reason] : sync->quarantinedReasons()) {
            spdlog::debug("[memory_sync] quarantined {}: {}", key, reason);
        }
    } catch (...) {
        spdlog::debug("[memory_sync] quarantine reason logging skipped");
    }
    const auto publishBackfillIfDue = [this, sync] {
        if (sync->stopRequested()) {
            return;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= nextMemorySyncBackfill_) {
            nextMemorySyncBackfill_ = now + std::chrono::seconds{5};
            publishMemorySyncBackfill();
        }
    };
    // Re-applying unchanged winners re-reads and re-verifies every record. When no peer's input
    // changed since the last settled pass, and the local graph has not changed since a pass that
    // deferred topology records, skip the inbound stages until the next full pass. Unknown inputs
    // (an unnamed winner view, admission pressure) never skip.
    const auto kgGeneration = [this]() -> std::optional<std::uint64_t> {
        auto kg = getKgStore();
        if (!kg) {
            return std::nullopt;
        }
        return kg->changeGeneration();
    };
    std::optional<memory_sync::MemorySyncService::AdapterInputs> applyInputs;
    bool inputsUnchanged = false;
    try {
        YAMS_ZONE_SCOPED_N("memory_sync.apply_inputs");
        if (auto inputs = sync->adapterInputs(); inputs) {
            applyInputs = std::move(inputs.value());
        }
        // Only a peer's change needs an inbound pass: this node's own publishes (the outbound
        // backfill, local ingest) came from local state and apply back as no-ops.
        inputsUnchanged = applyInputs && lastSettledMemorySyncApplyInputs_ &&
                          applyInputs->sameForeignInputsAs(lastSettledMemorySyncApplyInputs_->value,
                                                           sync->localNodeId());
        // Deferred topology edges wait on their endpoint nodes, which can also appear locally.
        if (inputsUnchanged && lastSettledTopologyDeferredKgGeneration_) {
            inputsUnchanged = kgGeneration() == lastSettledTopologyDeferredKgGeneration_;
        }
    } catch (...) {
        applyInputs.reset();
        inputsUnchanged = false;
    }
    const auto cycleStart = std::chrono::steady_clock::now();
    // A profile change (config reload) moves the pending deadline instead of waiting out the old
    // interval.
    if (const auto interval = TuneAdvisor::memorySyncFullApplyInterval();
        lastMemorySyncFullApplyStart_ && interval != memorySyncFullApplyInterval_) {
        memorySyncFullApplyInterval_ = interval;
        nextMemorySyncFullApply_ = *lastMemorySyncFullApplyStart_ + interval;
    }
    if (inputsUnchanged && cycleStart < nextMemorySyncFullApply_ &&
        !memorySyncApplySkipDisabled_.load(std::memory_order_acquire)) {
        memorySyncApplySkippedCycles_.fetch_add(1, std::memory_order_acq_rel);
        memorySyncApplyHealth_.recordCycle(false);
        publishBackfillIfDue();
        return;
    }
    // Stage dependencies. Inbound stages run in prerequisite order so that a prerequisite which
    // lands in this cycle is already visible to its dependents in the same cycle:
    //   content  - independent; content-addressed bytes.
    //   metadata - per document, needs that document's content bytes locally.
    //   vector   - per embedding, needs its document's content bytes locally.
    //   topology - per edge, needs both endpoint nodes (replicated by the same stage).
    // Those dependencies are enforced per record against the local stores, never by gating a whole
    // stage on an earlier stage's success, so a failed stage cannot hide unrelated records from
    // the stages after it. The outbound publish depends on no inbound stage: gating it on inbound
    // success let a mesh deadlock, because when every node held an inbound record whose
    // prerequisite only a peer could publish, every node refused to publish and the
    // prerequisites never arrived. Only a stop request ends the cycle early.
    // A stage that defers records is healthy; only a hard failure marks the cycle failed.
    // Read before any stage scans: a local endpoint node committed while the topology stage runs
    // must still look like a change next cycle, not be absorbed into this pass's baseline. The
    // pass's own graph writes then cost at most one more pass.
    const auto kgGenerationBeforeStages = kgGeneration();
    bool stageFailed = false;
    // Settled: every stage scanned completely, nothing failed, and any deferrals are topology
    // edges. A deferred edge waits on endpoint nodes that either replicate (the adapter inputs
    // change) or appear locally (the graph store's change generation moves), so re-running a pass
    // with neither only repeats the same deferrals. With an endpoint no peer will publish, that
    // re-verified the whole corpus every cycle. Content, metadata and vector deferrals wait on
    // local document content, which has no change signal, so they keep retrying every cycle, as
    // do failures.
    bool cycleSettled = true;
    bool topologyDeferred = false;
    const auto runStage = [this, sync, &stageFailed, &cycleSettled,
                           &topologyDeferred](memory_sync::ApplyStage stage,
                                              std::string_view completedStage, auto&& applyStage) {
        if (sync->stopRequested()) {
            return false;
        }
        const auto name = memory_sync::applyStageName(stage);
        const auto recordFailure = [&](std::string message) {
            stageFailed = true;
            cycleSettled = false;
            spdlog::warn("[ServiceManager] memory_sync {} apply failed: {}", name, message);
            memorySyncApplyHealth_.recordFailure(stage, std::move(message),
                                                 std::chrono::steady_clock::now());
        };
        try {
            // Admission/contention is an incomplete attempt, not an I/O/capacity failure or a
            // complete empty scan. Retain the last complete observation and expose uncertainty.
            // Complete scans may carry both prerequisite deferrals and independent hard failures.
            auto pass = applyStage();
            if (!pass && pass.error().code == ErrorCode::ResourceBusy) {
                cycleSettled = false;
                memorySyncApplyHealth_.recordPass(
                    stage, memory_sync::ApplyStagePass{.scanComplete = false},
                    std::chrono::steady_clock::now());
                spdlog::debug("[ServiceManager] memory_sync {} apply deferred by admission", name);
            } else if (!pass) {
                recordFailure(pass.error().message);
            } else {
                const auto& deferred = pass.value().deferredKeys;
                const auto deferredCount = std::max<std::uint64_t>(
                    deferred.size(), pass.value().deferredCount.value_or(deferred.size()));
                if (!pass.value().scanComplete || pass.value().failure) {
                    cycleSettled = false;
                }
                if (deferredCount != 0) {
                    if (stage == memory_sync::ApplyStage::Topology) {
                        topologyDeferred = true;
                    } else {
                        cycleSettled = false;
                    }
                }
                if (!pass.value().scanComplete) {
                    spdlog::debug("[ServiceManager] memory_sync {} scan incomplete; "
                                  "retaining last-known deferred totals",
                                  name);
                } else if (deferredCount != 0) {
                    spdlog::debug("[ServiceManager] memory_sync {} apply deferred {} record(s) "
                                  "awaiting replicated prerequisites ({} diagnostic keys)",
                                  name, deferredCount, deferred.size());
                }
                if (pass.value().failure) {
                    stageFailed = true;
                    spdlog::warn("[ServiceManager] memory_sync {} apply failed: {}", name,
                                 *pass.value().failure);
                }
                const auto stale = memorySyncApplyHealth_.recordPass(
                    stage, pass.value(), std::chrono::steady_clock::now());
                for (const auto& key : stale) {
                    spdlog::warn("[ServiceManager] memory_sync {} record {} has been deferred for "
                                 "over {} minutes; its replicated prerequisite has not arrived",
                                 name, key, memory_sync::ApplyHealth::kStaleDeferralAge.count());
                }
            }
        } catch (const std::exception& e) {
            recordFailure(std::string("threw: ") + e.what());
        } catch (...) {
            recordFailure("threw an unknown exception");
        }
        notifyMemorySyncStage(completedStage);
        return true;
    };

    using StagePass = memory_sync::ApplyStagePass;
    const auto applyContent = [this]() -> Result<StagePass> {
        return applyMemorySyncContentBlobs();
    };
    const auto applyMetadata = [this, sync]() -> Result<StagePass> {
        YAMS_ZONE_SCOPED_N("memory_sync.apply_metadata");
        auto repository = getMetadataRepo();
        if (!repository) {
            return StagePass{};
        }
        auto contentStore = getContentStore();
        if (!contentStore) {
            return Error{ErrorCode::InvalidState, "metadata apply requires the content store"};
        }
        metadata::MetadataSyncAdapter adapter{*repository, *sync,
                                              [contentStore](std::string_view hash) {
                                                  return contentStore->exists(std::string(hash));
                                              },
                                              [this](const metadata::DocumentInfo& document) {
                                                  enqueuePostIngest(document.sha256Hash,
                                                                    document.mimeType);
                                              }};
        auto applied = adapter.apply();
        if (!applied) {
            return applied.error();
        }
        return StagePass{.deferredKeys = adapter.deferredKeys(), .failure = {}};
    };
    const auto applyVectors = [this, sync]() -> Result<StagePass> {
        YAMS_ZONE_SCOPED_N("memory_sync.apply_vectors");
        auto vectorDatabase = getVectorDatabase();
        if (!vectorDatabase) {
            return StagePass{};
        }
        auto contentStore = getContentStore();
        if (!contentStore) {
            return Error{ErrorCode::InvalidState, "vector apply requires the content store"};
        }
        vector::VectorSyncAdapter::RebuildCallback rebuild;
        if (vectorIndexCoordinator_) {
            rebuild = [coordinator = vectorIndexCoordinator_]() {
                return coordinator->requestRebuildBlocking(RebuildReason::EmbeddingBatch);
            };
        }
        vector::VectorSyncAdapter adapter{*vectorDatabase, *sync, std::move(rebuild),
                                          &memorySyncVectorRebuildDirty_,
                                          [contentStore](std::string_view hash) {
                                              return contentStore->exists(std::string(hash));
                                          }};
        auto applied = adapter.apply();
        if (!applied) {
            return applied.error();
        }
        StagePass pass{.deferredKeys = adapter.deferredKeys(), .failure = {}};
        if (const auto& failure = adapter.failure()) {
            pass.failure = failure->message;
        }
        return pass;
    };
    const auto applyTopology = [this, sync]() -> Result<StagePass> {
        YAMS_ZONE_SCOPED_N("memory_sync.apply_topology");
        auto kgStore = getKgStore();
        if (!kgStore) {
            return StagePass{};
        }
        metadata::TopologySyncAdapter adapter{*kgStore, *sync};
        auto applied = adapter.apply();
        if (!applied) {
            return applied.error();
        }
        if (applied.value().edgesDropped > 0) {
            spdlog::debug("[ServiceManager] memory_sync topology apply dropped {} edge(s) whose "
                          "endpoint node was deleted",
                          applied.value().edgesDropped);
        }
        return StagePass{.deferredKeys = adapter.deferredKeys(),
                         .failure = {},
                         .deferredCount = applied.value().edgesDeferred};
    };

    using memory_sync::ApplyStage;
    if (!runStage(ApplyStage::Content, "apply.after_content", applyContent) ||
        !runStage(ApplyStage::Metadata, "apply.after_metadata", applyMetadata) ||
        !runStage(ApplyStage::Vector, "apply.after_vector", applyVectors) ||
        !runStage(ApplyStage::Topology, "apply.after_topology", applyTopology)) {
        return;
    }
    memorySyncApplyHealth_.recordCycle(stageFailed);
    if (applyInputs && cycleSettled && !stageFailed) {
        if (!inputsUnchanged || cycleStart >= nextMemorySyncFullApply_) {
            memorySyncFullApplyInterval_ = TuneAdvisor::memorySyncFullApplyInterval();
            lastMemorySyncFullApplyStart_ = cycleStart;
            nextMemorySyncFullApply_ = cycleStart + memorySyncFullApplyInterval_;
        }
        applyInputs->view.reset(); // keep the name only; never hold an old store open
        lastSettledMemorySyncApplyInputs_ =
            std::make_shared<SettledMemorySyncApplyInputs>(std::move(*applyInputs));
        lastSettledTopologyDeferredKgGeneration_ =
            topologyDeferred ? kgGenerationBeforeStages : std::nullopt;
        if (topologyDeferred && !lastSettledTopologyDeferredKgGeneration_) {
            lastSettledMemorySyncApplyInputs_.reset(); // no graph store: nothing to compare
        }
    } else {
        lastSettledMemorySyncApplyInputs_.reset();
        lastSettledTopologyDeferredKgGeneration_.reset();
    }

    publishBackfillIfDue();
}

void ServiceManager::publishMemorySyncBackfill() noexcept try {
    YAMS_ZONE_SCOPED_N("memory_sync.backfill");
    memorySyncBackfillAttempts_.fetch_add(1, std::memory_order_acq_rel);
    std::lock_guard<std::mutex> backfillLock(memorySyncBackfillMutex_);
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return;
    }

    auto repository = getMetadataRepo();
    auto contentStore = getContentStore();
    auto vectorDatabase = getVectorDatabase();
    auto kgStore = getKgStore();
    auto& state = memorySyncBackfillState_;
    std::size_t remainingItems = state.itemBudgetPerCycle;
    const auto deadline = std::chrono::steady_clock::now() + state.timeBudgetPerCycle;
    const auto shouldStop = [&] {
        return sync->stopRequested() || remainingItems == 0 ||
               std::chrono::steady_clock::now() >= deadline;
    };

    std::size_t documentsPublished = 0;
    std::size_t blobsPublished = 0;
    std::size_t vectorsPublished = 0;
    std::size_t nodesPublished = 0;
    std::size_t edgesPublished = 0;
    std::size_t recordsRetracted = 0;
    std::size_t skippedDocuments = 0;
    std::size_t skippedVectors = 0;

    const auto& publishTags = config_.memorySync.publishTags;
    const bool selectivePublish = config_.memorySync.publishTagsConfigured || !publishTags.empty();
    std::string publishTagsSig;
    if (selectivePublish) {
        publishTagsSig = "selective:";
        std::vector<std::string> sortedTags = publishTags;
        std::ranges::sort(sortedTags);
        for (const auto& tag : sortedTags) {
            publishTagsSig.append(tag);
            publishTagsSig.push_back('\0');
        }
    }
    if (state.publishTagsSignature != publishTagsSig) {
        state.publishTagsSignature = std::move(publishTagsSig);
        state.documentIdCursor = 0;
        state.selectiveRescanCursor = 0;
        state.selectiveRescanPending = false;
        state.lastSelectiveRescan = {};
        if (repository) {
            state.selectiveChangeSequence = repository->getChangeSequence();
        }
    }
    const auto isDocumentPublishedInSync = [&](const std::string& docHash) -> bool {
        if (docHash.empty()) {
            return false;
        }
        const std::string docKey =
            std::string(memory_sync::memoryStoreName(memory_sync::MemoryStore::Document)) + "/" +
            docHash;
        auto winners = sync->committedWinnersAfter(docKey, "", 1);
        return !winners.empty() && winners.front().first == docKey &&
               !winners.front().second.isTombstone();
    };

    enum class VectorGate { Eligible, Unselected, SelectedUnpublished };
    const auto documentMatchesPublishTags = [&](std::int64_t docId) -> bool {
        if (!selectivePublish) {
            return true;
        }
        if (publishTags.empty() || !repository || docId <= 0) {
            return false;
        }
        const std::int64_t id = docId;
        auto tagsRes = repository->batchGetDocumentTags(std::span<const std::int64_t>(&id, 1));
        if (!tagsRes) {
            return false;
        }
        const auto it = tagsRes.value().find(docId);
        if (it == tagsRes.value().end()) {
            return false;
        }
        const auto lower = [](std::string_view tag) {
            std::string out(tag);
            std::ranges::transform(out, out.begin(), [](unsigned char ch) {
                return static_cast<char>(std::tolower(ch));
            });
            return out;
        };
        for (const auto& docTag : it->second) {
            const auto docLower = lower(docTag);
            for (const auto& allowed : publishTags) {
                if (docLower == lower(allowed)) {
                    return true;
                }
            }
        }
        return false;
    };
    const auto vectorGateForHash = [&](const std::string& docHash) -> VectorGate {
        if (!selectivePublish) {
            return VectorGate::Eligible;
        }
        if (!repository || docHash.empty()) {
            return VectorGate::Unselected;
        }
        auto docRes = repository->getDocumentByHash(docHash);
        if (!docRes || !docRes.value().has_value() ||
            !documentMatchesPublishTags(docRes.value()->id)) {
            return VectorGate::Unselected;
        }
        return isDocumentPublishedInSync(docHash) ? VectorGate::Eligible
                                                  : VectorGate::SelectedUnpublished;
    };

    const auto publishDocument = [&]() -> bool {
        if (!repository || !contentStore) {
            return false;
        }
        // Configured but empty publish_tags is a fail-closed selection: publish nothing.
        if (selectivePublish && publishTags.empty()) {
            return false;
        }
        const auto runDocumentQuery =
            [&](std::int64_t cursor) -> std::optional<metadata::DocumentInfo> {
            metadata::DocumentQueryOptions options;
            options.idGreaterThan = cursor;
            options.limit = 1;
            options.orderByIdAsc = true;
            if (selectivePublish) {
                options.metadataAnyTags = publishTags;
            }
            auto documents = repository->queryDocuments(options);
            if (!documents) {
                throw std::runtime_error(documents.error().message);
            }
            if (documents.value().empty()) {
                return std::nullopt;
            }
            return documents.value().front();
        };

        if (selectivePublish && !state.selectiveRescanPending) {
            const auto currentSequence = repository->getChangeSequence();
            const auto now = std::chrono::steady_clock::now();
            if (currentSequence != state.selectiveChangeSequence &&
                (state.lastSelectiveRescan.time_since_epoch().count() == 0 ||
                 now - state.lastSelectiveRescan >= std::chrono::seconds{5})) {
                state.selectiveChangeSequence = currentSequence;
                state.selectiveRescanPending = true;
                state.selectiveRescanCursor = 0;
                state.lastSelectiveRescan = now;
            }
        }
        bool isRescan = selectivePublish && state.selectiveRescanPending;
        std::optional<metadata::DocumentInfo> selectedDocument;
        while (true) {
            auto found =
                runDocumentQuery(isRescan ? state.selectiveRescanCursor : state.documentIdCursor);
            if (found) {
                selectedDocument = std::move(found);
                break;
            }
            if (isRescan) {
                state.selectiveRescanPending = false;
                state.selectiveRescanCursor = 0;
                isRescan = false;
                continue;
            }
            // In selective tag mode, reset the cursor after each full sweep so documents
            // tagged later are discovered on the next backfill cycle.
            if (selectivePublish && state.documentIdCursor > 0) {
                state.documentIdCursor = 0;
            }
            return false;
        }

        const auto& document = *selectedDocument;
        const auto advanceDocumentCursor = [&](std::int64_t id) {
            if (isRescan) {
                state.selectiveRescanCursor = std::max(state.selectiveRescanCursor, id);
            } else {
                state.documentIdCursor = std::max(state.documentIdCursor, id);
            }
        };
        auto metadataValues = repository->getAllMetadata(document.id);
        if (!metadataValues) {
            throw std::runtime_error(metadataValues.error().message);
        }
        std::vector<std::pair<std::string, metadata::MetadataValue>> tags;
        tags.reserve(metadataValues.value().size());
        for (const auto& [key, value] : metadataValues.value()) {
            tags.emplace_back(key, value);
        }

        memory_sync::ContentBlobSyncAdapter contentAdapter{*contentStore, *sync};
        if (!document.sha256Hash.empty()) {
            // Content larger than the resident publish limit can never replicate under the
            // current limits. Skip it before reading: retrying would re-read and re-hash the same
            // file every cycle while documentIdCursor stays pinned and no later document syncs.
            const auto publishLimit = sync->maxPublishValueBytes();
            if (document.fileSize > 0 &&
                static_cast<std::uint64_t>(document.fileSize) > publishLimit) {
                spdlog::warn("[ServiceManager] memory_sync backfill skipping document {} "
                             "(content {} bytes exceeds the {}-byte resident publish limit)",
                             document.id, document.fileSize, publishLimit);
                advanceDocumentCursor(document.id);
                ++skippedDocuments;
                notifyMemorySyncStage("backfill.skip_document");
                return true;
            }
            auto published = contentAdapter.publishExisting(document.sha256Hash);
            if (!published) {
                // A poisoned blob (corrupt manifest, digest mismatch, malformed stored bytes)
                // can never publish; skip it so the backfill continues with the next document
                // instead of wedging this domain on every cycle. Transient failures propagate
                // so the document is retried later.
                if (isUnrecoverableBlobFailure(published.error().code)) {
                    spdlog::warn("[ServiceManager] memory_sync backfill skipping document {} "
                                 "(blob {} unrecoverable): {}",
                                 document.id, document.sha256Hash, published.error().message);
                    advanceDocumentCursor(document.id);
                    ++skippedDocuments;
                    notifyMemorySyncStage("backfill.skip_document");
                    return true;
                }
                throw std::runtime_error(published.error().message);
            }
            blobsPublished += published.value() ? 1U : 0U;
        }
        metadata::MetadataSyncAdapter metadataAdapter{*repository, *sync};
        auto published = metadataAdapter.publish(document, tags);
        if (!published) {
            // A document record larger than the resident limit can never publish under the
            // current limits, and throwing here pins documentIdCursor so the same document is
            // retried every cycle forever, re-reconciling the whole store each time. Confirm the
            // oversize from the actual bytes rather than the error text, then skip it so the
            // pass reaches later documents. Vectors already do the same.
            const bool exceedsResidentLimit =
                published.error().code == ErrorCode::InvalidArgument &&
                metadata::MetadataSyncAdapter::serializedRecordBytes(document, tags) >
                    sync->maxPublishValueBytes();
            if (exceedsResidentLimit) {
                spdlog::warn("[ServiceManager] memory_sync backfill skipping document {} "
                             "(record exceeds the resident publish limit): {}",
                             document.id, published.error().message);
                advanceDocumentCursor(document.id);
                ++skippedDocuments;
                notifyMemorySyncStage("backfill.skip_document");
                return true;
            }
            if (isUnrecoverableBlobFailure(published.error().code)) {
                spdlog::warn("[ServiceManager] memory_sync backfill skipping document {} "
                             "(record unrecoverable): {}",
                             document.id, published.error().message);
                advanceDocumentCursor(document.id);
                ++skippedDocuments;
                notifyMemorySyncStage("backfill.skip_document");
                return true;
            }
            throw std::runtime_error(published.error().message);
        }
        advanceDocumentCursor(document.id);
        if (selectivePublish && !document.sha256Hash.empty()) {
            // The document is now committed in sync; publish any vectors that were waiting for it.
            notifyMemorySyncEmbeddingsCommitted({document.sha256Hash});
        }
        ++documentsPublished;
        notifyMemorySyncStage("backfill.after_document");
        return true;
    };

    // Publish one vector row. A row that can never publish (no sync identity, unrecoverable
    // record) is skipped so a pass continues past it instead of wedging on the same row every
    // cycle, as documents are; it is reported once, on the first sweep pass or when committed,
    // not again on every later pass. Other failures throw so the row is retried later.
    const auto publishVectorRecord = [&](const vector::VectorRecord& record, bool reportSkip) {
        const auto skipVector = [&](const Error& error) {
            if (reportSkip) {
                spdlog::warn("[ServiceManager] memory_sync backfill skipping vector {} of "
                             "document {} (unpublishable): {}",
                             record.chunk_id, record.document_hash, error.message);
            }
            ++skippedVectors;
            notifyMemorySyncStage("backfill.skip_vector");
        };
        if (auto publishable = vector::VectorSyncAdapter::checkPublishable(record); !publishable) {
            skipVector(publishable.error());
            return;
        }
        vector::VectorSyncAdapter adapter{*vectorDatabase, *sync};
        auto published = adapter.publish(record);
        if (!published) {
            const bool exceedsResidentLimit =
                published.error().code == ErrorCode::InvalidArgument &&
                !vector::VectorSyncAdapter::checkPublishable(record, sync->maxPublishValueBytes());
            if (isUnrecoverableBlobFailure(published.error().code) || exceedsResidentLimit) {
                // Keep the local row, but let this pass reach the following vectors. A changed
                // value advances the store generation; new limits create a fresh service/sweep.
                skipVector(published.error());
                return;
            }
            throw std::runtime_error(published.error().message);
        }
        ++vectorsPublished;
        notifyMemorySyncStage("backfill.after_vector");
    };

    const auto requeueCommittedVector = [&](std::string hash) {
        if (hash.empty()) {
            return;
        }
        std::lock_guard<std::mutex> lock(memorySyncCommittedVectorsMutex_);
        if (memorySyncCommittedVectorDocumentSet_.contains(hash) ||
            memorySyncCommittedVectorDocuments_.size() >= kMemorySyncCommittedVectorDocumentsCap) {
            return;
        }
        memorySyncCommittedVectorDocumentSet_.insert(hash);
        memorySyncCommittedVectorDocuments_.push_back(std::move(hash));
    };

    // Vectors an embedding job committed, one row per item, document by document, so a new or
    // re-embedded vector reaches peers on the next cycle wherever the sweep happens to be.
    const auto publishCommittedVector = [&]() -> bool {
        if (!vectorDatabase) {
            return false;
        }
        while (!shouldStop()) {
            if (state.committedVectorDocument.empty()) {
                auto next = takeMemorySyncCommittedVectorDocument();
                if (!next) {
                    return false;
                }
                state.committedVectorDocument = std::move(*next);
                state.committedVectorChunkCursor.clear();
            }
            if (selectivePublish) {
                const auto gate = vectorGateForHash(state.committedVectorDocument);
                if (gate == VectorGate::Unselected) {
                    state.committedVectorDocument.clear();
                    state.committedVectorChunkCursor.clear();
                    continue;
                }
                if (gate == VectorGate::SelectedUnpublished) {
                    auto pendingDocument = std::move(state.committedVectorDocument);
                    state.committedVectorDocument.clear();
                    state.committedVectorChunkCursor.clear();
                    requeueCommittedVector(std::move(pendingDocument));
                    return false;
                }
            }
            auto records = vectorDatabase->getVectorsPage(state.committedVectorDocument,
                                                          state.committedVectorChunkCursor, 1);
            if (!records) {
                throw std::runtime_error(records.error().message);
            }
            if (records.value().empty() ||
                records.value().front().document_hash != state.committedVectorDocument) {
                // Every chunk of this document is out (or it has none left).
                state.committedVectorDocument.clear();
                state.committedVectorChunkCursor.clear();
                continue;
            }
            const auto& record = records.value().front();
            publishVectorRecord(record, /*reportSkip=*/true);
            state.committedVectorChunkCursor = record.chunk_id;
            return true;
        }
        return false;
    };

    const auto publishVector = [&]() -> bool {
        if (!vectorDatabase || !state.vectorSweep.begin(vectorDatabase->changeGeneration())) {
            return false;
        }
        bool pendingUnpublishedSelected = false;
        while (!shouldStop()) {
            auto records = vectorDatabase->getVectorsPage(state.vectorDocumentHashCursor,
                                                          state.vectorChunkIdCursor, 1);
            if (!records) {
                throw std::runtime_error(records.error().message);
            }
            if (records.value().empty()) {
                // Pass complete. The next one starts from the beginning once the store has changed,
                // so vectors added or re-embedded behind the cursor are published by it.
                if (!state.vectorDocumentHashCursor.empty() && !pendingUnpublishedSelected) {
                    ++state.vectorSweepPasses;
                }
                state.vectorDocumentHashCursor.clear();
                state.vectorChunkIdCursor.clear();
                if (pendingUnpublishedSelected) {
                    // Keep the pass running so vectors of selected documents whose document
                    // record is not committed yet are retried after publication.
                    return false;
                }
                state.vectorSweep.complete();
                return false;
            }
            const auto& record = records.value().front();
            if (selectivePublish) {
                const auto gate = vectorGateForHash(record.document_hash);
                if (gate == VectorGate::Unselected) {
                    // Deliberate filtered skip: advance past vectors outside the publish tag scope.
                    state.vectorDocumentHashCursor = record.document_hash;
                    state.vectorChunkIdCursor = record.chunk_id;
                    continue;
                }
                if (gate == VectorGate::SelectedUnpublished) {
                    state.vectorDocumentHashCursor = record.document_hash;
                    state.vectorChunkIdCursor = record.chunk_id;
                    pendingUnpublishedSelected = true;
                    continue;
                }
            }
            publishVectorRecord(record, /*reportSkip=*/state.vectorSweepPasses == 0);
            state.vectorDocumentHashCursor = record.document_hash;
            state.vectorChunkIdCursor = record.chunk_id;
            return true;
        }
        return false;
    };

    const auto publishTopology = [&]() -> bool {
        if (selectivePublish) {
            // Skip full-corpus topology publish when selective tag publishing is active.
            return false;
        }
        if (!kgStore || !state.topologySweep.begin(kgStore->changeGeneration())) {
            return false;
        }
        using Phase = MemorySyncBackfillState::TopologyPhase;
        metadata::TopologySyncAdapter adapter{*kgStore, *sync};
        // A record that can never publish (text that is not UTF-8, a record over the typed
        // resident limit, an invalid key; the adapter reports these as InvalidData) is skipped
        // so the pass reaches the records behind it, as documents and vectors are. Other
        // failures, including a backend that rejects the write, throw so the item is retried. A
        // changed record advances the graph generation and is reached by the next pass.
        const auto skipUnpublishable = [&](const Error& error, std::string_view kind,
                                           std::int64_t id) {
            if (!isUnrecoverableBlobFailure(error.code)) {
                return false; // includes InvalidArgument from a backend that rejected the write
            }
            if (state.topologySweepPasses == 0) {
                spdlog::warn("[ServiceManager] memory_sync backfill skipping topology {} {} "
                             "(unpublishable): {}",
                             kind, id, error.message);
            }
            notifyMemorySyncStage("backfill.skip_topology");
            return true;
        };
        while (!shouldStop()) {
            switch (state.topologyPhase) {
                case Phase::Nodes: {
                    auto nodes = kgStore->getNodesAfterId(state.topologyNodeIdCursor, 1);
                    if (!nodes) {
                        throw std::runtime_error(nodes.error().message);
                    }
                    if (nodes.value().empty()) {
                        state.topologyPhase = Phase::Edges;
                        continue;
                    }
                    const auto& node = nodes.value().front();
                    if (auto published = adapter.publishNode(node); !published) {
                        if (!skipUnpublishable(published.error(), "node", node.id)) {
                            throw std::runtime_error(published.error().message);
                        }
                        state.topologyNodeIdCursor = node.id;
                        return true;
                    }
                    state.topologyNodeIdCursor = node.id;
                    ++nodesPublished;
                    notifyMemorySyncStage("backfill.after_node");
                    return true;
                }
                case Phase::Edges: {
                    auto edges = kgStore->getEdgesAfterId(state.topologyEdgeIdCursor, 1);
                    if (!edges) {
                        throw std::runtime_error(edges.error().message);
                    }
                    if (edges.value().empty()) {
                        state.topologyPhase = Phase::Retractions;
                        continue;
                    }
                    const auto& edge = edges.value().front();
                    auto source = kgStore->getNodeById(edge.srcNodeId);
                    if (!source) {
                        throw std::runtime_error(source.error().message);
                    }
                    auto target = kgStore->getNodeById(edge.dstNodeId);
                    if (!target) {
                        throw std::runtime_error(target.error().message);
                    }
                    if (!source.value() || !target.value()) {
                        // An endpoint was deleted after the edge was read; its cascade removes
                        // the edge too, so there is nothing to publish.
                        state.topologyEdgeIdCursor = edge.id;
                        continue;
                    }
                    // Endpoints go out with the edge, so no peer ever holds this writer's edge
                    // without its endpoint nodes, whichever pass would otherwise reach them.
                    if (auto published = adapter.publishEdgeWithEndpoints(*source.value(), edge,
                                                                          *target.value());
                        !published) {
                        if (!skipUnpublishable(published.error(), "edge", edge.id)) {
                            throw std::runtime_error(published.error().message);
                        }
                        state.topologyEdgeIdCursor = edge.id;
                        return true;
                    }
                    state.topologyEdgeIdCursor = edge.id;
                    ++edgesPublished;
                    notifyMemorySyncStage("backfill.after_edge");
                    return true;
                }
                case Phase::Retractions: {
                    auto winners = sync->committedWinnersAfter(
                        "topology-", state.topologyRetractionKeyCursor, 1);
                    if (winners.empty()) {
                        // Pass complete. The next one starts from the beginning once the graph
                        // has changed, so records created, changed, or deleted behind the
                        // cursors are published or retracted by it.
                        state.topologyPhase = Phase::Nodes;
                        ++state.topologySweepPasses;
                        state.topologyNodeIdCursor = 0;
                        state.topologyEdgeIdCursor = 0;
                        state.topologyRetractionKeyCursor.clear();
                        state.topologySweep.complete();
                        return false;
                    }
                    const auto& [key, winner] = winners.front();
                    if (winner.isTombstone() || winner.origin != sync->localNodeId()) {
                        state.topologyRetractionKeyCursor = key;
                        continue;
                    }
                    auto retracted = adapter.retractIfLocallyAbsent(key, winner);
                    if (!retracted) {
                        throw std::runtime_error(retracted.error().message);
                    }
                    state.topologyRetractionKeyCursor = key;
                    if (retracted.value()) {
                        ++recordsRetracted;
                        notifyMemorySyncStage("backfill.after_retraction");
                    }
                    return true;
                }
            }
        }
        return false;
    };

    // Domains are served in priority order: every item goes to the first domain that still has
    // work this cycle. Documents (metadata and content) are what peers need to read the corpus;
    // vectors and topology are derived from them and only defer on a peer until the document
    // arrives. A publish costs a large share of the per-cycle time budget, so a fair rotation let
    // derived records delay the documents every peer is waiting for. Committed vectors are new
    // work announced by embedding jobs, bounded by what was embedded, so they come next. The two
    // catch-up sweeps run a pass whenever their store changed, and an idle store costs them
    // nothing: while both have work they alternate, item by item and across cycles, and a sweep
    // that is done for this cycle leaves its turns to the other.
    using Domain = MemorySyncBackfillState::Domain;
    constexpr std::size_t kDomainCount = 4;
    std::array<bool, kDomainCount> domainDone{};
    bool domainFailed = false;
    const auto domainName = [](Domain domain) -> std::string_view {
        switch (domain) {
            case Domain::Documents:
                return "documents";
            case Domain::CommittedVectors:
                return "committed_vectors";
            case Domain::Vectors:
                return "vectors";
            case Domain::Topology:
                return "topology";
        }
        return "unknown";
    };
    const auto cycleStart = std::chrono::steady_clock::now();
    // Domains still backing off from earlier failures sit out this cycle.
    for (std::size_t i = 0; i < kDomainCount; ++i) {
        if (cycleStart < state.domainBackoff[i].notBefore) {
            domainDone[i] = true;
        }
    }
    const auto recordDomainFailure = [&](Domain domain, std::string message) {
        domainFailed = true;
        auto& backoff = state.domainBackoff[static_cast<std::size_t>(domain)];
        ++backoff.failures;
        constexpr auto kBase = std::chrono::seconds{5};
        constexpr auto kCap = std::chrono::seconds{600};
        const auto shift = std::min<std::uint32_t>(backoff.failures - 1, 7);
        const auto wait = std::min<std::chrono::seconds>(kBase * (1U << shift), kCap);
        backoff.notBefore = std::chrono::steady_clock::now() + wait;
        // Log the first failure, a changed error, and then only as the backoff doubles.
        const bool powerOfTwo = (backoff.failures & (backoff.failures - 1)) == 0;
        if (backoff.failures == 1 || message != backoff.lastError || powerOfTwo) {
            spdlog::warn("[ServiceManager] memory_sync backfill domain {} failed ({} in a row, "
                         "retrying in {}s): {}",
                         domainName(domain), backoff.failures, wait.count(), message);
        }
        backoff.lastError = std::move(message);
    };
    const auto recordDomainProgress = [&](Domain domain) {
        auto& backoff = state.domainBackoff[static_cast<std::size_t>(domain)];
        if (backoff.failures > 0) {
            spdlog::info("[ServiceManager] memory_sync backfill domain {} recovered after {} "
                         "failure(s)",
                         domainName(domain), backoff.failures);
        }
        backoff = {};
    };
    while (!shouldStop()) {
        const Domain firstSweep = state.nextSweep;
        const Domain secondSweep =
            firstSweep == Domain::Vectors ? Domain::Topology : Domain::Vectors;
        const std::array<Domain, kDomainCount> order{Domain::Documents, Domain::CommittedVectors,
                                                     firstSweep, secondSweep};
        std::optional<Domain> served;
        for (const auto domain : order) {
            auto& done = domainDone[static_cast<std::size_t>(domain)];
            if (done) {
                continue;
            }
            bool published = false;
            bool failed = false;
            try {
                switch (domain) {
                    case Domain::Documents:
                        published = publishDocument();
                        break;
                    case Domain::CommittedVectors:
                        published = publishCommittedVector();
                        break;
                    case Domain::Vectors:
                        published = publishVector();
                        break;
                    case Domain::Topology:
                        published = publishTopology();
                        break;
                }
            } catch (const std::exception& error) {
                failed = true;
                recordDomainFailure(domain, error.what());
            } catch (...) {
                failed = true;
                recordDomainFailure(domain, "unknown error");
            }
            if (!failed) {
                recordDomainProgress(domain);
            }
            if (published) {
                served = domain;
                break;
            }
            // A domain with nothing left, or one that failed, sits out the rest of this cycle.
            done = true;
        }
        if (!served) {
            break;
        }
        if (*served == Domain::Vectors) {
            state.nextSweep = Domain::Topology;
        } else if (*served == Domain::Topology) {
            state.nextSweep = Domain::Vectors;
        }
        --remainingItems;
    }

    spdlog::debug(
        "[ServiceManager] memory_sync backfill scanned documents={} blobs={} vectors={} nodes={} "
        "edges={} retracted={} skipped_documents={} skipped_vectors={}",
        documentsPublished, blobsPublished, vectorsPublished, nodesPublished, edgesPublished,
        recordsRetracted, skippedDocuments, skippedVectors);
    if (domainFailed) {
        memorySyncApplyHealth_.recordPublishFailed();
    }
} catch (const std::exception& error) {
    spdlog::warn("[ServiceManager] memory_sync backfill setup failed: {}", error.what());
    try {
        memorySyncApplyHealth_.recordPublishFailed();
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
} catch (...) {
    spdlog::warn("[ServiceManager] memory_sync backfill setup failed (unknown)");
    try {
        memorySyncApplyHealth_.recordPublishFailed();
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

Result<void> ServiceManager::configureMemorySyncApply() {
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return {};
    }
    sync->setAfterSyncCallback([this] { applyMemorySyncWinners(); });
    // Recover or revalidate durable local delete intents before the worker and direct-P2P
    // listener can expose a checkpoint whose exact tombstone index is still incomplete.
    (void)drainMemorySyncDocumentDeleteOutbox();
    if (auto started = sync->start(); !started) {
        return Error{started.error().code,
                     "memory_sync service failed to start: " + started.error().message};
    }
    spdlog::info("[ServiceManager] memory_sync apply path enabled and worker started");
    return {};
}

Result<void> ServiceManager::initializeMemorySync(const std::filesystem::path& dataDir) {
    const auto& policy = config_.memorySync;
    if (!policy.enabled) {
        return Result<void>();
    }
    if (policy.corpusScope != memory_sync::CorpusScope::Shared) {
        return Error{ErrorCode::InvalidArgument,
                     "replication requires memory_sync.corpus_scope=shared; keep personal "
                     "memory in a separate data directory"};
    }
    if (policy.transport == "direct" &&
        (!policy.writerAuthRequired || policy.writerAuthManifestPath.empty())) {
        return Error{ErrorCode::InvalidArgument,
                     "direct memory_sync requires writer_auth_required=true and a usable "
                     "writer_auth_manifest for authenticated cold bootstrap"};
    }

    try {
        yams::memory_sync::MemorySyncDaemonConfig cfg;
        cfg.enabled = true;
        cfg.corpusScope = policy.corpusScope;
        cfg.nodeId = policy.nodeId;
        cfg.corpusId = policy.corpusId;
        cfg.corpusEpoch = policy.corpusEpoch;
        cfg.backend = policy.transport == "direct" ? "filesystem" : policy.backend;
        cfg.syncIntervalMs = policy.syncIntervalMs;
        cfg.limits = policy.limits;
        cfg.mode = policy.mode == "persistent-migration" ? "persistent" : policy.mode;
        cfg.sessionId = policy.sessionId;
        cfg.temporarySessionTtlMs = policy.temporarySessionTtlMs;
        cfg.allowLegacyUnbound = policy.mode == "persistent-migration";
        cfg.writerAuthRequired = policy.writerAuthRequired;
        cfg.writerAuthManifestPath = policy.writerAuthManifestPath;
        cfg.path =
            policy.transport == "direct" ? (dataDir / "p2p" / "op-store").string() : policy.path;
        if (cfg.backend == "filesystem" && !cfg.path.empty() &&
            !std::filesystem::path(cfg.path).is_absolute()) {
            cfg.path = (dataDir / cfg.path).string();
        }

        if (policy.transport == "direct") {
            auto trustedStore =
                ensureAuthenticatedDirectStore(dataDir, cfg.corpusId, cfg.corpusEpoch);
            if (!trustedStore) {
                return trustedStore.error();
            }
            cfg.controlScope = std::move(trustedStore.value());
            cfg.exclusiveBackend = true; // peers reach the op store only through this daemon
        }

        std::optional<yams::storage::BackendConfig> resolvedS3Config;
        if (policy.transport == "shared-store" && cfg.backend == "s3") {
            auto storageDecision = yams::storage::resolveStorageBootstrapDecision(
                config_.configFilePath, dataDir, std::string{"s3"});
            if (!storageDecision) {
                return Error{storageDecision.error().code,
                             "memory_sync S3 credential resolution failed: " +
                                 storageDecision.error().message};
            }
            if (!storageDecision.value().backendConfig) {
                return Error{ErrorCode::InvalidState,
                             "memory_sync S3 resolution returned no backend config"};
            }
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            resolvedS3Config = *storageDecision.value().backendConfig;
        }

        auto svc = yams::memory_sync::createMemorySyncService(
            cfg, std::move(resolvedS3Config),
            [] { return ResourceGovernor::instance().canAdmitWork(); },
            policy.transport == "direct"
                ? yams::memory_sync::
                      WriterPrivateKeyReader{service_manager_detail::readProtectedP2pPrivateKey}
                : yams::memory_sync::WriterPrivateKeyReader{},
            policy.transport == "direct"
                ? yams::memory_sync::
                      WriterTrustFileReader{service_manager_detail::readProtectedP2pTrustFile}
                : yams::memory_sync::WriterTrustFileReader{},
            [] {
                auto& governor = ResourceGovernor::instance();
                return governor.hostPressureElevated() || !governor.canAdmitWork();
            });
        if (!svc) {
            return Error{svc.error().code,
                         "memory_sync service creation failed: " + svc.error().message};
        }

        std::shared_ptr<yams::memory_sync::MemorySyncService> newSync = std::move(svc.value());
        if (policy.transport == "direct") {
            if (auto restored =
                    p2p::restorePeerWriterKeys(dataDir / "yams.db", policy.maxPeers, *newSync);
                !restored) {
                spdlog::warn("[ServiceManager] could not restore P2P peer keys; peers' records "
                             "stay quarantined until they reconnect: {}",
                             restored.error().message);
            }
        }
        {
            std::lock_guard<std::mutex> lock(memorySyncPtrMutex_);
            memorySync_ = std::move(newSync);
        }
        activeMemorySyncEpoch_.store(cfg.corpusEpoch, std::memory_order_release);
        const std::string_view trust =
            policy.transport == "direct"
                ? (policy.allowFirstContact ? "mutual-tls-legacy-tofu"
                                            : "mutual-tls-operator-pinned")
                : (cfg.writerAuthRequired ? "authenticated-writers" : "backend-ACL-trusted");
        spdlog::info("[ServiceManager] memory_sync configured: transport={} backend={} mode={} "
                     "corpus={} epoch={} node={} trust={} sync_interval_ms={} path={}",
                     policy.transport, cfg.backend, cfg.mode, cfg.corpusId, cfg.corpusEpoch,
                     cfg.nodeId, trust, cfg.syncIntervalMs, cfg.path);
        return Result<void>();
    } catch (const std::exception& e) {
        return Error{ErrorCode::InternalError,
                     std::string("memory_sync initialization threw: ") + e.what()};
    } catch (...) {
        return Error{ErrorCode::InternalError,
                     "memory_sync initialization threw an unknown exception"};
    }
}

void ServiceManager::stopMemorySyncForShutdown() {
    std::shared_ptr<yams::memory_sync::MemorySyncService> sync;
    {
        std::lock_guard<std::mutex> lock(memorySyncPtrMutex_);
        sync = std::move(memorySync_);
    }
    if (sync) {
        sync->stop();
        spdlog::info("[ServiceManager] Phase 1.9: memory_sync stopped before worker teardown");
    }
}

} // namespace yams::daemon
