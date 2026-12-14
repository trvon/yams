// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/memory_sync/mailbox_bridge.h>

#include <cstring>
#include <utility>

#include <nlohmann/json.hpp>

#include <yams/crypto/hasher.h>
#include <yams/profiling.h>

namespace yams::memory_sync {

namespace {

constexpr std::string_view kIndexPrefix = "index/";

bool isMissingError(ErrorCode code) noexcept {
    return code == ErrorCode::NotFound || code == ErrorCode::FileNotFound ||
           code == ErrorCode::ChunkNotFound;
}

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

} // namespace

MailboxBridge::MailboxBridge(MemorySyncLoop& localLoop,
                             std::shared_ptr<storage::IStorageBackend> mailbox,
                             MailboxBridgeConfig config)
    : localLoop_(localLoop), mailbox_(std::move(mailbox)), config_(std::move(config)) {}

std::optional<IngressSource> MailboxBridge::ingressSourceOf(std::string_view recordHash) const {
    const auto it = ingressSource_.find(std::string(recordHash));
    if (it == ingressSource_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<std::byte> MailboxBridge::computeHeadPayload() const {
    crypto::SHA256Hasher hasher;
    hasher.init();
    constexpr std::string_view kDomain = "yams-mailbox-head-v1\n";
    hasher.update(std::span<const std::byte>{reinterpret_cast<const std::byte*>(kDomain.data()),
                                             kDomain.size()});
    for (const auto& [writer, counter] : mailboxKnownVv_.counters()) {
        const std::string line = writer + "=" + std::to_string(counter) + "\n";
        hasher.update(std::span<const std::byte>{reinterpret_cast<const std::byte*>(line.data()),
                                                 line.size()});
    }
    for (const auto& hash : mailboxKnownHashes_) {
        const std::string line = hash + "\n";
        hasher.update(std::span<const std::byte>{reinterpret_cast<const std::byte*>(line.data()),
                                                 line.size()});
    }
    const std::string digest = hasher.finalize();

    // Compact JSON object guaranteed <= 128 bytes: {"v":1,"d":"<64-hex>","n":<count>}
    nlohmann::json headJson{
        {"v", 1},
        {"d", digest},
        {"n", mailboxKnownHashes_.size()},
    };
    return toBytes(headJson.dump());
}

Result<MailboxPullStats> MailboxBridge::pullFromMailbox() {
    YAMS_ZONE_SCOPED_N("memory_sync.mailbox_pull");
    if (!mailbox_) {
        return Error{ErrorCode::InvalidState, "mailbox backend is null"};
    }
    if (config_.maxIndexKeysPerPage == 0 || config_.maxHeadBytes == 0 ||
        config_.maxDeltasPerPull == 0 || config_.maxPullBytes == 0) {
        return Error{ErrorCode::InvalidArgument, "mailbox bridge limits must be positive"};
    }

    MailboxPullStats stats;

    // 128-byte head fast-path: if `head` exists and matches `lastSeenHead_`, return
    // immediately with 0 `listPage("index/")` calls, periodically forcing a full scan
    // so concurrent bridge head overwrites can never permanently hide records.
    std::optional<std::vector<std::byte>> fetchedHead;
    auto headResult = mailbox_->retrieve(config_.headKey);
    if (headResult) {
        if (headResult.value().size() <= config_.maxHeadBytes) {
            const bool allowFastPath =
                config_.headFastPathMaxConsecutive == 0 ||
                consecutiveFastPathHits_ < config_.headFastPathMaxConsecutive;
            if (allowFastPath && lastSeenHead_.has_value() &&
                headResult.value() == *lastSeenHead_) {
                ++consecutiveFastPathHits_;
                stats.headFastPathHit = true;
                return stats;
            }
            fetchedHead = std::move(headResult.value());
        }
    } else if (!isMissingError(headResult.error().code)) {
        return headResult.error();
    }
    consecutiveFastPathHits_ = 0;

    struct PulledEntry {
        std::string recordHash;
        MemoryDelta delta;
    };
    std::vector<PulledEntry> pulled;
    std::size_t pulledBytes = 0;
    bool pullTruncated = false;

    std::optional<std::string> cursor;
    for (; !pullTruncated;) {
        auto page = mailbox_->listPage(
            kIndexPrefix, cursor ? std::optional<std::string_view>{*cursor} : std::nullopt,
            config_.maxIndexKeysPerPage);
        if (!page) {
            return page.error();
        }
        stats.indexKeysScanned += page.value().keys.size();

        for (const auto& key : page.value().keys) {
            if (pulled.size() >= config_.maxDeltasPerPull || pulledBytes >= config_.maxPullBytes) {
                pullTruncated = true;
                break;
            }
            const std::string logicalKey = MemorySyncLoop::logicalKeyFromIndexKey(key);
            const std::string recordHash = MemorySyncLoop::recordHashFromIndexKey(key);
            if (logicalKey.empty() || !isSha256Digest(recordHash)) {
                continue;
            }
            if (mailboxKnownHashes_.contains(recordHash)) {
                continue;
            }
            auto recordBytes = mailbox_->retrieve(key);
            if (!recordBytes) {
                if (isMissingError(recordBytes.error().code)) {
                    // Index key vanished concurrently (e.g. GC/compaction); skip cleanly.
                    continue;
                }
                return recordBytes.error();
            }
            if (recordBytes.value().size() > config_.maxEnvelopeBytes ||
                MemorySyncLoop::hashContent(recordBytes.value()) != recordHash) {
                ++stats.deltasQuarantined;
                continue;
            }
            auto record = MemorySyncLoop::deserialize(recordBytes.value());
            if (!record) {
                ++stats.deltasQuarantined;
                continue;
            }
            std::vector<std::byte> payload;
            if (!record.value().isTombstone()) {
                auto blob = mailbox_->retrieve(MemorySyncLoop::blobKey(record.value().entryHash));
                if (!blob) {
                    if (isMissingError(blob.error().code)) {
                        // Peer may still be uploading blob/index; retry on next pull.
                        ++stats.deltasQuarantined;
                        continue;
                    }
                    return blob.error();
                }
                if (blob.value().size() > config_.maxValueBytes ||
                    MemorySyncLoop::hashContent(blob.value()) != record.value().entryHash) {
                    ++stats.deltasQuarantined;
                    continue;
                }
                payload = std::move(blob.value());
            }
            const std::size_t entryBytes = recordBytes.value().size() + payload.size();
            if (!pulled.empty() && pulledBytes + entryBytes > config_.maxPullBytes) {
                pullTruncated = true;
                break;
            }
            pulledBytes += entryBytes;
            ++stats.deltasFetched;
            pulled.push_back(PulledEntry{
                .recordHash = recordHash,
                .delta = MemoryDelta{.logicalKey = logicalKey,
                                     .record = std::move(record.value()),
                                     .payload = std::move(payload)},
            });
        }

        if (pullTruncated || !page.value().nextCursor || page.value().nextCursor->empty()) {
            break;
        }
        cursor = std::move(*page.value().nextCursor);
    }

    if (!pulled.empty()) {
        std::vector<MemoryDelta> batch;
        batch.reserve(pulled.size());
        for (const auto& entry : pulled) {
            batch.push_back(entry.delta);
        }

        auto applied = localLoop_.applyDeltas(batch);
        if (!applied) {
            return applied.error();
        }
        stats.deltasApplied = applied.value().merged;
        stats.deltasReplayed = applied.value().replayed;
        stats.deltasQuarantined += applied.value().quarantined.size();

        for (const auto& entry : pulled) {
            if (applied.value().quarantined.contains(entry.delta.record.operationId)) {
                continue;
            }
            const auto& rec = entry.delta.record;
            mailboxKnownHashes_.insert(entry.recordHash);
            mailboxKnownVv_.observe(rec.origin, rec.vv.get(rec.origin));
            ingressSource_[entry.recordHash] = IngressSource::Mailbox;
        }
    }

    // Only latch `lastSeenHead_` when the scan completed cleanly with zero quarantined
    // entries and without hitting the pull budget, so remaining items are retried next pull.
    if (!pullTruncated && stats.deltasQuarantined == 0 && fetchedHead.has_value()) {
        lastSeenHead_ = std::move(*fetchedHead);
    }

    return stats;
}

Result<MailboxPushStats> MailboxBridge::pushToMailbox() {
    YAMS_ZONE_SCOPED_N("memory_sync.mailbox_push");
    if (!mailbox_) {
        return Error{ErrorCode::InvalidState, "mailbox backend is null"};
    }
    if (config_.maxDeltasPerPush == 0) {
        return Error{ErrorCode::InvalidArgument, "mailbox bridge push batch size must be positive"};
    }

    MailboxPushStats stats;
    auto batch = localLoop_.exportAllDeltasAfter(mailboxKnownVv_, config_.maxDeltasPerPush);
    if (!batch) {
        return batch.error();
    }

    stats.deltasInspected = batch.value().deltas.size();
    for (const auto& delta : batch.value().deltas) {
        const auto& rec = delta.record;
        const auto counter = rec.vv.get(rec.origin);

        // Guard 1: version-vector watermark already accounts for this (origin, counter).
        if (counter <= mailboxKnownVv_.get(rec.origin)) {
            ++stats.suppressedByVv;
            continue;
        }

        const auto recordBytes = MemorySyncLoop::serialize(rec);
        const std::string recordHash = MemorySyncLoop::hashContent(recordBytes);

        // Guard 2: content-addressed record hash is already known to exist in the mailbox.
        if (mailboxKnownHashes_.contains(recordHash)) {
            ++stats.suppressedByHash;
            mailboxKnownVv_.observe(rec.origin, counter);
            continue;
        }

        // Guard 3: ingress-channel tag indicates this record originated from the mailbox.
        if (const auto srcIt = ingressSource_.find(recordHash);
            srcIt != ingressSource_.end() && srcIt->second == IngressSource::Mailbox) {
            ++stats.suppressedByIngress;
            mailboxKnownHashes_.insert(recordHash);
            mailboxKnownVv_.observe(rec.origin, counter);
            continue;
        }

        if (!rec.isTombstone()) {
            const std::string bKey = MemorySyncLoop::blobKey(rec.entryHash);
            auto blobExists = mailbox_->exists(bKey);
            if (!blobExists) {
                return blobExists.error();
            }
            if (!blobExists.value()) {
                if (auto stored = mailbox_->store(bKey, delta.payload); !stored) {
                    return stored.error();
                }
                ++stats.blobsUploaded;
            }
        }

        const std::string iKey = MemorySyncLoop::indexKey(delta.logicalKey, recordHash);
        if (auto stored = mailbox_->store(iKey, recordBytes); !stored) {
            return stored.error();
        }
        ++stats.deltasUploaded;

        mailboxKnownHashes_.insert(recordHash);
        mailboxKnownVv_.observe(rec.origin, counter);
        ingressSource_.try_emplace(recordHash, IngressSource::Local);
        headDirty_ = true;
    }

    if (stats.deltasUploaded > 0 || headDirty_) {
        // Avoid clobbering a newer remote head written by a concurrent bridge whose view
        // already covers more records; keep headDirty_ set so the next pull+push merges it.
        bool remoteAhead = false;
        auto existingHead = mailbox_->retrieve(config_.headKey);
        if (existingHead && existingHead.value().size() <= config_.maxHeadBytes) {
            const std::string_view raw(reinterpret_cast<const char*>(existingHead.value().data()),
                                       existingHead.value().size());
            const auto parsed = nlohmann::json::parse(raw, nullptr, false);
            if (!parsed.is_discarded() && parsed.is_object() &&
                parsed.value("n", std::size_t{0}) > mailboxKnownHashes_.size()) {
                remoteAhead = true;
            }
        }
        if (!remoteAhead) {
            auto headBytes = computeHeadPayload();
            if (headBytes.size() > config_.maxHeadBytes) {
                return Error{ErrorCode::InvalidState,
                             "computed mailbox head payload exceeds configured maxHeadBytes"};
            }
            if (auto stored = mailbox_->store(config_.headKey, headBytes); !stored) {
                return stored.error();
            }
            lastSeenHead_ = std::move(headBytes);
            consecutiveFastPathHits_ = 0;
            headDirty_ = false;
            stats.headUpdated = true;
        }
    }

    return stats;
}

Result<MailboxSyncStats> MailboxBridge::syncOnce() {
    auto pull = pullFromMailbox();
    if (!pull) {
        return pull.error();
    }
    auto push = pushToMailbox();
    if (!push) {
        return push.error();
    }
    return MailboxSyncStats{.pull = pull.value(), .push = push.value()};
}

} // namespace yams::memory_sync
