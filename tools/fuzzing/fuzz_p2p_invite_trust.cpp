// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// Direct-P2P invite token, SAS confirmation code, InviteRegistry, and RuntimeTrustStore fuzzer.
// Oracles:
// - parseSyncRole round-trips through syncRoleToString.
// - Validly parsed SyncInviteToken re-encodes and round-trips identically; expiry boundary matches
//   `expiresAtUnixSec <= 0 || now >= expiresAtUnixSec`.
// - deriveConfirmationCode always yields a deterministic 6-digit numeric string on success.
// - InviteRegistry rejects unissued/tampered/expired/revoked/replayed tokens (single-use).
// - RuntimeTrustStore enforces monotonic revocation cutoffs, never authorizes a Reader to publish
//   or write, never authorizes a revoked Writer past `revokedAfterCounter`, and round-trips JSON.

#include "p2p_fuzz_support.h"

#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace yams::memory_sync;
using yams::fuzzing::fuzzRequire;

class ByteCursor {
public:
    ByteCursor(const std::uint8_t* data, std::size_t size) : data_(data), size_(size) {}

    [[nodiscard]] std::size_t remaining() const noexcept { return size_ - pos_; }
    [[nodiscard]] bool empty() const noexcept { return pos_ >= size_; }

    std::uint8_t takeU8(std::uint8_t fallback = 0) noexcept {
        if (pos_ >= size_) {
            return fallback;
        }
        return data_[pos_++];
    }

    std::uint64_t takeU64() noexcept {
        std::uint64_t out = 0;
        for (std::size_t i = 0; i < 8 && pos_ < size_; ++i) {
            out |= static_cast<std::uint64_t>(data_[pos_++]) << (i * 8);
        }
        return out;
    }

    std::string takeString(std::size_t maxLen) {
        if (pos_ >= size_ || maxLen == 0) {
            return {};
        }
        const std::size_t len = std::min<std::size_t>(takeU8(), std::min(maxLen, remaining()));
        std::string out(reinterpret_cast<const char*>(data_ + pos_), len);
        pos_ += len;
        return out;
    }

    std::string takeAsciiId(std::size_t maxLen) {
        std::string raw = takeString(maxLen);
        for (char& ch : raw) {
            const unsigned char c = static_cast<unsigned char>(ch);
            if (c < 0x20U || c >= 0x7FU) {
                ch = static_cast<char>('a' + (c % 26U));
            }
        }
        return raw;
    }

private:
    const std::uint8_t* data_;
    std::size_t size_;
    std::size_t pos_{0};
};

const std::array<WriterKeyPair, 3>& cachedKeyPairs() {
    static const std::array<WriterKeyPair, 3> kPairs = [] {
        std::array<WriterKeyPair, 3> out;
        for (auto& kp : out) {
            auto generated = generateWriterKeyPair();
            fuzzRequire(generated.has_value());
            kp = std::move(generated.value());
        }
        return out;
    }();
    return kPairs;
}

bool isSixDigitSas(std::string_view code) noexcept {
    if (code.size() != 6) {
        return false;
    }
    return std::all_of(code.begin(), code.end(),
                       [](unsigned char c) { return c >= '0' && c <= '9'; });
}

void fuzzInviteParsingAndSas(std::string_view rawText, const std::string& joinerPubKeyPem) {
    // 1. Role parsing round-trip invariant.
    if (auto role = parseSyncRole(rawText); role.has_value()) {
        fuzzRequire(syncRoleToString(*role) == rawText);
    }

    // 2. Wire token parsing, round-trip, signature check, expiry boundary, and SAS derivation.
    auto parsed = SyncInviteToken::fromTokenString(rawText);
    if (parsed.has_value()) {
        const auto& tok = parsed.value();
        fuzzRequire(tok.version == SyncInviteToken::kCurrentVersion);
        fuzzRequire(!tok.canonicalPayload().empty());

        auto reencoded = tok.toTokenString();
        fuzzRequire(reencoded.has_value());
        auto reparsed = SyncInviteToken::fromTokenString(reencoded.value());
        fuzzRequire(reparsed.has_value());
        fuzzRequire(reparsed.value().corpusId == tok.corpusId);
        fuzzRequire(reparsed.value().epoch == tok.epoch);
        fuzzRequire(reparsed.value().role == tok.role);
        fuzzRequire(reparsed.value().inviterNodeId == tok.inviterNodeId);
        fuzzRequire(reparsed.value().inviterPubKey == tok.inviterPubKey);
        fuzzRequire(reparsed.value().expiresAtUnixSec == tok.expiresAtUnixSec);
        fuzzRequire(reparsed.value().nonce == tok.nonce);
        fuzzRequire(reparsed.value().signatureHex == tok.signatureHex);

        // Must never crash on arbitrary PEM/signature content.
        (void)tok.verifySignature();

        // Expiry boundary invariants.
        if (tok.expiresAtUnixSec <= 0) {
            fuzzRequire(tok.isExpired(0));
            fuzzRequire(tok.isExpired(std::numeric_limits<std::int64_t>::min()));
            fuzzRequire(tok.isExpired(std::numeric_limits<std::int64_t>::max()));
        } else {
            fuzzRequire(tok.isExpired(tok.expiresAtUnixSec));
            fuzzRequire(!tok.isExpired(tok.expiresAtUnixSec - 1));
        }

        // SAS derivation on both valid joiner PEM and arbitrary fuzzed bytes.
        for (std::string_view candidateKey : {std::string_view(joinerPubKeyPem), rawText}) {
            auto sas1 = deriveConfirmationCode(tok, candidateKey);
            auto sas2 = deriveConfirmationCode(tok, candidateKey);
            fuzzRequire(sas1.has_value() == sas2.has_value());
            if (sas1.has_value()) {
                fuzzRequire(sas1.value() == sas2.value());
                fuzzRequire(isSixDigitSas(sas1.value()));
            }
        }
    }

    // 3. Direct RuntimeTrustStore JSON parsing on arbitrary bytes.
    if (auto store = RuntimeTrustStore::fromJsonString(rawText); store.has_value()) {
        const std::string dumped = store.value().toJsonString();
        auto reparsed = RuntimeTrustStore::fromJsonString(dumped);
        fuzzRequire(reparsed.has_value());
        fuzzRequire(reparsed.value().listPeers().size() == store.value().listPeers().size());
        for (const auto& peer : reparsed.value().listPeers()) {
            if (peer.role == SyncRole::Reader) {
                fuzzRequire(reparsed.value().authorizeRecord(peer.nodeId, 0) ==
                            TrustDecision::ReaderWriteRejected);
                fuzzRequire(reparsed.value().authorizeRecord(peer.nodeId, 1) ==
                            TrustDecision::ReaderWriteRejected);
            } else if (peer.revoked &&
                       peer.revokedAfterCounter < std::numeric_limits<std::uint64_t>::max()) {
                fuzzRequire(
                    reparsed.value().authorizeRecord(peer.nodeId, peer.revokedAfterCounter + 1) ==
                    TrustDecision::Revoked);
            }
        }
    }
}

void fuzzInviteRegistryLifecycle(ByteCursor& cursor, std::string_view rawText) {
    const auto& keys = cachedKeyPairs();
    const auto& inviter = keys[0];
    const auto& joiner = keys[1];

    std::string corpusId = cursor.takeAsciiId(48);
    if (corpusId.empty()) {
        corpusId = "fuzz-corpus";
    }
    const std::uint64_t epoch = cursor.takeU64();
    const std::int64_t ttlSec = static_cast<std::int64_t>(cursor.takeU8(60)) + 1;
    std::atomic<std::int64_t> fakeNow{1700000000};

    InviteRegistry registry(corpusId, epoch, std::chrono::seconds{ttlSec},
                            [&] { return fakeNow.load(); });

    const std::string inviterNodeId = "inviter-node-1";
    if ((cursor.takeU8() & 1U) != 0U) {
        auto added = registry.addTrustedInviter(inviterNodeId, inviter.publicKeyPem);
        fuzzRequire(added.has_value());
    }

    // An arbitrary unissued wire string must never be accepted by a fresh registry.
    auto unissued = registry.verifyAndConsume(rawText);
    fuzzRequire(!unissued.has_value());

    const SyncRole role = (cursor.takeU8() & 1U) == 0U ? SyncRole::Writer : SyncRole::Reader;
    const std::uint8_t mode = cursor.takeU8();
    std::optional<std::chrono::seconds> ttlOverride;
    if ((mode & 0x04U) != 0U) {
        ttlOverride = std::chrono::seconds{static_cast<std::int64_t>(cursor.takeU8(30)) + 1};
    }

    auto issued = registry.issue(inviterNodeId, inviter.privateKeyPem, inviter.publicKeyPem, role,
                                 ttlOverride);
    if (!issued.has_value()) {
        return;
    }

    const auto& token = issued.value();
    fuzzRequire(token.verifySignature());
    fuzzRequire(registry.activeCount() == 1);

    // Wire round-trip preserves signature validity.
    auto wire = token.toTokenString();
    fuzzRequire(wire.has_value());
    auto decoded = SyncInviteToken::fromTokenString(wire.value());
    fuzzRequire(decoded.has_value());
    fuzzRequire(decoded.value().verifySignature());

    // SAS derivation with valid joiner key must succeed and produce 6 digits.
    auto validSas = deriveConfirmationCode(token, joiner.publicKeyPem);
    fuzzRequire(validSas.has_value() && isSixDigitSas(validSas.value()));

    // SAS derivation on arbitrary fuzzed bytes must never crash.
    const std::string fuzzedPub = cursor.takeString(128);
    if (auto arbitrarySas = deriveConfirmationCode(token, fuzzedPub); arbitrarySas.has_value()) {
        fuzzRequire(isSixDigitSas(arbitrarySas.value()));
    }

    // Tampered token (flipped role or signature nibble) must never verify or redeem.
    auto tampered = token;
    if ((mode & 0x08U) != 0U) {
        tampered.role = (tampered.role == SyncRole::Writer) ? SyncRole::Reader : SyncRole::Writer;
    } else if (!tampered.signatureHex.empty()) {
        tampered.signatureHex[0] = (tampered.signatureHex[0] == '0') ? '1' : '0';
    }
    fuzzRequire(!tampered.verifySignature());
    fuzzRequire(!registry.verifyAndConsume(tampered).has_value());

    switch (mode & 0x03U) {
        case 0: {
            // Single-use consumption + replay rejection.
            auto first = registry.verifyAndConsume(wire.value());
            fuzzRequire(first.has_value());
            fuzzRequire(first.value().role == role);
            fuzzRequire(registry.activeCount() == 0);
            auto replay = registry.verifyAndConsume(wire.value());
            fuzzRequire(!replay.has_value());
            fuzzRequire(replay.error().code == yams::ErrorCode::Unauthorized);
            break;
        }
        case 1: {
            // Exact expiry boundary rejection + pruning.
            fakeNow.store(token.expiresAtUnixSec);
            fuzzRequire(registry.activeCount() == 0);
            auto expired = registry.verifyAndConsume(token);
            fuzzRequire(!expired.has_value());
            fuzzRequire(expired.error().code == yams::ErrorCode::Unauthorized);
            fuzzRequire(registry.pruneExpired() >= 1);
            break;
        }
        case 2: {
            // Explicit revocation is idempotent and prevents redemption.
            fuzzRequire(registry.revoke(token.nonce));
            fuzzRequire(!registry.revoke(token.nonce));
            fuzzRequire(registry.activeCount() == 0);
            auto revoked = registry.verifyAndConsume(token);
            fuzzRequire(!revoked.has_value());
            fuzzRequire(revoked.error().code == yams::ErrorCode::Unauthorized);
            break;
        }
        default: {
            // Mismatched inviter binding rejected.
            auto wrongInviter = token;
            wrongInviter.inviterNodeId = "other-node";
            fuzzRequire(!registry.verifyAndConsume(wrongInviter).has_value());
            break;
        }
    }
}

struct ModelPeer {
    SyncRole role{SyncRole::Reader};
    bool revoked{false};
    std::uint64_t revokedAfterCounter{0};
};

void fuzzRuntimeTrustStore(ByteCursor& cursor) {
    // Local publish gate invariants.
    fuzzRequire(!RuntimeTrustStore::canLocalPublish(SyncRole::Reader));
    fuzzRequire(RuntimeTrustStore::canLocalPublish(SyncRole::Writer));

    const auto& keys = cachedKeyPairs();
    static constexpr std::array<std::string_view, 4> kPeerIds = {"peer-a", "peer-b", "peer-c",
                                                                 "peer-d"};

    RuntimeTrustStore store;
    std::map<std::string, ModelPeer> model;

    constexpr std::size_t kMaxOps = 16;
    for (std::size_t step = 0; step < kMaxOps && !cursor.empty(); ++step) {
        const std::uint8_t op = cursor.takeU8();
        const std::string peerId(kPeerIds[op % kPeerIds.size()]);
        const std::uint8_t kind = (op >> 2U) & 0x03U;

        if (kind == 0) {
            // Enroll/update with valid key or fuzzed invalid PEM.
            const SyncRole role = (op & 0x10U) == 0U ? SyncRole::Writer : SyncRole::Reader;
            const bool useInvalidPem = (op & 0x20U) != 0U;
            const std::string pem =
                useInvalidPem ? cursor.takeString(96) : keys[step % keys.size()].publicKeyPem;
            auto res = store.enrollPeer(peerId, pem, role);
            if (res.has_value()) {
                model[peerId] = ModelPeer{.role = role, .revoked = false, .revokedAfterCounter = 0};
                auto lookedUp = store.getPeer(peerId);
                fuzzRequire(lookedUp.has_value());
                fuzzRequire(lookedUp->role == role);
                fuzzRequire(!lookedUp->revoked);
            } else if (!useInvalidPem) {
                fuzzRequire(false);
            }
        } else if (kind == 1) {
            // Revoke by counter (must be monotonic).
            const std::uint64_t cutoff = cursor.takeU64();
            auto res = store.revokePeer(peerId, cutoff);
            auto it = model.find(peerId);
            if (it == model.end()) {
                fuzzRequire(!res.has_value());
            } else {
                fuzzRequire(res.has_value());
                if (it->second.revoked) {
                    it->second.revokedAfterCounter =
                        std::min(it->second.revokedAfterCounter, cutoff);
                } else {
                    it->second.revoked = true;
                    it->second.revokedAfterCounter = cutoff;
                }
                auto lookedUp = store.getPeer(peerId);
                fuzzRequire(lookedUp.has_value());
                fuzzRequire(lookedUp->revoked);
                fuzzRequire(lookedUp->revokedAfterCounter == it->second.revokedAfterCounter);
            }
        } else if (kind == 2) {
            // Authorize record at arbitrary counter and verify against model.
            const std::uint64_t counter = cursor.takeU64();
            const TrustDecision decision = store.authorizeRecord(peerId, counter);
            auto it = model.find(peerId);
            if (it == model.end()) {
                fuzzRequire(decision == TrustDecision::Unauthorized);
            } else if (it->second.role == SyncRole::Reader) {
                fuzzRequire(decision == TrustDecision::ReaderWriteRejected);
            } else if (it->second.revoked && counter > it->second.revokedAfterCounter) {
                fuzzRequire(decision == TrustDecision::Revoked);
            } else {
                fuzzRequire(decision == TrustDecision::Allowed);
            }
        } else {
            // JSON persistence round-trip preserves all peer records and decisions.
            const std::string jsonText = store.toJsonString();
            auto restored = RuntimeTrustStore::fromJsonString(jsonText);
            fuzzRequire(restored.has_value());
            fuzzRequire(restored.value().listPeers().size() == model.size());
            for (const auto& [id, expected] : model) {
                const std::uint64_t probe =
                    expected.revokedAfterCounter < std::numeric_limits<std::uint64_t>::max()
                        ? expected.revokedAfterCounter + 1
                        : expected.revokedAfterCounter;
                fuzzRequire(restored.value().authorizeRecord(id, probe) ==
                            store.authorizeRecord(id, probe));
            }
        }
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (data == nullptr || size > std::size_t{64} * 1024) {
        return 0;
    }

    const std::string_view rawText(reinterpret_cast<const char*>(data), size);
    const auto& keys = cachedKeyPairs();

    fuzzInviteParsingAndSas(rawText, keys[1].publicKeyPem);

    ByteCursor cursor(data, size);
    fuzzInviteRegistryLifecycle(cursor, rawText);
    fuzzRuntimeTrustStore(cursor);
    return 0;
}
