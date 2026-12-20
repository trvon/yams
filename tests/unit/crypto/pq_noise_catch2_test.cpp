// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>
#include <yams/crypto/pq_noise.h>

#include <array>
#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace yams;
using namespace yams::crypto;

namespace {

std::vector<std::uint8_t> toBytes(std::string_view text) {
    return {reinterpret_cast<const std::uint8_t*>(text.data()),
            reinterpret_cast<const std::uint8_t*>(text.data()) + text.size()};
}

} // namespace

TEST_CASE("PQNoise HybridPublicKey wire serialization", "[crypto][pq_noise]") {
    HybridPublicKey orig{};
    for (std::size_t i = 0; i < orig.x25519.size(); ++i) {
        orig.x25519[i] = static_cast<std::uint8_t>(i & 0xFFu);
    }
    for (std::size_t i = 0; i < orig.mlKem768.size(); ++i) {
        orig.mlKem768[i] = static_cast<std::uint8_t>((i * 7 + 3) & 0xFFu);
    }

    const auto wire = orig.toBytes();
    REQUIRE(wire.size() == kHybridPublicKeySize);
    REQUIRE(wire.size() == 1216);

    auto decoded = HybridPublicKey::fromBytes(wire);
    REQUIRE(decoded.has_value());
    REQUIRE(decoded.value() == orig);

    std::vector<std::uint8_t> tooShort(1215, 0);
    auto badShort = HybridPublicKey::fromBytes(tooShort);
    REQUIRE_FALSE(badShort.has_value());
    REQUIRE(badShort.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("PQNoise HybridStaticKeyPair generation and serialization", "[crypto][pq_noise]") {
    if (!isPqNoiseSupported()) {
        auto kp = HybridStaticKeyPair::generate();
        REQUIRE_FALSE(kp.has_value());
        REQUIRE(kp.error().code == ErrorCode::NotSupported);
        return;
    }

    auto kpRes = HybridStaticKeyPair::generate();
    REQUIRE(kpRes.has_value());
    REQUIRE(kpRes.value().valid());

    const auto privWire = kpRes.value().serializePrivate();
    REQUIRE(privWire.size() == kHybridPrivateKeySize);
    REQUIRE(privWire.size() == 2432);

    auto restoredRes = HybridStaticKeyPair::fromPrivateBytes(privWire);
    REQUIRE(restoredRes.has_value());
    REQUIRE(restoredRes.value().valid());
    REQUIRE(restoredRes.value().publicKey() == kpRes.value().publicKey());

    std::vector<std::uint8_t> badLen(100, 0);
    auto badRes = HybridStaticKeyPair::fromPrivateBytes(badLen);
    REQUIRE_FALSE(badRes.has_value());
    REQUIRE(badRes.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("PQNoise PQKK 1-RTT handshake round-trip and wire sizes", "[crypto][pq_noise]") {
    if (!isPqNoiseSupported()) {
        auto kp = HybridStaticKeyPair::generate();
        REQUIRE_FALSE(kp.has_value());
        REQUIRE(kp.error().code == ErrorCode::NotSupported);
        return;
    }

    auto initStatic = HybridStaticKeyPair::generate();
    auto respStatic = HybridStaticKeyPair::generate();
    REQUIRE(initStatic.has_value());
    REQUIRE(respStatic.has_value());

    // Round-trip public keys through 1,216 B wire format.
    auto initPubWire = initStatic.value().publicKey().toBytes();
    auto respPubWire = respStatic.value().publicKey().toBytes();
    auto initPub = HybridPublicKey::fromBytes(initPubWire);
    auto respPub = HybridPublicKey::fromBytes(respPubWire);
    REQUIRE(initPub.has_value());
    REQUIRE(respPub.has_value());

    // Initiator -> msg1 (2,320 B)
    PqNoiseInitiator initiator;
    auto msg1Res = initiator.createMessage1(initStatic.value(), respPub.value());
    REQUIRE(msg1Res.has_value());
    REQUIRE(msg1Res.value().size() == 2320);
    REQUIRE(msg1Res.value().size() == kPqkkMessage1Size);

    // Responder -> processes msg1, produces msg2 (2,224 B) + TransportState
    auto respRes = PqNoiseResponder::processMessage1AndCreateMessage2(
        respStatic.value(), initPub.value(), msg1Res.value());
    REQUIRE(respRes.has_value());
    REQUIRE(respRes.value().message2.size() == 2224);
    REQUIRE(respRes.value().message2.size() == kPqkkMessage2Size);
    REQUIRE(msg1Res.value().size() + respRes.value().message2.size() == 4544);

    // Initiator -> processes msg2, derives TransportState
    auto initTransportRes = initiator.processMessage2(respRes.value().message2);
    REQUIRE(initTransportRes.has_value());

    // Reusing initiator after completion must fail (ephemeral state zeroized).
    auto replayMsg2 = initiator.processMessage2(respRes.value().message2);
    REQUIRE_FALSE(replayMsg2.has_value());
    REQUIRE(replayMsg2.error().code == ErrorCode::InvalidState);

    auto& initTransport = initTransportRes.value();
    auto& respTransport = respRes.value().transport;

    REQUIRE(initTransport.valid());
    REQUIRE(respTransport.valid());
    REQUIRE(initTransport.handshakeHash() == respTransport.handshakeHash());
    REQUIRE(initTransport.txKey() == respTransport.rxKey());
    REQUIRE(initTransport.rxKey() == respTransport.txKey());
    REQUIRE(initTransport.txKey() != initTransport.rxKey());
}

TEST_CASE("PQNoise bidirectional transport framing, monotonic nonces, and replay rejection",
          "[crypto][pq_noise]") {
    if (!isPqNoiseSupported()) {
        return;
    }

    auto initStatic = HybridStaticKeyPair::generate();
    auto respStatic = HybridStaticKeyPair::generate();
    REQUIRE(initStatic.has_value());
    REQUIRE(respStatic.has_value());

    PqNoiseInitiator initiator;
    auto msg1 = initiator.createMessage1(initStatic.value(), respStatic.value().publicKey());
    REQUIRE(msg1.has_value());
    auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
        respStatic.value(), initStatic.value().publicKey(), msg1.value());
    REQUIRE(respOut.has_value());
    auto initTransport = initiator.processMessage2(respOut.value().message2);
    REQUIRE(initTransport.has_value());

    auto& iSession = initTransport.value();
    auto& rSession = respOut.value().transport;

    const auto payload = toBytes("identical-plaintext-payload");
    const auto aad = toBytes("frame-header-v1");

    // Send 3 identical messages Initiator -> Responder; ciphertexts must all differ due to nonces.
    std::vector<std::vector<std::uint8_t>> i2rFrames;
    for (std::uint64_t seq = 0; seq < 3; ++seq) {
        REQUIRE(iSession.txNonce() == seq);
        auto ct = iSession.encryptFrame(payload, aad);
        REQUIRE(ct.has_value());
        REQUIRE(ct.value().size() == payload.size() + kAeadTagSize);
        REQUIRE(iSession.txNonce() == seq + 1);
        i2rFrames.push_back(std::move(ct.value()));
    }
    REQUIRE(i2rFrames[0] != i2rFrames[1]);
    REQUIRE(i2rFrames[1] != i2rFrames[2]);
    REQUIRE(i2rFrames[0] != i2rFrames[2]);

    for (std::uint64_t seq = 0; seq < 3; ++seq) {
        REQUIRE(rSession.rxNonce() == seq);
        auto pt = rSession.decryptFrame(i2rFrames[seq], aad);
        REQUIRE(pt.has_value());
        REQUIRE(pt.value() == payload);
        REQUIRE(rSession.rxNonce() == seq + 1);
    }

    // Replaying frame 0 must fail because rxNonce has advanced to 3.
    auto replay = rSession.decryptFrame(i2rFrames[0], aad);
    REQUIRE_FALSE(replay.has_value());
    REQUIRE(replay.error().code == ErrorCode::Unauthorized);
    REQUIRE(rSession.rxNonce() == 3);

    // Responder -> Initiator including empty plaintext frame.
    const std::vector<std::uint8_t> emptyPt{};
    auto rFrame0 = rSession.encryptFrame(emptyPt, aad);
    REQUIRE(rFrame0.has_value());
    REQUIRE(rFrame0.value().size() == kAeadTagSize);
    auto iDec0 = iSession.decryptFrame(rFrame0.value(), aad);
    REQUIRE(iDec0.has_value());
    REQUIRE(iDec0.value().empty());

    const auto replyPayload = toBytes("ack-from-responder");
    auto rFrame1 = rSession.encryptFrame(replyPayload);
    REQUIRE(rFrame1.has_value());
    auto iDec1 = iSession.decryptFrame(rFrame1.value());
    REQUIRE(iDec1.has_value());
    REQUIRE(iDec1.value() == replyPayload);
    REQUIRE(rSession.txNonce() == 2);
    REQUIRE(iSession.rxNonce() == 2);
}

TEST_CASE("PQNoise negative security tests", "[crypto][pq_noise]") {
    if (!isPqNoiseSupported()) {
        return;
    }

    auto initStatic = HybridStaticKeyPair::generate();
    auto respStatic = HybridStaticKeyPair::generate();
    auto wrongStatic = HybridStaticKeyPair::generate();
    REQUIRE(initStatic.has_value());
    REQUIRE(respStatic.has_value());
    REQUIRE(wrongStatic.has_value());

    SECTION("Wrong responder static key fails msg1 authentication") {
        PqNoiseInitiator initiator;
        // Initiator encrypts to wrongStatic instead of respStatic.
        auto msg1 = initiator.createMessage1(initStatic.value(), wrongStatic.value().publicKey());
        REQUIRE(msg1.has_value());

        auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
            respStatic.value(), initStatic.value().publicKey(), msg1.value());
        REQUIRE_FALSE(respOut.has_value());
        REQUIRE(respOut.error().code == ErrorCode::Unauthorized);
    }

    SECTION("Wrong initiator static key expected by responder fails msg1 authentication") {
        PqNoiseInitiator initiator;
        auto msg1 = initiator.createMessage1(initStatic.value(), respStatic.value().publicKey());
        REQUIRE(msg1.has_value());

        auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
            respStatic.value(), wrongStatic.value().publicKey(), msg1.value());
        REQUIRE_FALSE(respOut.has_value());
        REQUIRE(respOut.error().code == ErrorCode::Unauthorized);
    }

    SECTION("Tampered msg1 fails authentication") {
        PqNoiseInitiator initiator;
        auto msg1 = initiator.createMessage1(initStatic.value(), respStatic.value().publicKey());
        REQUIRE(msg1.has_value());

        // Flip a byte in e_x, ct_rs, and tag1.
        for (std::size_t pos :
             {std::size_t{0}, std::size_t{32 + 1184 + 10}, msg1.value().size() - 1}) {
            auto tampered = msg1.value();
            tampered[pos] ^= 0x01u;
            auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
                respStatic.value(), initStatic.value().publicKey(), tampered);
            REQUIRE_FALSE(respOut.has_value());
            REQUIRE(respOut.error().code == ErrorCode::Unauthorized);
        }

        // Truncated msg1 fails with InvalidArgument.
        auto truncated = std::span<const std::uint8_t>(msg1.value()).subspan(0, 100);
        auto badLen = PqNoiseResponder::processMessage1AndCreateMessage2(
            respStatic.value(), initStatic.value().publicKey(), truncated);
        REQUIRE_FALSE(badLen.has_value());
        REQUIRE(badLen.error().code == ErrorCode::InvalidArgument);
    }

    SECTION("Tampered msg2 fails authentication") {
        for (std::size_t pos : {std::size_t{0}, std::size_t{32 + 5}, std::size_t{32 + 1088 + 5},
                                kPqkkMessage2Size - 1}) {
            PqNoiseInitiator initiator;
            auto msg1 =
                initiator.createMessage1(initStatic.value(), respStatic.value().publicKey());
            REQUIRE(msg1.has_value());
            auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
                respStatic.value(), initStatic.value().publicKey(), msg1.value());
            REQUIRE(respOut.has_value());

            auto tampered = respOut.value().message2;
            tampered[pos] ^= 0x80u;
            auto initTransport = initiator.processMessage2(tampered);
            REQUIRE_FALSE(initTransport.has_value());
            REQUIRE(initTransport.error().code == ErrorCode::Unauthorized);
        }
    }

    SECTION("Tampered transport frame, wrong AAD, truncated frame, and nonce overflow") {
        PqNoiseInitiator initiator;
        auto msg1 = initiator.createMessage1(initStatic.value(), respStatic.value().publicKey());
        REQUIRE(msg1.has_value());
        auto respOut = PqNoiseResponder::processMessage1AndCreateMessage2(
            respStatic.value(), initStatic.value().publicKey(), msg1.value());
        REQUIRE(respOut.has_value());
        auto initTransport = initiator.processMessage2(respOut.value().message2);
        REQUIRE(initTransport.has_value());

        auto& iSession = initTransport.value();
        auto& rSession = respOut.value().transport;

        const auto pt = toBytes("sensitive-sync-frame");
        const auto aad = toBytes("aad-good");
        const auto wrongAad = toBytes("aad-wrong");

        auto frame = iSession.encryptFrame(pt, aad);
        REQUIRE(frame.has_value());

        // Tampered ciphertext byte.
        auto badCt = frame.value();
        badCt[0] ^= 0x01u;
        auto resBadCt = rSession.decryptFrame(badCt, aad);
        REQUIRE_FALSE(resBadCt.has_value());
        REQUIRE(resBadCt.error().code == ErrorCode::Unauthorized);
        REQUIRE(rSession.rxNonce() == 0);

        // Tampered Poly1305 tag byte.
        auto badTag = frame.value();
        badTag.back() ^= 0x01u;
        auto resBadTag = rSession.decryptFrame(badTag, aad);
        REQUIRE_FALSE(resBadTag.has_value());
        REQUIRE(resBadTag.error().code == ErrorCode::Unauthorized);
        REQUIRE(rSession.rxNonce() == 0);

        // Wrong AAD.
        auto resWrongAad = rSession.decryptFrame(frame.value(), wrongAad);
        REQUIRE_FALSE(resWrongAad.has_value());
        REQUIRE(resWrongAad.error().code == ErrorCode::Unauthorized);
        REQUIRE(rSession.rxNonce() == 0);

        // Truncated frame (< 16 bytes).
        std::vector<std::uint8_t> shortFrame(15, 0);
        auto resShort = rSession.decryptFrame(shortFrame, aad);
        REQUIRE_FALSE(resShort.has_value());
        REQUIRE(resShort.error().code == ErrorCode::InvalidArgument);

        // Original untampered frame still decrypts cleanly at rxNonce == 0.
        auto goodDec = rSession.decryptFrame(frame.value(), aad);
        REQUIRE(goodDec.has_value());
        REQUIRE(goodDec.value() == pt);
        REQUIRE(rSession.rxNonce() == 1);

        // Nonce overflow rejection.
        constexpr auto kMaxNonce = std::numeric_limits<std::uint64_t>::max();
        auto exhausted = TransportState::fromKeys(iSession.txKey(), iSession.rxKey(),
                                                  iSession.handshakeHash(), kMaxNonce, kMaxNonce);
        auto encOverflow = exhausted.encryptFrame(pt, aad);
        REQUIRE_FALSE(encOverflow.has_value());
        REQUIRE(encOverflow.error().code == ErrorCode::ResourceExhausted);
        auto decOverflow = exhausted.decryptFrame(frame.value(), aad);
        REQUIRE_FALSE(decOverflow.has_value());
        REQUIRE(decOverflow.error().code == ErrorCode::ResourceExhausted);
    }

    SECTION("Concurrent encryptFrame produces unique nonces without data races") {
        constexpr std::size_t kThreads = 8;
        constexpr std::size_t kFramesPerThread = 64;
        constexpr std::size_t kTotalFrames = kThreads * kFramesPerThread;

        std::array<std::uint8_t, kAeadKeySize> txKey{};
        std::array<std::uint8_t, kAeadKeySize> rxKey{};
        std::array<std::uint8_t, kHandshakeHashSize> h{};
        txKey.fill(0x42);
        rxKey.fill(0x24);
        h.fill(0x11);

        auto sender = TransportState::fromKeys(txKey, rxKey, h);
        const std::vector<std::uint8_t> samePlaintext = {'s', 'a', 'm', 'e'};

        std::vector<std::vector<std::vector<std::uint8_t>>> perThreadFrames(kThreads);
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (std::size_t t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t]() {
                perThreadFrames[t].reserve(kFramesPerThread);
                for (std::size_t i = 0; i < kFramesPerThread; ++i) {
                    auto enc = sender.encryptFrame(samePlaintext);
                    if (enc.has_value()) {
                        perThreadFrames[t].push_back(std::move(enc.value()));
                    }
                }
            });
        }
        for (auto& w : workers) {
            w.join();
        }

        CHECK(sender.txNonce() == kTotalFrames);

        std::set<std::vector<std::uint8_t>> uniqueFrames;
        for (const auto& bucket : perThreadFrames) {
            REQUIRE(bucket.size() == kFramesPerThread);
            for (const auto& f : bucket) {
                uniqueFrames.insert(f);
            }
        }
        // Identical plaintext encrypted under distinct nonces must yield kTotalFrames distinct
        // ciphertexts+tags (no nonce reuse).
        CHECK(uniqueFrames.size() == kTotalFrames);
    }
}
