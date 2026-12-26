// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/crypto/ed25519.h>

#include <openssl/evp.h>
#include <openssl/pem.h>

#include <algorithm>
#include <cctype>
#include <string>

namespace {

std::string generateEncryptedEd25519Pem() {
    auto pair = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(pair.has_value());
    auto key = yams::crypto::loadEd25519PrivateKey(pair.value().privateKeyPem);
    REQUIRE(key.has_value());

    BIO* bio = BIO_new(BIO_s_mem());
    REQUIRE(bio != nullptr);
    const char* pass = "test-passphrase";
    const int ok = PEM_write_bio_PKCS8PrivateKey(
        bio, key.value().get(), EVP_aes_256_cbc(), const_cast<char*>(pass),
        static_cast<int>(std::char_traits<char>::length(pass)), nullptr, nullptr);
    REQUIRE(ok == 1);
    char* data = nullptr;
    const long len = BIO_get_mem_data(bio, &data);
    std::string out(data, static_cast<std::size_t>(std::max<long>(0, len)));
    BIO_free(bio);
    return out;
}

std::string generateNonEd25519PrivatePem() {
    EVP_PKEY* raw = EVP_EC_gen("P-256");
    REQUIRE(raw != nullptr);
    BIO* bio = BIO_new(BIO_s_mem());
    REQUIRE(bio != nullptr);
    REQUIRE(PEM_write_bio_PKCS8PrivateKey(bio, raw, nullptr, nullptr, 0, nullptr, nullptr) == 1);
    char* data = nullptr;
    const long len = BIO_get_mem_data(bio, &data);
    std::string out(data, static_cast<std::size_t>(std::max<long>(0, len)));
    BIO_free(bio);
    EVP_PKEY_free(raw);
    return out;
}

} // namespace

TEST_CASE("Ed25519 keygen, export, sign, and verify round-trip", "[crypto][ed25519]") {
    auto pairRes = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(pairRes.has_value());
    const auto& pair = pairRes.value();

    auto privRes = yams::crypto::loadEd25519PrivateKey(pair.privateKeyPem);
    REQUIRE(privRes.has_value());
    auto pubRes = yams::crypto::loadEd25519PublicKey(pair.publicKeyPem);
    REQUIRE(pubRes.has_value());

    auto exportedPub = yams::crypto::exportEd25519PublicKeyPem(privRes.value().get());
    REQUIRE(exportedPub.has_value());
    CHECK(exportedPub.value() == pair.publicKeyPem);

    auto rawFromPriv = yams::crypto::extractEd25519RawPublicKey(privRes.value().get());
    auto rawFromPub = yams::crypto::extractEd25519RawPublicKey(pubRes.value().get());
    REQUIRE(rawFromPriv.has_value());
    REQUIRE(rawFromPub.has_value());
    CHECK(*rawFromPriv == *rawFromPub);

    const std::string payload = "yams-ed25519-security-test-payload";
    auto sigRes = yams::crypto::signEd25519Hex(pair.privateKeyPem, payload);
    REQUIRE(sigRes.has_value());
    const std::string& sigHex = sigRes.value();
    REQUIRE(sigHex.size() == 128);
    CHECK(std::all_of(sigHex.begin(), sigHex.end(),
                      [](unsigned char c) { return std::isdigit(c) || (c >= 'a' && c <= 'f'); }));

    CHECK(yams::crypto::verifyEd25519Hex(pair.publicKeyPem, payload, sigHex));
    CHECK(yams::crypto::verifyEd25519Hex(pubRes.value().get(), payload, sigHex));

    // Tampered payload must fail.
    CHECK_FALSE(yams::crypto::verifyEd25519Hex(pair.publicKeyPem, payload + "!", sigHex));

    // Tampered signature must fail.
    std::string badSig = sigHex;
    badSig[0] = (badSig[0] == '0') ? '1' : '0';
    CHECK_FALSE(yams::crypto::verifyEd25519Hex(pair.publicKeyPem, payload, badSig));

    // Uppercase hex must be rejected (strict lowercase-hex contract).
    std::string upperSig = sigHex;
    for (char& c : upperSig) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    if (upperSig != sigHex) {
        CHECK_FALSE(yams::crypto::verifyEd25519Hex(pair.publicKeyPem, payload, upperSig));
    }

    // Wrong length & null key must fail closed.
    CHECK_FALSE(yams::crypto::verifyEd25519Hex(pair.publicKeyPem, payload, sigHex.substr(0, 64)));
    CHECK_FALSE(yams::crypto::verifyEd25519Hex(static_cast<EVP_PKEY*>(nullptr), payload, sigHex));
    CHECK_FALSE(yams::crypto::extractEd25519RawPublicKey(nullptr).has_value());
    CHECK_FALSE(yams::crypto::exportEd25519PublicKeyPem(nullptr).has_value());
    CHECK_FALSE(yams::crypto::signEd25519Hex(static_cast<EVP_PKEY*>(nullptr), payload).has_value());
}

TEST_CASE("Ed25519 PEM loaders reject encrypted, non-Ed25519, malformed, and oversized inputs",
          "[crypto][ed25519]") {
    CHECK_FALSE(yams::crypto::loadEd25519PrivateKey("").has_value());
    CHECK_FALSE(yams::crypto::loadEd25519PublicKey("").has_value());
    CHECK_FALSE(yams::crypto::loadEd25519PrivateKey("not-a-pem").has_value());
    CHECK_FALSE(yams::crypto::loadEd25519PublicKey("not-a-pem").has_value());

    // Encrypted PEM must fail without prompting.
    const std::string encryptedPem = generateEncryptedEd25519Pem();
    CHECK_FALSE(yams::crypto::loadEd25519PrivateKey(encryptedPem).has_value());

    // Non-Ed25519 (P-256 EC) PEM must be rejected.
    const std::string ecPem = generateNonEd25519PrivatePem();
    CHECK_FALSE(yams::crypto::loadEd25519PrivateKey(ecPem).has_value());

    // Oversized PEM bound enforcement.
    auto pair = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(pair.has_value());
    CHECK_FALSE(yams::crypto::loadEd25519PrivateKey(pair.value().privateKeyPem, 16).has_value());
    CHECK_FALSE(yams::crypto::loadEd25519PublicKey(pair.value().publicKeyPem, 16).has_value());
}
