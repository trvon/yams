// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include "../../common/test_helpers_catch2.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#include <sys/stat.h>
#endif

#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/memory_sync/pairing_uri.h>

namespace {

std::vector<std::uint8_t> toBytes(std::string_view text) {
    return std::vector<std::uint8_t>(text.begin(), text.end());
}

std::string readFileString(const std::filesystem::path& path) {
    std::ifstream ifs(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>());
}

using TempDirGuard = yams::test::TempDirGuard;

} // namespace

TEST_CASE("hexEncode and hexDecode cover valid and invalid inputs", "[crypto][shared_primitives]") {
    using namespace yams::crypto;

    CHECK(hexEncode({}).empty());
    const auto emptyDec = hexDecode("");
    REQUIRE(emptyDec.has_value());
    CHECK(emptyDec->empty());

    const std::array<std::uint8_t, 5> sample{0x00, 0x0a, 0x1f, 0xab, 0xff};
    CHECK(hexEncode(sample) == "000a1fabff");

    const auto lower = hexDecode("000a1fabff", false);
    REQUIRE(lower.has_value());
    CHECK(*lower == std::vector<std::uint8_t>(sample.begin(), sample.end()));

    const auto upperAllowed = hexDecode("000A1FABFF", true);
    REQUIRE(upperAllowed.has_value());
    CHECK(*upperAllowed == std::vector<std::uint8_t>(sample.begin(), sample.end()));

    CHECK_FALSE(hexDecode("000A1FABFF", false).has_value());
    CHECK_FALSE(hexDecode("abc").has_value());
    CHECK_FALSE(hexDecode("zz").has_value());
}

TEST_CASE("base64UrlEncode and strict base64UrlDecode enforce RFC 4648 section 5",
          "[crypto][shared_primitives]") {
    using namespace yams::crypto;

    CHECK(base64UrlEncode(std::string_view{}).empty());
    const auto emptyDec = base64UrlDecode("");
    REQUIRE(emptyDec.has_value());
    CHECK(emptyDec->empty());

    // RFC 4648 test vectors without '=' padding.
    CHECK(base64UrlEncode("f") == "Zg");
    CHECK(base64UrlEncode("fo") == "Zm8");
    CHECK(base64UrlEncode("foo") == "Zm9v");
    CHECK(base64UrlEncode("foob") == "Zm9vYg");
    CHECK(base64UrlEncode("fooba") == "Zm9vYmE");
    CHECK(base64UrlEncode("foobar") == "Zm9vYmFy");

    // URL-safe alphabet check ('-' and '_' instead of '+' and '/').
    const std::array<std::uint8_t, 3> urlChars{0xFB, 0xFF, 0xBF};
    const std::string encoded = base64UrlEncode(urlChars);
    CHECK(encoded == "-_-_");
    const auto decoded = base64UrlDecode(encoded);
    REQUIRE(decoded.has_value());
    CHECK(*decoded == std::vector<std::uint8_t>(urlChars.begin(), urlChars.end()));

    // Round-trip various lengths.
    for (std::string_view input : {"f", "fo", "foo", "foob", "fooba", "foobar"}) {
        const auto enc = base64UrlEncode(input);
        const auto dec = base64UrlDecode(enc);
        REQUIRE(dec.has_value());
        CHECK(*dec == toBytes(input));
    }

    // Reject '=' padding.
    CHECK_FALSE(base64UrlDecode("Zg==").has_value());
    CHECK_FALSE(base64UrlDecode("Zm8=").has_value());

    // Reject non-zero trailing bits (canonical "Zg" has v1='g'=32 (0b100000); 'h'=33 has bit 0
    // set).
    CHECK_FALSE(base64UrlDecode("Zh").has_value());
    // Canonical "Zm8" has v2='8'=60 (0b111100); '9'=61 has bit 0 set.
    CHECK_FALSE(base64UrlDecode("Zm9").has_value());

    // Reject invalid length (len % 4 == 1) and non-base64url chars.
    CHECK_FALSE(base64UrlDecode("A").has_value());
    CHECK_FALSE(base64UrlDecode("ABCDE").has_value());
    CHECK_FALSE(base64UrlDecode("+/+/").has_value());
    CHECK_FALSE(base64UrlDecode("Zm 9v").has_value());
}

TEST_CASE("base64Encode and base64Decode enforce RFC 4648 section 4",
          "[crypto][shared_primitives]") {
    using namespace yams::crypto;

    CHECK(base64Encode(std::span<const std::uint8_t>{}).empty());
    CHECK(base64Encode(std::span<const std::byte>{}).empty());
    const auto emptyDec = base64Decode("");
    REQUIRE(emptyDec.has_value());
    CHECK(emptyDec->empty());

    // RFC 4648 §10 test vectors with '=' padding.
    auto encStr = [](std::string_view s) {
        return base64Encode(std::as_bytes(std::span<const char>(s.data(), s.size())));
    };
    CHECK(encStr("f") == "Zg==");
    CHECK(encStr("fo") == "Zm8=");
    CHECK(encStr("foo") == "Zm9v");
    CHECK(encStr("foob") == "Zm9vYg==");
    CHECK(encStr("fooba") == "Zm9vYmE=");
    CHECK(encStr("foobar") == "Zm9vYmFy");

    // Standard alphabet uses '+' and '/'.
    const std::array<std::uint8_t, 3> stdChars{0xFB, 0xFF, 0xBF};
    const std::string encoded = base64Encode(std::span<const std::uint8_t>(stdChars));
    CHECK(encoded == "+/+/");
    const auto decoded = base64Decode(encoded);
    REQUIRE(decoded.has_value());
    REQUIRE(decoded->size() == 3);
    CHECK(std::to_integer<std::uint8_t>((*decoded)[0]) == 0xFB);
    CHECK(std::to_integer<std::uint8_t>((*decoded)[1]) == 0xFF);
    CHECK(std::to_integer<std::uint8_t>((*decoded)[2]) == 0xBF);

    // Round-trip various lengths (including whitespace-bearing inputs).
    for (std::string_view input : {"f", "fo", "foo", "foob", "fooba", "foobar"}) {
        const auto enc = encStr(input);
        const auto dec = base64Decode(enc);
        REQUIRE(dec.has_value());
        REQUIRE(dec->size() == input.size());
        for (std::size_t i = 0; i < input.size(); ++i) {
            CHECK(std::to_integer<char>((*dec)[i]) == input[i]);
        }
    }
    const auto wsDec = base64Decode(" Zm\r\n9v\tYmFy ");
    REQUIRE(wsDec.has_value());
    REQUIRE(wsDec->size() == 6);
    CHECK(std::string(reinterpret_cast<const char*>(wsDec->data()), wsDec->size()) == "foobar");

    // Reject malformed length, invalid characters, and misplaced padding.
    CHECK_FALSE(base64Decode("Zg").has_value());
    CHECK_FALSE(base64Decode("A").has_value());
    CHECK_FALSE(base64Decode("ABC").has_value());
    CHECK_FALSE(base64Decode("Zm9!").has_value());
    CHECK_FALSE(base64Decode("-_-_").has_value());
    CHECK_FALSE(base64Decode("====").has_value());
    CHECK_FALSE(base64Decode("Z===").has_value());
    CHECK_FALSE(base64Decode("Z=9v").has_value());
    CHECK_FALSE(base64Decode("Zm==Zm9v").has_value());
}

TEST_CASE("sha256Raw, hmacSha256, and hkdfSha256 match RFC test vectors",
          "[crypto][shared_primitives]") {
    using namespace yams::crypto;

    // SHA-256 NIST vectors.
    const auto emptyHash = sha256Raw(std::string_view{""});
    REQUIRE(emptyHash.has_value());
    CHECK(hexEncode(emptyHash.value()) ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");

    const auto abcHash = sha256Raw(std::string_view{"abc"});
    REQUIRE(abcHash.has_value());
    CHECK(hexEncode(abcHash.value()) ==
          "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

    // HMAC-SHA256 RFC 4231 Test Case 2 ("Jefe", "what do ya want for nothing?").
    const auto key = toBytes("Jefe");
    const auto msg = toBytes("what do ya want for nothing?");
    const auto mac = hmacSha256(key, msg);
    REQUIRE(mac.has_value());
    CHECK(hexEncode(mac.value()) ==
          "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");

    // HKDF-SHA256 RFC 5869 Test Case 1.
    const auto ikm = hexDecode("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b");
    const auto salt = hexDecode("000102030405060708090a0b0c");
    const auto info = hexDecode("f0f1f2f3f4f5f6f7f8f9");
    REQUIRE(ikm.has_value());
    REQUIRE(salt.has_value());
    REQUIRE(info.has_value());

    const auto okm = hkdfSha256(*ikm, *salt, *info, 42);
    REQUIRE(okm.has_value());
    CHECK(hexEncode(okm.value()) ==
          "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865");

    // Empty salt and info must succeed; outLen=0 and outLen>8160 must fail.
    const auto okmEmptySalt = hkdfSha256(*ikm, {}, {}, 32);
    REQUIRE(okmEmptySalt.has_value());
    CHECK(okmEmptySalt.value().size() == 32);

    CHECK_FALSE(hkdfSha256(*ikm, *salt, *info, 0).has_value());
    CHECK_FALSE(hkdfSha256(*ikm, *salt, *info, 255 * 32 + 1).has_value());
}

TEST_CASE("randomBytes, constantTimeEqual, and ScopedCleanse", "[crypto][shared_primitives]") {
    using namespace yams::crypto;

    CHECK(randomBytes({}).has_value());

    std::array<std::uint8_t, 32> bufA{};
    std::array<std::uint8_t, 32> bufB{};
    REQUIRE(randomBytes(bufA).has_value());
    REQUIRE(randomBytes(bufB).has_value());
    CHECK_FALSE(constantTimeEqual(bufA, bufB));
    CHECK(constantTimeEqual(bufA, bufA));

    CHECK(constantTimeEqual(std::string_view{""}, std::string_view{""}));
    CHECK(constantTimeEqual(std::string_view{"secret-token"}, std::string_view{"secret-token"}));
    CHECK_FALSE(
        constantTimeEqual(std::string_view{"secret-token"}, std::string_view{"secret-tokeN"}));
    CHECK_FALSE(constantTimeEqual(std::string_view{"short"}, std::string_view{"shorter"}));

    std::array<std::uint8_t, 16> secretBytes{};
    secretBytes.fill(0xA5);
    std::string secretStr = "super-secret-key";
    {
        ScopedCleanse guardBytes{std::span<std::uint8_t>(secretBytes)};
        ScopedCleanse guardStr{secretStr};
    }
    CHECK(
        std::all_of(secretBytes.begin(), secretBytes.end(), [](std::uint8_t b) { return b == 0; }));
    CHECK(std::all_of(secretStr.begin(), secretStr.end(), [](char c) { return c == '\0'; }));

    // Vector reallocation safety: ScopedCleanse tracks the vector by reference, not a stale span.
    std::vector<std::uint8_t> secretVec = {0xAA, 0xBB};
    const auto* initialPtr = secretVec.data();
    {
        ScopedCleanse guardVec{secretVec};
        secretVec.assign(4096, 0xCC);
        CHECK(secretVec.data() != initialPtr);
    }
    CHECK(secretVec.size() == 4096);
    CHECK(std::all_of(secretVec.begin(), secretVec.end(), [](std::uint8_t b) { return b == 0; }));

    // String clear() before scope exit still cleanses full capacity without UB.
    std::string clearedStr(64, 'X');
    const std::size_t capBeforeClear = clearedStr.capacity();
    {
        ScopedCleanse guardCleared{clearedStr};
        clearedStr.clear();
    }
    CHECK(clearedStr.empty());
    CHECK(clearedStr.capacity() == capBeforeClear);
    // Re-expand within capacity without reallocating and verify no leftover 'X' bytes remain.
    clearedStr.resize(64, '\0');
    CHECK(std::all_of(clearedStr.begin(), clearedStr.end(), [](char c) { return c == '\0'; }));

    static_assert(!std::is_constructible_v<ScopedCleanse, std::vector<std::uint8_t>&&>);
    static_assert(!std::is_constructible_v<ScopedCleanse, std::vector<std::byte>&&>);
    static_assert(!std::is_constructible_v<ScopedCleanse, std::string&&>);
}

TEST_CASE("isValidUtf8 validates well-formed sequences and rejects malformed ones",
          "[common][shared_primitives]") {
    using namespace yams::common;

    CHECK(isValidUtf8(""));
    CHECK(isValidUtf8("hello world 123"));
    CHECK(isValidUtf8("\xC3\xA9"));         // U+00E9 'é'
    CHECK(isValidUtf8("\xE2\x82\xAC"));     // U+20AC '€'
    CHECK(isValidUtf8("\xF0\x9F\x9A\x80")); // U+1F680 '🚀'

    CHECK_FALSE(isValidUtf8("\x80"));             // stray continuation
    CHECK_FALSE(isValidUtf8("\xC0\xAF"));         // overlong '/'
    CHECK_FALSE(isValidUtf8("\xED\xA0\x80"));     // UTF-16 surrogate U+D800
    CHECK_FALSE(isValidUtf8("\xF4\x90\x80\x80")); // above U+10FFFF
    CHECK_FALSE(isValidUtf8("\xE2\x82"));         // truncated 3-byte
    CHECK_FALSE(isValidUtf8("ok\xFFtail"));       // invalid byte mid-string
}

TEST_CASE("percentEncode and percentDecode handle RFC 3986 escaping",
          "[common][shared_primitives]") {
    using namespace yams::common;

    CHECK(percentEncode("abcXYZ019-._~") == "abcXYZ019-._~");
    CHECK(percentEncode("a/b c+d?e=f&g=h", true) == "a%2Fb%20c%2Bd%3Fe%3Df%26g%3Dh");
    CHECK(percentEncode("a/b c", false) == "a/b%20c");

    const auto dec1 = percentDecode("a%2Fb%20c%2bd%3Fe%3Df%26g%3Dh", false);
    REQUIRE(dec1.has_value());
    CHECK(*dec1 == "a/b c+d?e=f&g=h");

    const auto decPlusLiteral = percentDecode("hello+world", false);
    REQUIRE(decPlusLiteral.has_value());
    CHECK(*decPlusLiteral == "hello+world");

    const auto decPlusSpace = percentDecode("hello+world", true);
    REQUIRE(decPlusSpace.has_value());
    CHECK(*decPlusSpace == "hello world");

    CHECK_FALSE(percentDecode("%").has_value());
    CHECK_FALSE(percentDecode("%2").has_value());
    CHECK_FALSE(percentDecode("%ZZ").has_value());
}

TEST_CASE("atomicWriteFile creates, overwrites, sets mode, and is symlink-safe",
          "[common][shared_primitives]") {
    using namespace yams::common;

    TempDirGuard dir;
    REQUIRE_FALSE(dir.path().empty());

    const auto target = dir.path() / "state.json";

    // New file write with default restrictive 0600 mode.
    REQUIRE(atomicWriteFile(target, std::string_view{"{\"v\":1}"}).has_value());
    CHECK(readFileString(target) == "{\"v\":1}");

#ifndef _WIN32
    struct stat st{};
    REQUIRE(::lstat(target.c_str(), &st) == 0);
    CHECK((st.st_mode & 0777) == 0600);
#endif

    // Atomic overwrite replaces contents.
    REQUIRE(atomicWriteFile(target, std::string_view{"{\"v\":2,\"ok\":true}"}).has_value());
    CHECK(readFileString(target) == "{\"v\":2,\"ok\":true}");

    // Ensure no leftover temp files remain in the directory.
    int fileCount = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir.path())) {
        (void)entry;
        ++fileCount;
    }
    CHECK(fileCount == 1);

#ifndef _WIN32
    // Symlink safety: writing to a symlink path replaces the symlink itself, leaving the
    // original symlink target untouched.
    const auto realTarget = dir.path() / "real_target.txt";
    const auto linkPath = dir.path() / "link_dest.txt";
    REQUIRE(atomicWriteFile(realTarget, std::string_view{"original"}).has_value());
    REQUIRE(::symlink(realTarget.c_str(), linkPath.c_str()) == 0);

    REQUIRE(atomicWriteFile(linkPath, std::string_view{"replaced"}).has_value());
    CHECK(readFileString(realTarget) == "original");
    CHECK(readFileString(linkPath) == "replaced");

    struct stat linkSt{};
    REQUIRE(::lstat(linkPath.c_str(), &linkSt) == 0);
    CHECK(S_ISREG(linkSt.st_mode));
#endif
}

TEST_CASE("PairingUri format and parse round-trip IPv4, IPv6, roles, and validation",
          "[memory_sync][shared_primitives]") {
    using namespace yams::memory_sync;

    SECTION("IPv4 with mailbox and writer role") {
        PairingUri uri;
        uri.host = "192.168.1.42";
        uri.port = 8443;
        uri.ring = "personal.ring-01_main";
        uri.epoch = 3;
        uri.nodeId = "node-alpha-1";
        uri.pin = "sha256:abcdef0123456789";
        uri.writerPubKey = "ed25519:pub+key/value=";
        uri.token = "yams-invite-v1:abc_123-XYZ";
        uri.role = SyncRole::Writer;
        uri.mailboxUrl = "https://relay.example.com/mbox?id=42&mode=pull";

        const auto formatted = formatPairingUri(uri);
        REQUIRE(formatted.has_value());
        CHECK(formatted.value().starts_with("yams://192.168.1.42:8443?ring="));

        const auto parsed = parsePairingUri(formatted.value());
        REQUIRE(parsed.has_value());
        CHECK(parsed.value().host == uri.host);
        CHECK(parsed.value().port == uri.port);
        CHECK(parsed.value().ring == uri.ring);
        CHECK(parsed.value().epoch == uri.epoch);
        CHECK(parsed.value().nodeId == uri.nodeId);
        CHECK(parsed.value().pin == uri.pin);
        CHECK(parsed.value().writerPubKey == uri.writerPubKey);
        CHECK(parsed.value().token == uri.token);
        CHECK(parsed.value().role == SyncRole::Writer);
        CHECK(parsed.value().mailboxUrl == uri.mailboxUrl);
    }

    SECTION("IPv6 with reader role") {
        PairingUri uri;
        uri.host = "::1";
        uri.port = 9000;
        uri.ring = "work_ring";
        uri.epoch = 1;
        uri.nodeId = "node-beta";
        uri.role = SyncRole::Reader;

        const auto formatted = formatPairingUri(uri);
        REQUIRE(formatted.has_value());
        CHECK(formatted.value().starts_with("yams://[::1]:9000?"));

        const auto parsed = parsePairingUri(formatted.value());
        REQUIRE(parsed.has_value());
        CHECK(parsed.value().host == "::1");
        CHECK(parsed.value().port == 9000);
        CHECK(parsed.value().ring == "work_ring");
        CHECK(parsed.value().epoch == 1);
        CHECK(parsed.value().nodeId == "node-beta");
        CHECK(parsed.value().role == SyncRole::Reader);
        CHECK(parsed.value().mailboxUrl.empty());
    }

    SECTION("Legacy query key aliases parse cleanly") {
        const auto parsed = parsePairingUri(
            "yams://sync.example.com:7443?corpus=legacy-ring&epoch=2&node=n1&token=t1&mailbox="
            "https%3A%2F%2Fm.example.com%2Fb&role=reader");
        REQUIRE(parsed.has_value());
        CHECK(parsed.value().ring == "legacy-ring");
        CHECK(parsed.value().token == "t1");
        CHECK(parsed.value().mailboxUrl == "https://m.example.com/b");
        CHECK(parsed.value().role == SyncRole::Reader);
    }

    SECTION("Rejects invalid rings, schemes, ports, roles, and duplicates") {
        PairingUri badRing;
        badRing.host = "127.0.0.1";
        badRing.port = 8080;
        badRing.ring = "../escape";
        badRing.nodeId = "n1";
        CHECK_FALSE(formatPairingUri(badRing).has_value());

        CHECK_FALSE(parsePairingUri("https://127.0.0.1:8080?ring=ok&node=n1").has_value());
        CHECK_FALSE(parsePairingUri("yams://127.0.0.1:0?ring=ok&node=n1").has_value());
        CHECK_FALSE(parsePairingUri("yams://127.0.0.1:8080?ring=bad/ring&node=n1").has_value());
        CHECK_FALSE(
            parsePairingUri("yams://127.0.0.1:8080?ring=ok&node=n1&role=admin").has_value());
        CHECK_FALSE(
            parsePairingUri("yams://127.0.0.1:8080?ring=ok&corpus=dup&node=n1").has_value());
        CHECK_FALSE(parsePairingUri("yams://127.0.0.1:8080?ring=ok").has_value());
    }
}
