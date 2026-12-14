#include <array>
#include <cstdlib>
#include <optional>
#include <string>
#include <unordered_set>
#include <catch2/catch_test_macros.hpp>
#include <yams/detection/file_type_detector.h>

#include "../../common/test_helpers_catch2.h"

#include "detection_test_helpers.h"

using namespace yams::detection;
using yams::detection::test_utils::ScopedCurrentPath;
using yams::detection::test_utils::TestDirectory;

namespace {
struct DetectorFixture {
    DetectorFixture() = default;
    ~DetectorFixture() = default;

    FileTypeDetectorConfig configWithCustomPatterns() const {
        FileTypeDetectorConfig config{};
        config.patternsFile = dir.validJson();
        config.useCustomPatterns = true;
        config.useBuiltinPatterns = true;
        return config;
    }

    FileTypeDetectorConfig configWithRepoFallback() const {
        FileTypeDetectorConfig config{};
        auto repoMagic = dir.repoMagicNumbers();
        if (!repoMagic.empty()) {
            config.patternsFile = repoMagic;
            config.useCustomPatterns = true;
        } else {
            config.useCustomPatterns = false;
        }
        config.useBuiltinPatterns = true;
        return config;
    }

    TestDirectory dir{};
    FileTypeDetector& detector = FileTypeDetector::instance();
};
} // namespace

TEST_CASE_METHOD(DetectorFixture, "Initialize succeeds with valid config", "[detection][init]") {
    auto config = configWithCustomPatterns();
    auto result = detector.initialize(config);
    REQUIRE(result);
}

TEST_CASE_METHOD(DetectorFixture, "Initialize uses built-in patterns when file missing",
                 "[detection][init]") {
    auto config = configWithCustomPatterns();
    config.patternsFile = dir.nonExistentJson();

    auto result = detector.initialize(config);
    REQUIRE(result);
}

TEST_CASE_METHOD(DetectorFixture, "Buffer detection succeeds for known formats",
                 "[detection][buffer]") {
    auto config = configWithRepoFallback();
    REQUIRE(detector.initialize(config));

    SECTION("JPEG buffer") {
        std::array<std::byte, 4> jpegData{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF},
                                          std::byte{0xE0}};

        auto result = detector.detectFromBuffer(jpegData);
        REQUIRE(result);
        const auto sig = result.value();
        CHECK(sig.mimeType == "image/jpeg");
        CHECK(sig.fileType == "image");
        CHECK(sig.isBinary);
    }

    SECTION("PNG buffer") {
        std::array<std::byte, 8> pngData{std::byte{0x89}, std::byte{0x50}, std::byte{0x4E},
                                         std::byte{0x47}, std::byte{0x0D}, std::byte{0x0A},
                                         std::byte{0x1A}, std::byte{0x0A}};

        auto result = detector.detectFromBuffer(pngData);
        REQUIRE(result);
        const auto sig = result.value();
        CHECK(sig.mimeType == "image/png");
        CHECK(sig.fileType == "image");
        CHECK(sig.isBinary);
    }
}

TEST_CASE_METHOD(DetectorFixture, "Empty buffer returns no detection", "[detection][buffer]") {
    auto result = detector.detectFromBuffer(std::span<const std::byte>{});
    REQUIRE_FALSE(result);
}

TEST_CASE_METHOD(DetectorFixture, "File detection works for known types", "[detection][file]") {
    auto config = configWithCustomPatterns();
    REQUIRE(detector.initialize(config));

    auto jpegPath = dir.createBinaryFile(
        "test.jpg", std::array<std::byte, 4>{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF},
                                             std::byte{0xE0}});

    auto result = detector.detectFromFile(jpegPath);
    REQUIRE(result);
    const auto sig = result.value();
    CHECK(sig.mimeType == "image/jpeg");
    CHECK(sig.fileType == "image");
}

TEST_CASE_METHOD(DetectorFixture, "File detection handles missing files", "[detection][file]") {
    auto result = detector.detectFromFile(dir.nonExistentJson());
    REQUIRE_FALSE(result);
}

TEST_CASE_METHOD(DetectorFixture, "File detection falls back to extension when confidence low",
                 "[detection][file]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = false;
    REQUIRE(detector.initialize(config));

    // Use bytes that won't match common magic numbers.
    auto path = dir.createBinaryFile("mismatch.pdf",
                                     std::array<std::byte, 4>{std::byte{0x13}, std::byte{0x37},
                                                              std::byte{0xC0}, std::byte{0xDE}});

    auto result = detector.detectFromFile(path);
    REQUIRE(result);
    const auto sig = result.value();
    CHECK(sig.mimeType == "application/pdf");
    CHECK(sig.fileType == "document");
    CHECK(sig.confidence == 0.6f);
    CHECK(sig.isBinary);
    CHECK_FALSE(sig.magicNumber.empty());
}

TEST_CASE_METHOD(DetectorFixture, "Executable MIME specializes from extension hints",
                 "[detection][file]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = false;
    REQUIRE(detector.initialize(config));

    auto sharedObject = dir.createBinaryFile(
        "libsample.so", std::array<std::byte, 8>{std::byte{0x7F}, std::byte{0x45}, std::byte{0x4C},
                                                 std::byte{0x46}, std::byte{0x02}, std::byte{0x01},
                                                 std::byte{0x01}, std::byte{0x00}});
    auto objectFile = dir.createBinaryFile(
        "module.o", std::array<std::byte, 8>{std::byte{0x7F}, std::byte{0x45}, std::byte{0x4C},
                                             std::byte{0x46}, std::byte{0x01}, std::byte{0x01},
                                             std::byte{0x01}, std::byte{0x00}});

    auto sharedResult = detector.detectFromFile(sharedObject);
    REQUIRE(sharedResult);
    CHECK(sharedResult.value().mimeType == "application/x-sharedlib");
    CHECK(sharedResult.value().fileType == "executable");
    CHECK(sharedResult.value().isBinary);

    auto objectResult = detector.detectFromFile(objectFile);
    REQUIRE(objectResult);
    CHECK(objectResult.value().mimeType == "application/x-object");
    CHECK(objectResult.value().fileType == "executable");
    CHECK(objectResult.value().isBinary);
}

TEST_CASE_METHOD(DetectorFixture, "Generic binary extensions override weak text fallback",
                 "[detection][file]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = false;
    REQUIRE(detector.initialize(config));

    auto binPath = dir.createBinaryFile(
        "payload.bin",
        std::array<std::byte, 16>{std::byte{'B'}, std::byte{'I'}, std::byte{'N'}, std::byte{'A'},
                                  std::byte{'R'}, std::byte{'Y'}, std::byte{'-'}, std::byte{'D'},
                                  std::byte{'A'}, std::byte{'T'}, std::byte{'A'}, std::byte{'-'},
                                  std::byte{'0'}, std::byte{'0'}, std::byte{'0'}, std::byte{'1'}});

    auto result = detector.detectFromFile(binPath);
    REQUIRE(result);
    CHECK(result.value().mimeType == "application/octet-stream");
    CHECK(result.value().fileType == "binary");
    CHECK(result.value().isBinary);
    CHECK(result.value().confidence >= 0.55f);
}

TEST_CASE_METHOD(DetectorFixture, "Extensionless printable blobs do not fall through to text/plain",
                 "[detection][file]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = false;
    REQUIRE(detector.initialize(config));

    auto blobPath = dir.createBinaryFile(
        "88f051b8c01feda0b07cc00112233445",
        std::array<std::byte, 24>{std::byte{'?'}, std::byte{'<'}, std::byte{'?'}, std::byte{'?'},
                                  std::byte{'Y'}, std::byte{'?'}, std::byte{'?'}, std::byte{'<'},
                                  std::byte{'['}, std::byte{'o'}, std::byte{'+'}, std::byte{'?'},
                                  std::byte{'g'}, std::byte{'?'}, std::byte{'<'}, std::byte{'R'},
                                  std::byte{'`'}, std::byte{'g'}, std::byte{'='}, std::byte{'?'},
                                  std::byte{'#'}, std::byte{'!'}, std::byte{'='}, std::byte{'{'}});

    auto result = detector.detectFromFile(blobPath);
    REQUIRE(result);
    CHECK(result.value().mimeType == "application/octet-stream");
    CHECK(result.value().fileType == "binary");
    CHECK(result.value().isBinary);
}

TEST_CASE_METHOD(DetectorFixture, "Default backend preserves conservative generic text detection",
                 "[detection][file][buffer][generic-text]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = true;
    REQUIRE(detector.initialize(config));

    SECTION("Printable punctuation blob remains binary in buffer and file detection") {
        const std::string blob = "?<<?"
                                 "?Y?"
                                 "?<[o+?g?<R`g=?#!={?;=?t?:}?";
        auto bytes = std::as_bytes(std::span(blob.data(), blob.size()));
        auto buffer = detector.detectFromBuffer(bytes);
        REQUIRE(buffer);
        CHECK(buffer.value().mimeType == "application/octet-stream");
        CHECK(buffer.value().isBinary);
        auto path = dir.createBinaryFile("extensionless-blob", bytes);
        auto file = detector.detectFromFile(path);
        REQUIRE(file);
        CHECK(file.value().mimeType == "application/octet-stream");
        CHECK(file.value().isBinary);
        auto repeated = detector.detectFromBuffer(bytes);
        REQUIRE(repeated);
        CHECK(repeated.value().mimeType == "application/octet-stream");
    }

    SECTION("Prose, Unicode and structured text retain their text classification") {
        for (const std::string text :
             {"A normal plain text document with words.\n", "こんにちは世界\n",
              "{\"message\":\"hello\"}\n", "int main() { return 0; }\n",
              "\xEF\xBB\xBF A normal plain text document with a UTF-8 BOM.\n"}) {
            INFO(text);
            auto bytes = std::as_bytes(std::span(text.data(), text.size()));
            auto result = detector.detectFromBuffer(bytes);
            REQUIRE(result);
            CHECK(detector.isTextMimeType(result.value().mimeType));
            CHECK_FALSE(result.value().isBinary);
        }
    }
}

TEST_CASE_METHOD(DetectorFixture, "Classification utilities report mime details",
                 "[detection][classification]") {
    auto config = configWithCustomPatterns();
    REQUIRE(detector.initialize(config));

    CHECK(detector.isTextMimeType("application/json"));
    CHECK(detector.isTextMimeType("text/plain"));
    CHECK_FALSE(detector.isTextMimeType("image/jpeg"));
    CHECK_FALSE(detector.isTextMimeType("application/pdf"));

    CHECK(detector.isBinaryMimeType("image/jpeg"));
    CHECK(detector.isBinaryMimeType("application/pdf"));
    CHECK_FALSE(detector.isBinaryMimeType("application/json"));
    CHECK_FALSE(detector.isBinaryMimeType("text/plain"));

    CHECK(detector.getFileTypeCategory("image/jpeg") == "image");
    CHECK(detector.getFileTypeCategory("application/pdf") == "document");
    CHECK(detector.getFileTypeCategory("application/json") == "text");
    CHECK(detector.getFileTypeCategory("application/zip") == "archive");
    CHECK(detector.getFileTypeCategory("application/x-executable") == "executable");
    CHECK(detector.getFileTypeCategory("application/x-sharedlib") == "executable");
    CHECK(detector.getFileTypeCategory("application/x-object") == "executable");
    CHECK(detector.getFileTypeCategory("application/vnd.android.dex") == "executable");
    CHECK(detector.getFileTypeCategory("application/wasm") == "executable");
}

TEST_CASE("Extension-based mime fallback", "[detection][classification]") {
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".jpg") == "image/jpeg");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".png") == "image/png");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".pdf") == "application/pdf");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".txt") == "text/plain");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".so") == "application/x-sharedlib");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".o") == "application/x-object");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".bin") == "application/octet-stream");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".dex") == "application/vnd.android.dex");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".wasm") == "application/wasm");
    CHECK(FileTypeDetector::getMimeTypeFromExtension(".unknown") == "application/octet-stream");
}

TEST_CASE_METHOD(DetectorFixture, "Cache statistics are reported", "[detection][cache]") {
    auto config = configWithCustomPatterns();
    config.cacheResults = true;
    config.cacheSize = 10;
    REQUIRE(detector.initialize(config));

    std::array<std::byte, 4> jpegData{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF},
                                      std::byte{0xE0}};

    auto result1 = detector.detectFromBuffer(jpegData);
    REQUIRE(result1);

    auto result2 = detector.detectFromBuffer(jpegData);
    REQUIRE(result2);
    CHECK(result1.value().mimeType == result2.value().mimeType);

    auto cacheStats = detector.getCacheStats();
    CHECK(cacheStats.hits > 0);
    CHECK(cacheStats.entries > 0);
}

TEST_CASE_METHOD(DetectorFixture, "Cache can be cleared", "[detection][cache]") {
    auto config = configWithCustomPatterns();
    config.cacheResults = true;
    REQUIRE(detector.initialize(config));

    std::array<std::byte, 3> jpegData{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF}};
    detector.detectFromBuffer(jpegData);

    std::array<std::byte, 8> pngData{std::byte{0x89}, std::byte{0x50}, std::byte{0x4E},
                                     std::byte{0x47}, std::byte{0x0D}, std::byte{0x0A},
                                     std::byte{0x1A}, std::byte{0x0A}};
    detector.detectFromBuffer(pngData);

    auto statsBefore = detector.getCacheStats();
    if (statsBefore.entries == 0) {
        SKIP("Cache functionality not available or not populated in this environment");
    }

    detector.clearCache();
    auto statsAfter = detector.getCacheStats();
    CHECK(statsAfter.entries == 0);
}

TEST_CASE_METHOD(DetectorFixture, "Cache evicts entries when max size reached",
                 "[detection][cache]") {
    auto config = configWithCustomPatterns();
    config.cacheResults = true;
    config.cacheSize = 1;
    REQUIRE(detector.initialize(config));

    std::array<std::byte, 4> jpegData{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF},
                                      std::byte{0xE0}};
    std::array<std::byte, 8> pngData{std::byte{0x89}, std::byte{0x50}, std::byte{0x4E},
                                     std::byte{0x47}, std::byte{0x0D}, std::byte{0x0A},
                                     std::byte{0x1A}, std::byte{0x0A}};

    REQUIRE(detector.detectFromBuffer(jpegData));
    REQUIRE(detector.detectFromBuffer(pngData));
    REQUIRE(detector.detectFromBuffer(pngData));

    auto stats = detector.getCacheStats();
    CHECK(stats.maxSize == 1);
    CHECK(stats.entries <= 1);
    CHECK(stats.hits >= 1);
    CHECK(stats.misses >= 2);
}

TEST_CASE_METHOD(DetectorFixture, "Patterns load from JSON", "[detection][patterns]") {
    auto loadResult = detector.loadPatternsFromFile(dir.validJson());
    REQUIRE(loadResult);

    auto patterns = detector.getPatterns();
    REQUIRE_FALSE(patterns.empty());
}

TEST_CASE("Hex helpers convert values", "[detection][utilities]") {
    auto bytes = FileTypeDetector::hexToBytes("FFD8FF");
    REQUIRE(bytes);
    const auto vec = bytes.value();
    REQUIRE(vec.size() == 3);
    CHECK(vec.at(0) == std::byte{0xFF});
    CHECK(vec.at(1) == std::byte{0xD8});
    CHECK(vec.at(2) == std::byte{0xFF});

    auto invalid = FileTypeDetector::hexToBytes("INVALID");
    CHECK_FALSE(invalid);

    std::vector<std::byte> expected{std::byte{0xFF}, std::byte{0xD8}, std::byte{0xFF}};
    CHECK(FileTypeDetector::bytesToHex(expected) == "ffd8ff");
}

TEST_CASE("Hex helpers reject odd-length strings", "[detection][utilities]") {
    auto bytes = FileTypeDetector::hexToBytes("F");
    CHECK_FALSE(bytes);
}

TEST_CASE("Hex helpers reject non-hex prefixes, signs, and whitespace", "[detection][utilities]") {
    CHECK_FALSE(FileTypeDetector::hexToBytes("0x").has_value());
    CHECK_FALSE(FileTypeDetector::hexToBytes("-1").has_value());
    CHECK_FALSE(FileTypeDetector::hexToBytes(" 5").has_value());
    CHECK_FALSE(FileTypeDetector::hexToBytes("+A").has_value());
    CHECK_FALSE(FileTypeDetector::hexToBytes("0X12").has_value());
    CHECK_FALSE(FileTypeDetector::hexToBytes("\xFF\xFE").has_value());
}

TEST_CASE_METHOD(DetectorFixture, "Cache with cacheSize == 0 does not crash",
                 "[detection][cache]") {
    auto config = configWithCustomPatterns();
    config.cacheResults = true;
    config.cacheSize = 0;
    config.useLibMagic = false;
    REQUIRE(detector.initialize(config));

    std::array<std::byte, 8> pngData{std::byte{0x89}, std::byte{0x50}, std::byte{0x4E},
                                     std::byte{0x47}, std::byte{0x0D}, std::byte{0x0A},
                                     std::byte{0x1A}, std::byte{0x0A}};

    auto res1 = detector.detectFromBuffer(pngData);
    REQUIRE(res1);
    CHECK(res1.value().mimeType == "image/png");

    auto res2 = detector.detectFromBuffer(pngData);
    REQUIRE(res2);
    CHECK(res2.value().mimeType == "image/png");

    auto stats = detector.getCacheStats();
    CHECK(stats.entries == 0);
}

TEST_CASE_METHOD(DetectorFixture, "Negative JSON pattern offset is rejected",
                 "[detection][patterns]") {
    const auto badJson = dir.createDataFile(
        "negative_offset.json",
        R"({"patterns":[{"hex":"89504E47","offset":-1,"type":"image","mime":"image/png"}]})");

    auto res = detector.loadPatternsFromFile(badJson);
    REQUIRE_FALSE(res.has_value());
    CHECK(res.error().code == yams::ErrorCode::InvalidArgument);
}

TEST_CASE_METHOD(DetectorFixture, "Buffer cache distinguishes payloads sharing a 32-byte prefix",
                 "[detection][cache]") {
    auto config = configWithCustomPatterns();
    config.useLibMagic = false;
    config.useBuiltinPatterns = true;
    config.useCustomPatterns = false;
    config.cacheResults = true;
    config.cacheSize = 16;
    REQUIRE(detector.initialize(config));

    FilePattern patA;
    patA.pattern = {std::byte{'A'}, std::byte{'A'}, std::byte{'A'}, std::byte{'A'}};
    patA.patternHex = "41414141";
    patA.offset = 64;
    patA.fileType = "archive";
    patA.mimeType = "application/x-test-alpha";
    patA.description = "Test Alpha";
    patA.confidence = 1.0f;
    REQUIRE(detector.addPattern(patA));

    FilePattern patB;
    patB.pattern = {std::byte{'B'}, std::byte{'B'}, std::byte{'B'}, std::byte{'B'}};
    patB.patternHex = "42424242";
    patB.offset = 64;
    patB.fileType = "document";
    patB.mimeType = "application/x-test-beta";
    patB.description = "Test Beta";
    patB.confidence = 1.0f;
    REQUIRE(detector.addPattern(patB));

    // Identical first 32 bytes (and identical total length 128), differing at offset 64
    std::vector<std::byte> bufA(128, std::byte{0x50});
    std::vector<std::byte> bufB(128, std::byte{0x50});
    for (size_t i = 0; i < 4; ++i) {
        bufA[64 + i] = std::byte{'A'};
        bufB[64 + i] = std::byte{'B'};
    }

    auto resA = detector.detectFromBuffer(bufA);
    REQUIRE(resA);
    CHECK(resA.value().mimeType == "application/x-test-alpha");

    auto resB = detector.detectFromBuffer(bufB);
    REQUIRE(resB);
    CHECK(resB.value().mimeType == "application/x-test-beta");
}

TEST_CASE_METHOD(DetectorFixture, "addPattern rejects invalid input", "[detection][patterns]") {
    FilePattern pattern;
    pattern.fileType = "image";
    pattern.mimeType = "image/jpeg";
    pattern.description = "invalid";
    pattern.confidence = 1.0f;

    auto res = detector.addPattern(pattern);
    CHECK_FALSE(res);

    pattern.pattern = {std::byte{0xFF}};
    pattern.fileType.clear();
    res = detector.addPattern(pattern);
    CHECK_FALSE(res);
}

TEST_CASE_METHOD(DetectorFixture, "Text extensions include common and additional code types",
                 "[detection][classification]") {
    auto exts = detector.getTextExtensions();
    std::unordered_set<std::string> unique(exts.begin(), exts.end());

    CHECK(unique.size() == exts.size());
    CHECK(unique.contains(".txt"));
    CHECK(unique.contains(".json"));
    CHECK(unique.contains(".tsx"));
}

TEST_CASE_METHOD(DetectorFixture, "findMagicNumbersFile honors YAMS_DATA_DIR",
                 "[detection][init]") {
    const auto expected = dir.createDataFile("magic_numbers.json", "{\"patterns\": []}\n");
    yams::test::ScopedEnvVar env("YAMS_DATA_DIR", std::optional<std::string>{dir.root().string()});
    ScopedCurrentPath cwdGuard(dir.root());

    const auto found = FileTypeDetector::findMagicNumbersFile();
    CHECK(found == expected);
}

TEST_CASE("initializeWithMagicNumbers is idempotent", "[detection][init]") {
    TestDirectory dir{};
    (void)dir.createDataFile("magic_numbers.json", "{\"patterns\": []}\n");
    yams::test::ScopedEnvVar env("YAMS_DATA_DIR", std::optional<std::string>{dir.root().string()});
    ScopedCurrentPath cwdGuard(dir.root());

    auto r1 = FileTypeDetector::initializeWithMagicNumbers();
    REQUIRE(r1);
    auto r2 = FileTypeDetector::initializeWithMagicNumbers();
    REQUIRE(r2);
}
