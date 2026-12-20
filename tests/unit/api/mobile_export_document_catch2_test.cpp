#include <catch2/catch_test_macros.hpp>

#include <yams/api/mobile_bindings.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <random>
#include <string>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

std::filesystem::path make_unique_temp_dir() {
    auto base = std::filesystem::temp_directory_path();
    std::random_device rd;
    std::mt19937_64 rng(rd());
    std::uniform_int_distribution<std::uint64_t> dist;
    std::filesystem::path candidate;
    do {
        candidate = base / ("yams-mobile-export-test-" + std::to_string(dist(rng)));
    } while (std::filesystem::exists(candidate));
    std::filesystem::create_directories(candidate);
    return candidate;
}

struct TempDirGuard {
    explicit TempDirGuard(std::filesystem::path p) : path(std::move(p)) {}
    ~TempDirGuard() {
        if (!path.empty()) {
            std::error_code ec;
            // Restore write permissions in case a test made a subdirectory read-only.
            for (const auto& entry : std::filesystem::recursive_directory_iterator(
                     path, std::filesystem::directory_options::skip_permission_denied, ec)) {
                std::filesystem::permissions(entry.path(), std::filesystem::perms::owner_all,
                                             std::filesystem::perm_options::add, ec);
            }
            std::filesystem::permissions(path, std::filesystem::perms::owner_all,
                                         std::filesystem::perm_options::add, ec);
            std::filesystem::remove_all(path, ec);
        }
    }
    std::filesystem::path path;
};

struct MobileContextGuard {
    explicit MobileContextGuard(const std::filesystem::path& workDir) {
        yams_mobile_context_config cfg = yams_mobile_context_config_default();
        const std::string workStr = workDir.string();
        cfg.working_directory = workStr.c_str();
        cfg.telemetry_sink = "noop";
        const auto status = yams_mobile_context_create(&cfg, &ctx);
        REQUIRE(status == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);
    }
    ~MobileContextGuard() {
        if (ctx != nullptr) {
            yams_mobile_context_destroy(ctx);
        }
    }
    yams_mobile_context_t* ctx = nullptr;
};

void write_bytes(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    REQUIRE(out.is_open());
    if (!bytes.empty()) {
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
    }
    out.flush();
    REQUIRE(out.good());
}

std::vector<std::uint8_t> read_bytes(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    REQUIRE(in.is_open());
    in.seekg(0, std::ios::end);
    const auto size = in.tellg();
    REQUIRE(size >= 0);
    in.seekg(0, std::ios::beg);
    std::vector<std::uint8_t> buf(static_cast<std::size_t>(size));
    if (!buf.empty()) {
        in.read(reinterpret_cast<char*>(buf.data()), static_cast<std::streamsize>(buf.size()));
        REQUIRE(in.good());
    }
    return buf;
}

std::string store_file(yams_mobile_context_t* ctx, const std::filesystem::path& srcPath) {
    const std::string srcStr = srcPath.string();
    yams_mobile_document_store_request req{};
    req.header = yams_mobile_request_header_default();
    req.path = srcStr.c_str();
    req.sync_now = 1;

    yams_mobile_string_view outHash{};
    const auto status = yams_mobile_store_document(ctx, &req, &outHash);
    REQUIRE(status == YAMS_MOBILE_STATUS_OK);
    REQUIRE(outHash.data != nullptr);
    REQUIRE(outHash.length == 64U);
    return std::string(outHash.data, outHash.length);
}

std::size_t count_entries(const std::filesystem::path& dir) {
    std::size_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        (void)entry;
        ++count;
    }
    return count;
}

} // namespace

TEST_CASE("Mobile export streams small binary document byte-for-byte", "[mobile][abi][export]") {
    TempDirGuard tmp(make_unique_temp_dir());
    const auto workDir = tmp.path / "store";
    const auto outDir = tmp.path / "out";
    std::filesystem::create_directories(workDir);
    std::filesystem::create_directories(outDir);

    MobileContextGuard guard(workDir);

    const std::vector<std::uint8_t> expected = {
        0x25, 0x50, 0x44, 0x46, 0x2d, 0x31, 0x2e, 0x37, 0x0a, 0x00, 0xff, 0xfe,
        'h',  'e',  'l',  'l',  'o',  '\0', 'w',  'o',  'r',  'l',  'd',  '\n',
    };
    const auto srcPath = tmp.path / "small.bin";
    write_bytes(srcPath, expected);

    const std::string hash = store_file(guard.ctx, srcPath);
    const auto destPath = outDir / "exported_small.bin";

    const auto status =
        yams_mobile_export_document_to_file(guard.ctx, hash.c_str(), destPath.string().c_str());
    REQUIRE(status == YAMS_MOBILE_STATUS_OK);
    REQUIRE(std::filesystem::exists(destPath));
    CHECK(read_bytes(destPath) == expected);
    CHECK(count_entries(outDir) == 1U);
}

TEST_CASE("Mobile export streams multi-chunk (>256 KiB) document byte-for-byte",
          "[mobile][abi][export]") {
    TempDirGuard tmp(make_unique_temp_dir());
    const auto workDir = tmp.path / "store";
    const auto outDir = tmp.path / "out";
    std::filesystem::create_directories(workDir);
    std::filesystem::create_directories(outDir);

    MobileContextGuard guard(workDir);

    // 512 KiB of deterministic high-entropy bytes so chunking spans multiple chunks.
    constexpr std::size_t kPayloadSize = 512U * 1024U + 31337U;
    std::vector<std::uint8_t> expected(kPayloadSize);
    std::mt19937 rng(0x5A17C0DEU);
    for (std::size_t i = 0; i < kPayloadSize; ++i) {
        expected[i] = static_cast<std::uint8_t>(rng() & 0xFFU);
    }

    const auto srcPath = tmp.path / "multichunk.bin";
    write_bytes(srcPath, expected);

    const std::string hash = store_file(guard.ctx, srcPath);
    const auto destPath = outDir / "exported_multichunk.bin";

    const auto status =
        yams_mobile_export_document_to_file(guard.ctx, hash.c_str(), destPath.string().c_str());
    REQUIRE(status == YAMS_MOBILE_STATUS_OK);
    REQUIRE(std::filesystem::exists(destPath));
    CHECK(std::filesystem::file_size(destPath) == expected.size());
    CHECK(read_bytes(destPath) == expected);
    CHECK(count_entries(outDir) == 1U);
}

TEST_CASE("Mobile export returns NOT_FOUND for missing hash and leaves no temp file",
          "[mobile][abi][export]") {
    TempDirGuard tmp(make_unique_temp_dir());
    const auto workDir = tmp.path / "store";
    const auto outDir = tmp.path / "out";
    std::filesystem::create_directories(workDir);
    std::filesystem::create_directories(outDir);

    MobileContextGuard guard(workDir);

    const std::string missingHash(64U, 'a');
    const auto destPath = outDir / "should_not_exist.bin";

    const auto status = yams_mobile_export_document_to_file(guard.ctx, missingHash.c_str(),
                                                            destPath.string().c_str());
    CHECK(status == YAMS_MOBILE_STATUS_NOT_FOUND);
    CHECK_FALSE(std::filesystem::exists(destPath));
    CHECK(count_entries(outDir) == 0U);
}

TEST_CASE("Mobile export rejects invalid arguments and unwritable destinations",
          "[mobile][abi][export]") {
    TempDirGuard tmp(make_unique_temp_dir());
    const auto workDir = tmp.path / "store";
    const auto outDir = tmp.path / "out";
    std::filesystem::create_directories(workDir);
    std::filesystem::create_directories(outDir);

    MobileContextGuard guard(workDir);

    const std::vector<std::uint8_t> payload = {'t', 'e', 's', 't', '\n'};
    const auto srcPath = tmp.path / "valid.txt";
    write_bytes(srcPath, payload);
    const std::string validHash = store_file(guard.ctx, srcPath);
    const auto destPath = outDir / "dest.txt";

    SECTION("null or empty arguments") {
        CHECK(yams_mobile_export_document_to_file(nullptr, validHash.c_str(),
                                                  destPath.string().c_str()) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_export_document_to_file(guard.ctx, nullptr, destPath.string().c_str()) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_export_document_to_file(guard.ctx, "", destPath.string().c_str()) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_export_document_to_file(guard.ctx, validHash.c_str(), nullptr) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_export_document_to_file(guard.ctx, validHash.c_str(), "") ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_export_document_to_file(guard.ctx, validHash.c_str(),
                                                  outDir.string().c_str()) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    }

    SECTION("nonexistent parent directory") {
        const auto missingParentDest = tmp.path / "no_such_dir" / "file.bin";
        const auto status = yams_mobile_export_document_to_file(guard.ctx, validHash.c_str(),
                                                                missingParentDest.string().c_str());
        CHECK(status != YAMS_MOBILE_STATUS_OK);
        CHECK_FALSE(std::filesystem::exists(missingParentDest));
    }

#ifndef _WIN32
    SECTION("unwritable destination directory") {
        if (::geteuid() != 0) {
            const auto roDir = tmp.path / "readonly";
            std::filesystem::create_directories(roDir);
            std::filesystem::permissions(
                roDir, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec,
                std::filesystem::perm_options::replace);

            const auto roDest = roDir / "blocked.bin";
            const auto status = yams_mobile_export_document_to_file(guard.ctx, validHash.c_str(),
                                                                    roDest.string().c_str());
            CHECK(status == YAMS_MOBILE_STATUS_INTERNAL_ERROR);
            CHECK_FALSE(std::filesystem::exists(roDest));

            std::filesystem::permissions(roDir, std::filesystem::perms::owner_all,
                                         std::filesystem::perm_options::add);
        }
    }
#endif
}

TEST_CASE("Mobile export overwrites existing destination file atomically",
          "[mobile][abi][export]") {
    TempDirGuard tmp(make_unique_temp_dir());
    const auto workDir = tmp.path / "store";
    const auto outDir = tmp.path / "out";
    std::filesystem::create_directories(workDir);
    std::filesystem::create_directories(outDir);

    MobileContextGuard guard(workDir);

    const std::vector<std::uint8_t> replacement(4096U, 0x42U);
    const auto srcPath = tmp.path / "replacement.bin";
    write_bytes(srcPath, replacement);
    const std::string hash = store_file(guard.ctx, srcPath);

    const auto destPath = outDir / "existing.bin";
    const std::vector<std::uint8_t> previous = {'o', 'l', 'd', '-', 'c', 'o',
                                                'n', 't', 'e', 'n', 't'};
    write_bytes(destPath, previous);
    REQUIRE(read_bytes(destPath) == previous);

    const auto status =
        yams_mobile_export_document_to_file(guard.ctx, hash.c_str(), destPath.string().c_str());
    REQUIRE(status == YAMS_MOBILE_STATUS_OK);
    CHECK(read_bytes(destPath) == replacement);
    CHECK(count_entries(outDir) == 1U);
}
