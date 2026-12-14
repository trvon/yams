#include <catch2/catch_test_macros.hpp>

#include <yams/api/mobile_bindings.h>
#include <yams/daemon/components/SocketServer.h>
#include <yams/memory_sync/mailbox_bridge.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/mailbox_http_backend.h>
#include <yams/storage/mailbox_server.h>
#include <yams/storage/storage_backend.h>

#include "tests/common/fixture_manager.h"
#include "tests/common/search_corpus_presets.h"
#include "tests/integration/daemon/test_daemon_harness.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <random>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#endif

#include <nlohmann/json.hpp>

namespace {

std::string make_unique_temp_dir() {
    auto base = std::filesystem::temp_directory_path();
    std::random_device rd;
    std::mt19937 rng(rd());
    std::uniform_int_distribution<std::uint64_t> dist;
    std::filesystem::path candidate;
    do {
        candidate = base / ("yams-mobile-abi-" + std::to_string(dist(rng)));
    } while (std::filesystem::exists(candidate));
    std::filesystem::create_directories(candidate);
    return candidate.string();
}

struct TempDirGuard {
    explicit TempDirGuard(std::string path) : path(std::move(path)) {}
    ~TempDirGuard() {
        if (!path.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    }
    std::string path;
};

bool wait_for_document(yams_mobile_context_t* ctx, const std::string& hash,
                       std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        yams_mobile_document_get_request getReq{};
        getReq.header = yams_mobile_request_header_default();
        getReq.document_hash = hash.c_str();
        getReq.metadata_only = 1;

        yams_mobile_document_get_result_t* result = nullptr;
        const auto status = yams_mobile_get_document(ctx, &getReq, &result);
        if (status == YAMS_MOBILE_STATUS_OK) {
            yams_mobile_document_get_result_destroy(result);
            return true;
        }
        if (result != nullptr)
            yams_mobile_document_get_result_destroy(result);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return false;
}

bool wait_for_corpus_status_documents(yams_mobile_context_t* ctx, std::uint64_t minDocuments,
                                      std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        yams_mobile_vector_status_request statusReq{};
        statusReq.header = yams_mobile_request_header_default();

        yams_mobile_vector_status_result_t* result = nullptr;
        const auto status = yams_mobile_get_vector_status(ctx, &statusReq, &result);
        if (status == YAMS_MOBILE_STATUS_OK && result != nullptr) {
            const auto payload = yams_mobile_vector_status_result_json(result);
            if (payload.data != nullptr) {
                const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length),
                                                          nullptr, false);
                if (!parsed.is_discarded() && parsed.value("documents", 0ULL) >= minDocuments) {
                    yams_mobile_vector_status_result_destroy(result);
                    return true;
                }
            }
        }
        if (result != nullptr)
            yams_mobile_vector_status_result_destroy(result);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return false;
}

bool store_document_with_retry(yams_mobile_context_t* ctx,
                               const yams_mobile_document_store_request& request,
                               yams_mobile_string_view* outHash,
                               std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto status = yams_mobile_store_document(ctx, &request, outHash);
        if (status == YAMS_MOBILE_STATUS_OK) {
            return true;
        }

        if (status != YAMS_MOBILE_STATUS_INTERNAL_ERROR &&
            status != YAMS_MOBILE_STATUS_UNAVAILABLE) {
            return false;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    return false;
}

bool wait_for_search_results(yams_mobile_context_t* ctx, const char* query,
                             std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        yams_mobile_search_request searchReq{};
        searchReq.header = yams_mobile_request_header_default();
        searchReq.query = query;
        searchReq.limit = 10;

        yams_mobile_search_result_t* result = nullptr;
        const auto status = yams_mobile_search_execute(ctx, &searchReq, &result);
        if (status == YAMS_MOBILE_STATUS_OK && result != nullptr) {
            const auto payload = yams_mobile_search_result_json(result);
            if (payload.data != nullptr) {
                const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length),
                                                          nullptr, false);
                if (!parsed.is_discarded() && parsed.value("total", 0ULL) >= 1U) {
                    yams_mobile_search_result_destroy(result);
                    return true;
                }
            }
        }
        if (result != nullptr)
            yams_mobile_search_result_destroy(result);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return false;
}

void require_stable_update_payload(const nlohmann::json& parsed, const std::string& expectedHash) {
    REQUIRE(parsed.contains("success"));
    REQUIRE(parsed.contains("hash"));
    REQUIRE(parsed.contains("contentUpdated"));
    REQUIRE(parsed.contains("metadataUpdated"));
    REQUIRE(parsed.contains("tagsUpdated"));
    REQUIRE(parsed.contains("updatesApplied"));
    REQUIRE(parsed.contains("tagsAdded"));
    REQUIRE(parsed.contains("tagsRemoved"));

    CHECK(parsed.at("hash").template get<std::string>() == expectedHash);
    CHECK(parsed.at("success").template get<bool>());
    CHECK(parsed.at("metadataUpdated").template get<bool>());
    CHECK(parsed.at("updatesApplied").template get<std::uint64_t>() == 1U);
    CHECK(parsed.at("tagsUpdated").template get<bool>());
    CHECK(parsed.at("tagsAdded").template get<std::uint64_t>() == 1U);
    CHECK(parsed.at("tagsRemoved").template get<std::uint64_t>() == 0U);
}

} // namespace

TEST_CASE("Mobile context create rejects null config pointer", "[mobile][abi]") {
    yams_mobile_context_t* ctx = nullptr;
    CHECK(yams_mobile_context_create(nullptr, &ctx) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(ctx == nullptr);
}

TEST_CASE("Mobile context create rejects null context out pointer", "[mobile][abi]") {
    yams_mobile_context_config config = yams_mobile_context_config_default();
    CHECK(yams_mobile_context_create(&config, nullptr) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
}

TEST_CASE("Mobile context destroy is safe with null", "[mobile][abi]") {
    yams_mobile_context_destroy(nullptr);
    SUCCEED("no crash on null destroy");
}

TEST_CASE("Mobile ABI version matches header macros", "[mobile][abi]") {
    const auto version = yams_mobile_get_version();
    CHECK(version.major == YAMS_MOBILE_API_VERSION_MAJOR);
    CHECK(version.minor == YAMS_MOBILE_API_VERSION_MINOR);
    CHECK(version.patch == YAMS_MOBILE_API_VERSION_PATCH);
}

TEST_CASE("Mobile corpus document round trip works in embedded mode", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    const auto cacheDir = workingDir + "/cache";
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams::test::FixtureManager fixtures;
    auto spec = yams::test::mobileSearchCorpusSpec();
    auto corpus = fixtures.createSearchCorpus(spec);
    REQUIRE_FALSE(corpus.fixtures.empty());

    const auto documentPath = corpus.fixtures.front().path.string();
    const char* tags[] = {"mobile", "fixture", nullptr};

    yams_mobile_document_store_request store{};
    store.header = yams_mobile_request_header_default();
    store.path = documentPath.c_str();
    store.tags = tags;
    store.tag_count = 2;
    store.sync_now = 1;

    yams_mobile_string_view stored_hash{};
    REQUIRE(store_document_with_retry(ctx, store, &stored_hash, std::chrono::seconds(5)));
    INFO(yams_mobile_last_error_message());
    REQUIRE(stored_hash.length > 0U);

    yams_mobile_list_request listRequest{};
    listRequest.header = yams_mobile_request_header_default();
    listRequest.limit = 25;
    yams_mobile_list_result_t* listResult = nullptr;
    REQUIRE(yams_mobile_list_documents(ctx, &listRequest, &listResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(listResult != nullptr);

    const auto listJson = yams_mobile_list_result_json(listResult);
    REQUIRE(listJson.data != nullptr);
    const auto parsed = nlohmann::json::parse(std::string(listJson.data, listJson.length));
    REQUIRE(parsed.contains("documents"));
    const auto& documents = parsed.at("documents");
    REQUIRE_FALSE(documents.empty());

    const auto hashString = std::string(stored_hash.data, stored_hash.length);
    const bool found = std::any_of(documents.begin(), documents.end(), [&](const auto& entry) {
        return entry.contains("hash") && entry.at("hash").template get<std::string>() == hashString;
    });
    CHECK(found);

    yams_mobile_list_result_destroy(listResult);

    const auto documentName = std::filesystem::path(documentPath).filename().string();

    const char* addTags[] = {"smoke-updated", nullptr};
    const char* removeTags[] = {"fixture", nullptr};
    const char* metadataKeys[] = {"source", nullptr};
    const char* metadataValues[] = {"mobile-smoke", nullptr};

    yams_mobile_update_request updateReq{};
    updateReq.header = yams_mobile_request_header_default();
    updateReq.hash = hashString.c_str();
    updateReq.add_tags = addTags;
    updateReq.add_tag_count = 1;
    updateReq.remove_tags = removeTags;
    updateReq.remove_tag_count = 1;
    updateReq.metadata_keys = metadataKeys;
    updateReq.metadata_values = metadataValues;
    updateReq.metadata_count = 1;

    yams_mobile_update_result_t* updateResult = nullptr;
    REQUIRE(yams_mobile_update_document(ctx, &updateReq, &updateResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(updateResult != nullptr);
    const auto updateJson = yams_mobile_update_result_json(updateResult);
    REQUIRE(updateJson.data != nullptr);
    const auto parsedUpdate =
        nlohmann::json::parse(std::string(updateJson.data, updateJson.length));
    CHECK(parsedUpdate.value("success", false));
    yams_mobile_update_result_destroy(updateResult);

    yams_mobile_search_request searchRequest{};
    searchRequest.header = yams_mobile_request_header_default();
    searchRequest.query = "offline";
    searchRequest.limit = 10;
    yams_mobile_search_result_t* searchResult = nullptr;
    CHECK(yams_mobile_search_execute(ctx, &searchRequest, &searchResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    if (searchResult) {
        const auto payload = yams_mobile_search_result_json(searchResult);
        CHECK(payload.data != nullptr);
        yams_mobile_search_result_destroy(searchResult);
    }

    yams_mobile_delete_request deleteReq{};
    deleteReq.header = yams_mobile_request_header_default();
    deleteReq.name = documentName.c_str();
    deleteReq.dry_run = 0;

    yams_mobile_delete_result_t* deleteResult = nullptr;
    REQUIRE(yams_mobile_delete_by_name(ctx, &deleteReq, &deleteResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(deleteResult != nullptr);
    const auto deleteJson = yams_mobile_delete_result_json(deleteResult);
    REQUIRE(deleteJson.data != nullptr);
    const auto parsedDelete =
        nlohmann::json::parse(std::string(deleteJson.data, deleteJson.length));
    REQUIRE(parsedDelete.contains("count"));
    CHECK(parsedDelete.at("count").template get<std::size_t>() >= 1U);
    yams_mobile_delete_result_destroy(deleteResult);

    yams_mobile_document_get_request getAfterDelete{};
    getAfterDelete.header = yams_mobile_request_header_default();
    getAfterDelete.document_hash = hashString.c_str();
    getAfterDelete.metadata_only = 1;
    yams_mobile_document_get_result_t* getAfterDeleteResult = nullptr;
    CHECK(yams_mobile_get_document(ctx, &getAfterDelete, &getAfterDeleteResult) ==
          YAMS_MOBILE_STATUS_NOT_FOUND);

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Embedded mobile cat and diff return stored document content", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    const auto cacheDir = workingDir + "/cache";
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    const auto docsDir = std::filesystem::path(workingDir) / "docs";
    std::filesystem::create_directories(docsDir);
    const std::string contentA = "alpha\nbravo\ncharlie\n";
    const std::string contentB = "alpha\nbravo-changed\ncharlie\ndelta\n";
    const auto pathA = (docsDir / "diff_a.txt").string();
    const auto pathB = (docsDir / "diff_b.txt").string();
    std::ofstream(pathA, std::ios::binary) << contentA;
    std::ofstream(pathB, std::ios::binary) << contentB;

    auto storeFile = [&](const std::string& path) {
        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = path.c_str();
        store.sync_now = 1;
        yams_mobile_string_view hash{};
        REQUIRE(store_document_with_retry(ctx, store, &hash, std::chrono::seconds(5)));
        INFO(yams_mobile_last_error_message());
        REQUIRE(hash.length > 0U);
        return std::string(hash.data, hash.length);
    };
    const auto hashA = storeFile(pathA);
    const auto hashB = storeFile(pathB);

    SECTION("cat returns the exact stored bytes") {
        yams_mobile_cat_request catReq{};
        catReq.header = yams_mobile_request_header_default();
        catReq.hash = hashA.c_str();
        yams_mobile_string_view content{};
        REQUIRE(yams_mobile_cat(ctx, &catReq, &content) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(content.data != nullptr);
        CHECK(std::string(content.data, content.length) == contentA);
        yams_mobile_cat_result_destroy(&content);
    }

    auto activeStringViews = [&]() -> std::uint64_t {
        yams_mobile_string_view report{};
        REQUIRE(yams_mobile_doctor(ctx, &report) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(report.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(report.data, report.length));
        const auto count = parsed.at("activeStringViews").template get<std::uint64_t>();
        yams_mobile_doctor_result_destroy(&report);
        return count;
    };

    SECTION("diff reports changed and appended lines as unified diff") {
        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashA.c_str();
        diffReq.hash_b = hashB.c_str();
        yams_mobile_string_view diff{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diff.data != nullptr);
        CHECK(activeStringViews() == 1U);
        const std::string expected = "--- " + hashA.substr(0, 12) + "\n+++ " + hashB.substr(0, 12) +
                                     "\n@@ -1,3 +1,4 @@\n"
                                     " alpha\n"
                                     "-bravo\n"
                                     "+bravo-changed\n"
                                     " charlie\n"
                                     "+delta\n";
        CHECK(std::string(diff.data, diff.length) == expected);
        yams_mobile_string_view_destroy(&diff);
        CHECK(diff.data == nullptr);
        CHECK(diff.length == 0U);
        CHECK(activeStringViews() == 0U);
    }

    SECTION("diff uses Myers unified hunks for shifted insertions and deletions") {
        const std::string rev1 = "line1\nline2\nline3\nline4\nline5\n"
                                 "line6\nline7\nline8\nline9\nline10\n";
        const std::string rev2 = "line1\ninserted-a\ninserted-b\nline2\nline3\nline4\nline5\n"
                                 "line6\nline7\nline8\nline10\n";
        const auto rev1Path = (docsDir / "myers_v1.txt").string();
        const auto rev2Path = (docsDir / "myers_v2.txt").string();
        std::ofstream(rev1Path, std::ios::binary) << rev1;
        std::ofstream(rev2Path, std::ios::binary) << rev2;
        const auto hash1 = storeFile(rev1Path);
        const auto hash2 = storeFile(rev2Path);

        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hash1.c_str();
        diffReq.hash_b = hash2.c_str();
        yams_mobile_string_view diff{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diff.data != nullptr);
        CHECK(activeStringViews() == 1U);

        const std::string text(diff.data, diff.length);
        CHECK(text.find("--- " + hash1.substr(0, 12) + "\n") == 0U);
        CHECK(text.find("+++ " + hash2.substr(0, 12) + "\n") != std::string::npos);
        CHECK(text.find("@@ -1,4 +1,6 @@\n") != std::string::npos);
        CHECK(text.find("+inserted-a\n+inserted-b\n") != std::string::npos);
        CHECK(text.find("@@ -6,5 +8,4 @@\n") != std::string::npos);
        CHECK(text.find("-line9\n") != std::string::npos);
        // Unchanged interior line must not be spuriously marked deleted/added.
        CHECK(text.find("-line5\n") == std::string::npos);
        CHECK(text.find("+line5\n") == std::string::npos);

        yams_mobile_string_view_destroy(&diff);
        CHECK(diff.data == nullptr);
        CHECK(diff.length == 0U);
        CHECK(activeStringViews() == 0U);
    }

    SECTION("binary content returns unified binary diff notice") {
        const std::string binA("BIN\0\x01\x02\x03", 7);
        const std::string binB("BIN\0\x01\x02\x04", 7);
        const auto binAPath = (docsDir / "blob_a.bin").string();
        const auto binBPath = (docsDir / "blob_b.bin").string();
        {
            std::ofstream outA(binAPath, std::ios::binary);
            outA.write(binA.data(), static_cast<std::streamsize>(binA.size()));
            std::ofstream outB(binBPath, std::ios::binary);
            outB.write(binB.data(), static_cast<std::streamsize>(binB.size()));
        }
        const auto hashBinA = storeFile(binAPath);
        const auto hashBinB = storeFile(binBPath);

        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashBinA.c_str();
        diffReq.hash_b = hashBinB.c_str();
        yams_mobile_string_view diff{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diff.data != nullptr);
        CHECK(activeStringViews() == 1U);
        CHECK(std::string(diff.data, diff.length) == "Binary files " + hashBinA.substr(0, 12) +
                                                         " and " + hashBinB.substr(0, 12) +
                                                         " differ\n");
        yams_mobile_string_view_destroy(&diff);
        CHECK(diff.data == nullptr);
        CHECK(activeStringViews() == 0U);

        // Identical binary payloads return an empty diff.
        diffReq.hash_b = hashBinA.c_str();
        yams_mobile_string_view sameBin{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &sameBin) == YAMS_MOBILE_STATUS_OK);
        CHECK(sameBin.length == 0U);
        yams_mobile_string_view_destroy(&sameBin);
        CHECK(activeStringViews() == 0U);
    }

    SECTION("identical documents produce an empty diff") {
        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashA.c_str();
        diffReq.hash_b = hashA.c_str();
        yams_mobile_string_view diff{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diff.data != nullptr);
        CHECK(diff.length == 0U);
        yams_mobile_string_view_destroy(&diff);
        CHECK(diff.data == nullptr);
        CHECK(activeStringViews() == 0U);
    }

    SECTION("missing hashes map to not_found") {
        const std::string missing(64, 'f');
        yams_mobile_cat_request catReq{};
        catReq.header = yams_mobile_request_header_default();
        catReq.hash = missing.c_str();
        yams_mobile_string_view content{};
        CHECK(yams_mobile_cat(ctx, &catReq, &content) == YAMS_MOBILE_STATUS_NOT_FOUND);

        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashA.c_str();
        diffReq.hash_b = missing.c_str();
        yams_mobile_string_view diff{};
        CHECK(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_NOT_FOUND);
    }

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Embedded mobile list_versions returns the path series oldest first", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    const auto cacheDir = workingDir + "/cache";
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    const auto docsDir = std::filesystem::path(workingDir) / "docs";
    std::filesystem::create_directories(docsDir);
    const auto notePath = (docsDir / "note.md").string();
    const auto otherPath = (docsDir / "other.md").string();

    auto storeContent = [&](const std::string& path, const std::string& content) {
        std::ofstream(path, std::ios::binary | std::ios::trunc) << content;
        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = path.c_str();
        store.sync_now = 1;
        yams_mobile_string_view hash{};
        REQUIRE(store_document_with_retry(ctx, store, &hash, std::chrono::seconds(5)));
        INFO(yams_mobile_last_error_message());
        REQUIRE(hash.length > 0U);
        return std::string(hash.data, hash.length);
    };
    const auto v1 = storeContent(notePath, "first draft\n");
    const auto v2 = storeContent(notePath, "second draft\n");
    const auto v3 = storeContent(notePath, "third draft\n");
    (void)storeContent(otherPath, "unrelated\n");

    auto listVersions = [&](const char* path, const char* hash) {
        yams_mobile_versions_request req{};
        req.header = yams_mobile_request_header_default();
        req.path = path;
        req.document_hash = hash;
        yams_mobile_metadata_result_t* result = nullptr;
        REQUIRE(yams_mobile_list_versions(ctx, &req, &result) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(result != nullptr);
        const auto view = yams_mobile_metadata_result_json(result);
        auto parsed = nlohmann::json::parse(std::string(view.data, view.length));
        yams_mobile_metadata_result_destroy(result);
        return parsed;
    };

    SECTION("by path: every version, oldest first, newest marked latest") {
        const auto versions = listVersions(notePath.c_str(), nullptr);
        REQUIRE(versions.is_array());
        REQUIRE(versions.size() == 3U);
        CHECK(versions[0].at("hash") == v1);
        CHECK(versions[1].at("hash") == v2);
        CHECK(versions[2].at("hash") == v3);
        CHECK(versions[2].at("isLatest") == true);
        CHECK(versions[0].at("isLatest") == false);
        CHECK(versions[0].at("version").get<std::int64_t>() <
              versions[2].at("version").get<std::int64_t>());
    }

    SECTION("by any version's hash resolves the same series") {
        const auto versions = listVersions(nullptr, v1.c_str());
        REQUIRE(versions.size() == 3U);
        CHECK(versions[2].at("hash") == v3);
    }

    SECTION("missing arguments and unknown hash are rejected") {
        yams_mobile_versions_request req{};
        req.header = yams_mobile_request_header_default();
        yams_mobile_metadata_result_t* result = nullptr;
        CHECK(yams_mobile_list_versions(ctx, &req, &result) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(result == nullptr);
        const std::string unknown(64, 'a');
        req.document_hash = unknown.c_str();
        CHECK(yams_mobile_list_versions(ctx, &req, &result) == YAMS_MOBILE_STATUS_NOT_FOUND);
        CHECK(yams_mobile_list_versions(nullptr, &req, &result) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    }

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Mobile daemon mode context fails gracefully when socket is missing", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_DAEMON;
    config.daemon_socket_path = "/tmp/yams_mobile_nonexistent_socket_test.sock";

    yams_mobile_context_t* ctx = nullptr;
    const auto status = yams_mobile_context_create(&config, &ctx);

    CHECK(status != YAMS_MOBILE_STATUS_OK);
    CHECK(ctx == nullptr);

    const char* err = yams_mobile_last_error_message();
    REQUIRE(err != nullptr);
    CHECK(std::strlen(err) > 0U);
}

TEST_CASE("Mobile invalid backend mode is rejected", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = 99;

    yams_mobile_context_t* ctx = nullptr;
    const auto status = yams_mobile_context_create(&config, &ctx);
    CHECK(status == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(ctx == nullptr);
}

TEST_CASE("Embedded mobile graph query returns corpus graph state", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams::test::FixtureManager fixtures;
    auto spec = yams::test::mobileSearchCorpusSpec();
    auto corpus = fixtures.createSearchCorpus(spec);
    REQUIRE_FALSE(corpus.fixtures.empty());

    const auto documentPath = corpus.fixtures.front().path.string();
    yams_mobile_document_store_request store{};
    store.header = yams_mobile_request_header_default();
    store.path = documentPath.c_str();
    store.sync_now = 1;

    yams_mobile_string_view stored_hash{};
    REQUIRE(yams_mobile_store_document(ctx, &store, &stored_hash) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(stored_hash.length > 0U);
    const auto hashString = std::string(stored_hash.data, stored_hash.length);

    yams_mobile_graph_query_request graphReq{};
    graphReq.header = yams_mobile_request_header_default();
    graphReq.document_hash = hashString.c_str();
    graphReq.max_depth = 1;
    graphReq.max_results = 10;
    yams_mobile_graph_query_result_t* graphResult = nullptr;

    REQUIRE(yams_mobile_graph_query(ctx, &graphReq, &graphResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(graphResult != nullptr);

    const auto graphJson = yams_mobile_graph_query_result_json(graphResult);
    REQUIRE(graphJson.data != nullptr);
    const auto parsed = nlohmann::json::parse(std::string(graphJson.data, graphJson.length));
    CHECK(parsed.contains("kgAvailable"));
    CHECK(parsed.at("kgAvailable").template get<bool>());
    CHECK(parsed.contains("originNode"));
    CHECK(parsed.at("originNode").at("documentHash").template get<std::string>() == hashString);
    CHECK(parsed.contains("connectedNodes"));
    CHECK(parsed.contains("edges"));

    yams_mobile_graph_query_result_destroy(graphResult);

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Embedded mobile corpus status reports readiness without warmup control",
          "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams::test::FixtureManager fixtures;
    auto spec = yams::test::mobileSearchCorpusSpec();
    auto corpus = fixtures.createSearchCorpus(spec);
    REQUIRE_FALSE(corpus.fixtures.empty());

    const auto documentPath = corpus.fixtures.front().path.string();
    yams_mobile_document_store_request store{};
    store.header = yams_mobile_request_header_default();
    store.path = documentPath.c_str();

    yams_mobile_string_view stored_hash{};
    REQUIRE(yams_mobile_store_document(ctx, &store, &stored_hash) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(stored_hash.length > 0U);

    yams_mobile_vector_status_request statusReq{};
    statusReq.header = yams_mobile_request_header_default();
    statusReq.warmup = 1;

    yams_mobile_vector_status_result_t* statusResult = nullptr;
    REQUIRE(yams_mobile_get_vector_status(ctx, &statusReq, &statusResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(statusResult != nullptr);

    const auto statusJson = yams_mobile_vector_status_result_json(statusResult);
    REQUIRE(statusJson.data != nullptr);
    const auto parsed = nlohmann::json::parse(std::string(statusJson.data, statusJson.length));
    CHECK(parsed.at("statusType").template get<std::string>() == "corpus");
    CHECK(parsed.at("backendMode").template get<std::string>() == "embedded");
    CHECK(parsed.at("documents").template get<std::uint64_t>() >= 1U);
    CHECK(parsed.at("indexedDocuments").template get<std::uint64_t>() >= 1U);
    CHECK(parsed.at("corpusReady").template get<bool>());
    CHECK(parsed.at("indexReady").template get<bool>());
    CHECK_FALSE(parsed.at("supportsWarmup").template get<bool>());
    CHECK(parsed.at("warmupRequested").template get<bool>());
    CHECK(parsed.at("warmupIgnored").template get<bool>());
    CHECK(parsed.contains("corpusStats"));
    CHECK(parsed.at("corpusStats").at("doc_count").template get<std::int64_t>() >= 1);

    // Embedded contexts now initialize in-process Simeon (simeon-v1-384) embeddings and
    // VectorDatabase, so storing a text document populates vectors and enables semantic search.
    CHECK(parsed.at("searchEngineReady").template get<bool>());
    CHECK(parsed.at("hybridAvailable").template get<bool>());
    CHECK(parsed.at("semanticAvailable").template get<bool>());
    CHECK(parsed.value("vectorCount", 0ULL) >= 1U);
    CHECK(parsed.value("embeddingModel", std::string{}) == "simeon-v1-384");
    CHECK(parsed.value("embeddingDim", 0ULL) == 384U);
    CHECK_FALSE(parsed.at("searchEngineDetail").template get<std::string>().empty());
    const auto& readiness = parsed.at("readiness");
    CHECK(readiness.at("search_engine").template get<bool>());
    CHECK(readiness.at("hybrid_search").template get<bool>());
    CHECK(readiness.at("semantic_search").template get<bool>());
    CHECK(readiness.at("embeddings").template get<bool>());

    // The downloader's store lives under the context's working directory, not $HOME.
    CHECK(std::filesystem::is_directory(std::filesystem::path(workingDir) / "downloads" /
                                        "storage" / "objects"));

    yams_mobile_vector_status_result_destroy(statusResult);
    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Embedded mobile Simeon embeddings and hybrid search benchmark",
          "[mobile][abi][simeon]") {
    const auto workingDir = make_unique_temp_dir();
    const auto cacheDir = workingDir + "/cache";
    TempDirGuard guard(workingDir);

    const auto tCreateStart = std::chrono::steady_clock::now();
    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);
    const auto createMs =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - tCreateStart)
            .count();

    yams_mobile_embedding_info embInfo{};
    REQUIRE(yams_mobile_get_embedding_info(ctx, &embInfo) == YAMS_MOBILE_STATUS_OK);
    CHECK(embInfo.available == 1U);
    CHECK(embInfo.dim == 384U);

    yams_mobile_model_list_result* modelList = nullptr;
    REQUIRE(yams_mobile_list_models(ctx, &modelList) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(modelList != nullptr);
    REQUIRE(modelList->count == 1U);
    CHECK(std::string(modelList->models[0].name) == "simeon-v1-384");
    CHECK(modelList->models[0].dim == 384U);
    CHECK(modelList->models[0].is_loaded == 1U);
    yams_mobile_model_list_result_destroy(modelList);

    const auto docsDir = std::filesystem::path(workingDir) / "bench_docs";
    std::filesystem::create_directories(docsDir);

    struct SampleDoc {
        const char* name;
        const char* body;
    };
    const SampleDoc samples[] = {
        {"offline_sync.md",
         "# Offline P2P Sync Protocol\nLocal peer-to-peer synchronization over LAN using Tailscale "
         "or mDNS keeps mobile vaults consistent without cloud servers. Content-addressed SHA-256 "
         "blobs are transferred incrementally with Zstd compression.\n"},
        {"sqlite_tuning.md",
         "# Mobile SQLite Memory Tuning\nBounded WAL journal_size_limit, incremental auto_vacuum, "
         "and a 2MB page cache keep embedded database RAM low on Android foldables and phones.\n"},
        {"foldable_ux.md",
         "# Dual-Pane Foldable Navigation\nLarge inner displays on Galaxy Z Fold devices benefit "
         "from a persistent navigation rail, split master-detail reader, and one-tap local file "
         "access.\n"},
        {"crypto_keys.md",
         "# Content Addressing and Integrity\nEvery stored document is hashed with SHA-256 so "
         "duplicate files deduplicate automatically and revisions form a verifiable parent "
         "chain.\n"},
        {"simeon_vectors.md",
         "# Model-Free SIMD Embeddings\nSimeon projects text into normalized 384-dimensional "
         "vectors using pure C++ SIMD hashing without ONNX Runtime or multi-hundred-megabyte "
         "neural weights.\n"},
    };

    constexpr int kDocs = 25;
    std::uint64_t totalRawBytes = 0;
    const auto tStoreStart = std::chrono::steady_clock::now();
    for (int i = 0; i < kDocs; ++i) {
        const auto& base = samples[i % 5];
        const auto filePath = docsDir / ("doc_" + std::to_string(i) + "_" + base.name);
        std::string payload = std::string(base.body) + "\nDocument index: " + std::to_string(i) +
                              "\nExtra context: mobile knowledge graph, hybrid retrieval, local "
                              "vault storage, semantic similarity.\n";
        totalRawBytes += payload.size();
        std::ofstream out(filePath, std::ios::binary);
        out << payload;
        out.close();

        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        const auto pathStr = filePath.string();
        store.path = pathStr.c_str();
        store.sync_now = 1;
        yams_mobile_string_view hash{};
        REQUIRE(yams_mobile_store_document(ctx, &store, &hash) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(hash.length > 0U);
    }
    const auto storeTotalMs =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - tStoreStart)
            .count();

    yams_mobile_vector_status_request statusReq{};
    statusReq.header = yams_mobile_request_header_default();
    yams_mobile_vector_status_result_t* statusResult = nullptr;
    REQUIRE(yams_mobile_get_vector_status(ctx, &statusReq, &statusResult) == YAMS_MOBILE_STATUS_OK);
    const auto statusJson = yams_mobile_vector_status_result_json(statusResult);
    const auto parsedStatus =
        nlohmann::json::parse(std::string(statusJson.data, statusJson.length));
    CHECK(parsedStatus.value("vectorCount", 0ULL) == static_cast<std::uint64_t>(kDocs));
    CHECK(parsedStatus.value("semanticAvailable", false));
    yams_mobile_vector_status_result_destroy(statusResult);

    // Run 5 hybrid searches and measure latency
    const char* queries[] = {
        "peer to peer sync over local network",   "reduce sqlite memory footprint on android",
        "dual pane layout for foldable screen",   "384 dimensional vector embeddings without onnx",
        "content addressed deduplication sha256",
    };
    const auto tSearchStart = std::chrono::steady_clock::now();
    std::size_t totalHits = 0;
    for (const char* q : queries) {
        yams_mobile_search_request sreq{};
        sreq.header = yams_mobile_request_header_default();
        sreq.query = q;
        sreq.limit = 5;
        yams_mobile_search_result_t* sres = nullptr;
        REQUIRE(yams_mobile_search_execute(ctx, &sreq, &sres) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(sres != nullptr);
        const auto payload = yams_mobile_search_result_json(sres);
        const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length));
        const auto hits = parsed.value("total", 0ULL);
        CHECK(hits >= 1U);
        totalHits += hits;
        yams_mobile_search_result_destroy(sres);
    }
    const auto searchTotalMs =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - tSearchStart)
            .count();

    auto fileSizeOrZero = [](const std::filesystem::path& p) -> std::uint64_t {
        std::error_code ec;
        return std::filesystem::exists(p, ec) ? std::filesystem::file_size(p, ec) : 0ULL;
    };
    std::uint64_t storageBytes = 0;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(
             std::filesystem::path(workingDir) / "storage")) {
        if (entry.is_regular_file()) {
            storageBytes += entry.file_size();
        }
    }
    const auto metaBytes = fileSizeOrZero(std::filesystem::path(workingDir) / "yams_mobile.db");
    const auto vecBytes = fileSizeOrZero(std::filesystem::path(workingDir) / "vectors.db");

    std::cout << "[SIMEON_BENCH] context_create_ms=" << createMs << " docs=" << kDocs
              << " raw_bytes=" << totalRawBytes << " store_plus_embed_total_ms=" << storeTotalMs
              << " store_plus_embed_avg_ms=" << (storeTotalMs / kDocs)
              << " hybrid_search_5q_total_ms=" << searchTotalMs
              << " hybrid_search_avg_ms=" << (searchTotalMs / 5.0) << " total_hits=" << totalHits
              << " meta_db_bytes=" << metaBytes << " vectors_db_bytes=" << vecBytes
              << " storage_bytes=" << storageBytes << std::endl;

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Daemon mobile get_document honors include_content flag", "[mobile][abi][daemon]") {
    yams::test::DaemonHarness harness({.enableAutoRepair = false});
    REQUIRE(harness.start(std::chrono::seconds(10)));

    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);
    const auto documentPath = std::filesystem::path(workingDir) / "daemon-mobile-note.txt";

    {
        std::ofstream out(documentPath);
        REQUIRE(out.is_open());
        out << "offline memory for daemon mobile bindings test\n";
    }

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_DAEMON;
    const auto daemonSocketPath = harness.socketPath().string();
    config.daemon_socket_path = daemonSocketPath.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams_mobile_document_store_request store{};
    store.header = yams_mobile_request_header_default();
    store.path = documentPath.c_str();

    yams_mobile_string_view stored_hash{};
    REQUIRE(yams_mobile_store_document(ctx, &store, &stored_hash) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(stored_hash.length > 0U);

    const auto hashString = std::string(stored_hash.data, stored_hash.length);
    REQUIRE(wait_for_document(ctx, hashString, std::chrono::seconds(5)));

    yams_mobile_document_get_request getWithoutContent{};
    getWithoutContent.header = yams_mobile_request_header_default();
    getWithoutContent.document_hash = hashString.c_str();
    getWithoutContent.include_content = 0;
    getWithoutContent.include_extracted_text = 0;

    yams_mobile_document_get_result_t* noContentResult = nullptr;
    REQUIRE(yams_mobile_get_document(ctx, &getWithoutContent, &noContentResult) ==
            YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(noContentResult != nullptr);

    const auto noContentPayload = yams_mobile_document_get_result_json(noContentResult);
    REQUIRE(noContentPayload.data != nullptr);
    const auto noContentBody = yams_mobile_document_get_result_content(noContentResult);
    CHECK((noContentBody.data == nullptr || noContentBody.length == 0U));
    yams_mobile_document_get_result_destroy(noContentResult);

    yams_mobile_document_get_request getWithContent{};
    getWithContent.header = yams_mobile_request_header_default();
    getWithContent.document_hash = hashString.c_str();
    getWithContent.include_content = 1;
    getWithContent.include_extracted_text = 0;

    yams_mobile_document_get_result_t* withContentResult = nullptr;
    REQUIRE(yams_mobile_get_document(ctx, &getWithContent, &withContentResult) ==
            YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(withContentResult != nullptr);

    const auto withContentBody = yams_mobile_document_get_result_content(withContentResult);
    REQUIRE(withContentBody.data != nullptr);
    CHECK(withContentBody.length > 0U);
    const auto withContentString = std::string(withContentBody.data, withContentBody.length);
    CHECK(withContentString.find("offline memory for daemon mobile bindings test") !=
          std::string::npos);
    yams_mobile_document_get_result_destroy(withContentResult);

    yams_mobile_context_destroy(ctx);
    harness.stop();
}

TEST_CASE("Mobile update_document returns a stable payload shape across backends",
          "[mobile][abi][parity]") {
    auto run_case = [](yams_mobile_backend_mode backendMode) {
        const auto workingDir = make_unique_temp_dir();
        TempDirGuard guard(workingDir);
        const auto documentPath = std::filesystem::path(workingDir) / "mobile-update-shape.txt";

        {
            std::ofstream out(documentPath);
            REQUIRE(out.is_open());
            out << "stable update payload\n";
        }

        std::optional<yams::test::DaemonHarness> harness;
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = backendMode;
        std::string daemonSocketPath;
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            harness.emplace(yams::test::DaemonHarnessOptions{.enableAutoRepair = false});
            REQUIRE(harness->start(std::chrono::seconds(10)));
            daemonSocketPath = harness->socketPath().string();
            config.daemon_socket_path = daemonSocketPath.c_str();
        }

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(ctx != nullptr);

        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = documentPath.c_str();

        yams_mobile_string_view storedHash{};
        REQUIRE(store_document_with_retry(ctx, store, &storedHash, std::chrono::seconds(5)));
        INFO(yams_mobile_last_error_message());
        REQUIRE(storedHash.length > 0U);

        const auto hashString = std::string(storedHash.data, storedHash.length);
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            REQUIRE(wait_for_document(ctx, hashString, std::chrono::seconds(5)));
        }

        const char* addTags[] = {"stable-tag", nullptr};
        const char* metadataKeys[] = {"source", nullptr};
        const char* metadataValues[] = {"stable-shape-test", nullptr};

        yams_mobile_update_request updateReq{};
        updateReq.header = yams_mobile_request_header_default();
        updateReq.hash = hashString.c_str();
        updateReq.add_tags = addTags;
        updateReq.add_tag_count = 1;
        updateReq.metadata_keys = metadataKeys;
        updateReq.metadata_values = metadataValues;
        updateReq.metadata_count = 1;

        yams_mobile_update_result_t* updateResult = nullptr;
        REQUIRE(yams_mobile_update_document(ctx, &updateReq, &updateResult) ==
                YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(updateResult != nullptr);

        const auto updateJson = yams_mobile_update_result_json(updateResult);
        REQUIRE(updateJson.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(updateJson.data, updateJson.length));
        require_stable_update_payload(parsed, hashString);

        yams_mobile_update_result_destroy(updateResult);
        yams_mobile_context_destroy(ctx);
        if (harness) {
            harness->stop();
        }
    };

    SECTION("embedded") {
        run_case(YAMS_MOBILE_BACKEND_EMBEDDED);
    }

    SECTION("daemon") {
        run_case(YAMS_MOBILE_BACKEND_DAEMON);
    }
}

TEST_CASE("Mobile search returns a stable payload shape across backends", "[mobile][abi][parity]") {
    auto run_case = [](yams_mobile_backend_mode backendMode) {
        const auto workingDir = make_unique_temp_dir();
        TempDirGuard guard(workingDir);
        const auto documentPath = std::filesystem::path(workingDir) / "mobile-search-shape.txt";

        {
            std::ofstream out(documentPath);
            REQUIRE(out.is_open());
            out << "offline search parity test\n";
        }

        std::optional<yams::test::DaemonHarness> harness;
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = backendMode;
        std::string daemonSocketPath;
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            harness.emplace(yams::test::DaemonHarnessOptions{.enableAutoRepair = false});
            REQUIRE(harness->start(std::chrono::seconds(10)));
            daemonSocketPath = harness->socketPath().string();
            config.daemon_socket_path = daemonSocketPath.c_str();
        }

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(ctx != nullptr);

        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = documentPath.c_str();

        yams_mobile_string_view storedHash{};
        REQUIRE(store_document_with_retry(ctx, store, &storedHash, std::chrono::seconds(5)));
        INFO(yams_mobile_last_error_message());
        REQUIRE(storedHash.length > 0U);

        const auto hashString = std::string(storedHash.data, storedHash.length);
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            REQUIRE(wait_for_document(ctx, hashString, std::chrono::seconds(5)));
        }
        constexpr const char* kSearchQuery = "mobile-search-shape.txt";
        REQUIRE(wait_for_search_results(ctx, kSearchQuery, std::chrono::seconds(30)));

        yams_mobile_search_request searchReq{};
        searchReq.header = yams_mobile_request_header_default();
        searchReq.query = kSearchQuery;
        searchReq.limit = 10;

        yams_mobile_search_result_t* searchResult = nullptr;
        REQUIRE(yams_mobile_search_execute(ctx, &searchReq, &searchResult) ==
                YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(searchResult != nullptr);

        const auto payload = yams_mobile_search_result_json(searchResult);
        REQUIRE(payload.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length));
        REQUIRE(parsed.contains("total"));
        REQUIRE(parsed.contains("type"));
        REQUIRE(parsed.contains("executionTimeMs"));
        REQUIRE(parsed.contains("usedHybrid"));
        REQUIRE(parsed.contains("results"));
        CHECK_FALSE(parsed.at("type").template get<std::string>().empty());
        CHECK(parsed.at("usedHybrid").template get<bool>() ==
              (parsed.at("type").template get<std::string>() == "hybrid"));

        const auto& results = parsed.at("results");
        REQUIRE_FALSE(results.empty());
        const auto& first = results.front();
        CHECK(first.contains("id"));
        CHECK(first.contains("hash"));
        CHECK(first.contains("title"));
        CHECK(first.contains("path"));
        CHECK(first.contains("fileName"));
        CHECK(first.contains("score"));
        CHECK(first.contains("mimeType"));
        CHECK(first.contains("fileType"));
        CHECK(first.contains("size"));
        CHECK(first.contains("created"));
        CHECK(first.contains("modified"));
        CHECK(first.contains("indexed"));

        yams_mobile_search_result_destroy(searchResult);
        yams_mobile_context_destroy(ctx);
        if (harness) {
            harness->stop();
        }
    };

    SECTION("embedded") {
        run_case(YAMS_MOBILE_BACKEND_EMBEDDED);
    }

    SECTION("daemon") {
        run_case(YAMS_MOBILE_BACKEND_DAEMON);
    }
}

TEST_CASE("Mobile list_documents returns a stable payload shape across backends",
          "[mobile][abi][parity]") {
    const auto run_case = [](std::uint32_t backendMode) {
        const auto workingDir = make_unique_temp_dir();
        TempDirGuard guard(workingDir);
        const auto documentPath = std::filesystem::path(workingDir) / "mobile-list-shape.txt";

        {
            std::ofstream out(documentPath);
            REQUIRE(out.is_open());
            out << "list parity test\n";
        }

        std::optional<yams::test::DaemonHarness> harness;
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = backendMode;
        std::string daemonSocketPath;
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            harness.emplace(yams::test::DaemonHarnessOptions{.enableAutoRepair = false});
            REQUIRE(harness->start(std::chrono::seconds(10)));
            daemonSocketPath = harness->socketPath().string();
            config.daemon_socket_path = daemonSocketPath.c_str();
        }

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(ctx != nullptr);

        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = documentPath.c_str();

        yams_mobile_string_view storedHash{};
        REQUIRE(store_document_with_retry(ctx, store, &storedHash, std::chrono::seconds(5)));
        INFO(yams_mobile_last_error_message());
        REQUIRE(storedHash.length > 0U);

        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            const auto hashString = std::string(storedHash.data, storedHash.length);
            REQUIRE(wait_for_document(ctx, hashString, std::chrono::seconds(5)));
        }

        yams_mobile_list_request listReq{};
        listReq.header = yams_mobile_request_header_default();
        listReq.limit = 10;

        yams_mobile_list_result_t* listResult = nullptr;
        REQUIRE(yams_mobile_list_documents(ctx, &listReq, &listResult) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(listResult != nullptr);

        const auto payload = yams_mobile_list_result_json(listResult);
        REQUIRE(payload.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length));
        REQUIRE(parsed.contains("count"));
        REQUIRE(parsed.contains("totalFound"));
        REQUIRE(parsed.contains("hasMore"));
        REQUIRE(parsed.contains("executionTimeMs"));
        REQUIRE(parsed.contains("documents"));

        const auto& documents = parsed.at("documents");
        REQUIRE_FALSE(documents.empty());
        const auto& first = documents.front();
        CHECK(first.contains("name"));
        CHECK(first.contains("fileName"));
        CHECK(first.contains("hash"));
        CHECK(first.contains("path"));
        CHECK(first.contains("extension"));
        CHECK(first.contains("size"));
        CHECK(first.contains("mimeType"));
        CHECK(first.contains("fileType"));
        CHECK(first.contains("created"));
        CHECK(first.contains("modified"));
        CHECK(first.contains("indexed"));

        yams_mobile_list_result_destroy(listResult);
        yams_mobile_context_destroy(ctx);
        if (harness) {
            harness->stop();
        }
    };

    SECTION("embedded") {
        run_case(YAMS_MOBILE_BACKEND_EMBEDDED);
    }

    SECTION("daemon") {
        run_case(YAMS_MOBILE_BACKEND_DAEMON);
    }
}

TEST_CASE("Mobile remove_document returns not_found across backends for missing hashes",
          "[mobile][abi][parity]") {
    const auto run_case = [](std::uint32_t backendMode) {
        const auto workingDir = make_unique_temp_dir();
        TempDirGuard guard(workingDir);

        std::optional<yams::test::DaemonHarness> harness;
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = backendMode;
        std::string daemonSocketPath;
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            harness.emplace(yams::test::DaemonHarnessOptions{.enableAutoRepair = false});
            REQUIRE(harness->start(std::chrono::seconds(10)));
            daemonSocketPath = harness->socketPath().string();
            config.daemon_socket_path = daemonSocketPath.c_str();
        }

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);

        const auto status = yams_mobile_remove_document(
            ctx, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        CHECK(status == YAMS_MOBILE_STATUS_NOT_FOUND);

        yams_mobile_context_destroy(ctx);
        if (harness) {
            harness->stop();
        }
    };

    SECTION("embedded") {
        run_case(YAMS_MOBILE_BACKEND_EMBEDDED);
    }

    SECTION("daemon") {
        run_case(YAMS_MOBILE_BACKEND_DAEMON);
    }
}

TEST_CASE("Mobile delete_by_name returns an empty result across backends when nothing matches",
          "[mobile][abi][parity]") {
    const auto run_case = [](std::uint32_t backendMode) {
        const auto workingDir = make_unique_temp_dir();
        TempDirGuard guard(workingDir);

        std::optional<yams::test::DaemonHarness> harness;
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = backendMode;
        std::string daemonSocketPath;
        if (backendMode == YAMS_MOBILE_BACKEND_DAEMON) {
            harness.emplace(yams::test::DaemonHarnessOptions{.enableAutoRepair = false});
            REQUIRE(harness->start(std::chrono::seconds(10)));
            daemonSocketPath = harness->socketPath().string();
            config.daemon_socket_path = daemonSocketPath.c_str();
        }

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);

        yams_mobile_delete_request deleteReq{};
        deleteReq.header = yams_mobile_request_header_default();
        deleteReq.name = "missing-mobile-delete.txt";

        yams_mobile_delete_result_t* deleteResult = nullptr;
        REQUIRE(yams_mobile_delete_by_name(ctx, &deleteReq, &deleteResult) ==
                YAMS_MOBILE_STATUS_OK);
        REQUIRE(deleteResult != nullptr);

        const auto payload = yams_mobile_delete_result_json(deleteResult);
        REQUIRE(payload.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(payload.data, payload.length));
        CHECK(parsed.value("dryRun", true) == false);
        CHECK(parsed.value("count", 1ULL) == 0ULL);
        REQUIRE(parsed.contains("deleted"));
        REQUIRE(parsed.contains("errors"));
        CHECK(parsed.at("deleted").empty());
        CHECK(parsed.at("errors").empty());

        yams_mobile_delete_result_destroy(deleteResult);
        yams_mobile_context_destroy(ctx);
        if (harness) {
            harness->stop();
        }
    };

    SECTION("embedded") {
        run_case(YAMS_MOBILE_BACKEND_EMBEDDED);
    }

    SECTION("daemon") {
        run_case(YAMS_MOBILE_BACKEND_DAEMON);
    }
}

TEST_CASE("Daemon mobile context destroy releases its daemon connections",
          "[mobile][abi][daemon]") {
    yams::test::DaemonHarness harness({.enableAutoRepair = false});
    REQUIRE(harness.start(std::chrono::seconds(10)));
    auto* server = harness.daemon()->getSocketServer();
    REQUIRE(server != nullptr);
    const auto baseline = server->activeConnections();

    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);
    const auto documentPath = std::filesystem::path(workingDir) / "daemon-mobile-release.txt";
    std::ofstream(documentPath) << "daemon connection release test\n";

    const auto daemonSocketPath = harness.socketPath().string();
    for (int round = 0; round < 2; ++round) {
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = workingDir.c_str();
        config.backend_mode = YAMS_MOBILE_BACKEND_DAEMON;
        config.daemon_socket_path = daemonSocketPath.c_str();

        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());

        const auto path = documentPath.string();
        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = path.c_str();
        yams_mobile_string_view hash{};
        REQUIRE(store_document_with_retry(ctx, store, &hash, std::chrono::seconds(5)));
        REQUIRE(
            wait_for_document(ctx, std::string(hash.data, hash.length), std::chrono::seconds(5)));

        yams_mobile_context_destroy(ctx);
    }

    // The server observes a client close asynchronously, so poll briefly. A context
    // that leaves pooled sockets open keeps this count above baseline indefinitely.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (server->activeConnections() > baseline && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    CHECK(server->activeConnections() <= baseline);

    harness.stop();
}

TEST_CASE("Daemon mobile corpus status reports readiness without warmup control",
          "[mobile][abi][daemon]") {
    yams::test::DaemonHarness harness({.enableAutoRepair = false});
    REQUIRE(harness.start(std::chrono::seconds(10)));

    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);
    const auto documentPath = std::filesystem::path(workingDir) / "daemon-mobile-status.txt";

    {
        std::ofstream out(documentPath);
        REQUIRE(out.is_open());
        out << "daemon corpus status test\n";
    }

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_DAEMON;
    const auto daemonSocketPath = harness.socketPath().string();
    config.daemon_socket_path = daemonSocketPath.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams_mobile_document_store_request store{};
    store.header = yams_mobile_request_header_default();
    store.path = documentPath.c_str();

    yams_mobile_string_view stored_hash{};
    REQUIRE(store_document_with_retry(ctx, store, &stored_hash, std::chrono::seconds(5)));
    INFO(yams_mobile_last_error_message());
    REQUIRE(stored_hash.length > 0U);

    const auto hashString = std::string(stored_hash.data, stored_hash.length);
    REQUIRE(wait_for_document(ctx, hashString, std::chrono::seconds(5)));
    REQUIRE(wait_for_corpus_status_documents(ctx, 1, std::chrono::seconds(5)));

    yams_mobile_vector_status_request statusReq{};
    statusReq.header = yams_mobile_request_header_default();
    statusReq.warmup = 1;

    yams_mobile_vector_status_result_t* statusResult = nullptr;
    REQUIRE(yams_mobile_get_vector_status(ctx, &statusReq, &statusResult) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(statusResult != nullptr);

    const auto statusJson = yams_mobile_vector_status_result_json(statusResult);
    REQUIRE(statusJson.data != nullptr);
    const auto parsed = nlohmann::json::parse(std::string(statusJson.data, statusJson.length));
    CHECK(parsed.at("statusType").template get<std::string>() == "corpus");
    CHECK(parsed.at("backendMode").template get<std::string>() == "daemon");
    CHECK(parsed.at("documents").template get<std::uint64_t>() >= 1U);
    CHECK(parsed.at("indexedDocuments").template get<std::uint64_t>() >= 1U);
    CHECK(parsed.at("corpusReady").template get<bool>());
    CHECK(parsed.at("indexReady").template get<bool>());
    CHECK_FALSE(parsed.at("supportsWarmup").template get<bool>());
    CHECK(parsed.at("warmupRequested").template get<bool>());
    CHECK(parsed.at("warmupIgnored").template get<bool>());
    CHECK(parsed.contains("corpusStats"));
    CHECK(parsed.at("corpusStats").at("doc_count").template get<std::int64_t>() >= 1);

    yams_mobile_vector_status_result_destroy(statusResult);
    yams_mobile_context_destroy(ctx);
    harness.stop();
}

TEST_CASE("Embedded mobile SQLite pool applies mobile RAM and WAL caps", "[mobile][abi][sqlite]") {
    const auto workingDir = make_unique_temp_dir();
    const auto cacheDir = workingDir + "/cache";
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.cache_directory = cacheDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    yams_mobile_string_view report{};
    REQUIRE(yams_mobile_doctor(ctx, &report) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(report.data != nullptr);
    REQUIRE(report.length > 0U);

    const auto parsed = nlohmann::json::parse(std::string(report.data, report.length));
    REQUIRE(parsed.contains("sqlite"));
    const auto& sqlite = parsed.at("sqlite");
    CHECK(sqlite.at("cacheSize").template get<std::int64_t>() == -2000);
    CHECK(sqlite.at("walAutocheckpoint").template get<std::int64_t>() == 250);
    CHECK(sqlite.at("journalSizeLimit").template get<std::int64_t>() == 1048576);

    REQUIRE(parsed.contains("vectorDb"));
    const auto& vectorDb = parsed.at("vectorDb");
    CHECK(vectorDb.at("sqliteCacheSizeKb").template get<std::int64_t>() == 2000);
    CHECK(vectorDb.at("sqliteWalAutocheckpointPages").template get<std::int64_t>() == 250);
    CHECK(vectorDb.at("sqliteJournalSizeLimitBytes").template get<std::int64_t>() == 1048576);

    yams_mobile_doctor_result_destroy(&report);
    CHECK(report.data == nullptr);
    CHECK(report.length == 0U);

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Mobile string view results are reclaimed on destroy and thread-safe",
          "[mobile][abi][memory]") {
    const auto workingDir = make_unique_temp_dir();
    const auto cacheDir = workingDir + "/cache";
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.cache_directory = cacheDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    const auto docsDir = std::filesystem::path(workingDir) / "docs";
    std::filesystem::create_directories(docsDir);
    const std::string bodyA = "line1\nline2\nline3\n";
    const std::string bodyB = "line1\nline2-mod\nline3\n";
    const auto pathA = (docsDir / "pool_a.txt").string();
    const auto pathB = (docsDir / "pool_b.txt").string();
    std::ofstream(pathA, std::ios::binary) << bodyA;
    std::ofstream(pathB, std::ios::binary) << bodyB;

    auto storeDoc = [&](const std::string& path) {
        yams_mobile_document_store_request req{};
        req.header = yams_mobile_request_header_default();
        req.path = path.c_str();
        req.sync_now = 1;
        yams_mobile_string_view hash{};
        REQUIRE(store_document_with_retry(ctx, req, &hash, std::chrono::seconds(5)));
        REQUIRE(hash.length > 0U);
        return std::string(hash.data, hash.length);
    };
    const auto hashA = storeDoc(pathA);
    const auto hashB = storeDoc(pathB);

    auto activeStringViews = [&]() -> std::uint64_t {
        yams_mobile_string_view report{};
        REQUIRE(yams_mobile_doctor(ctx, &report) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(report.data != nullptr);
        const auto parsed = nlohmann::json::parse(std::string(report.data, report.length));
        const auto count = parsed.at("activeStringViews").template get<std::uint64_t>();
        yams_mobile_doctor_result_destroy(&report);
        return count;
    };

    // Repeated cat + diff + destroy must not accumulate entries.
    for (int i = 0; i < 40; ++i) {
        yams_mobile_cat_request catReq{};
        catReq.header = yams_mobile_request_header_default();
        catReq.hash = hashA.c_str();
        yams_mobile_string_view content{};
        REQUIRE(yams_mobile_cat(ctx, &catReq, &content) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(std::string(content.data, content.length) == bodyA);
        yams_mobile_cat_result_destroy(&content);
        CHECK(content.data == nullptr);

        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashA.c_str();
        diffReq.hash_b = hashB.c_str();
        yams_mobile_string_view diff{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diff) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diff.length > 0U);
        yams_mobile_string_view_destroy(&diff);
        CHECK(diff.data == nullptr);
    }
    CHECK(activeStringViews() == 0U);

    // Holding a view increments activeStringViews; destroying it immediately reclaims it.
    {
        yams_mobile_cat_request catReq{};
        catReq.header = yams_mobile_request_header_default();
        catReq.hash = hashA.c_str();
        yams_mobile_string_view held{};
        REQUIRE(yams_mobile_cat(ctx, &catReq, &held) == YAMS_MOBILE_STATUS_OK);
        CHECK(activeStringViews() == 1U);
        yams_mobile_cat_result_destroy(&held);
        // Double-destroy is a safe no-op.
        yams_mobile_cat_result_destroy(&held);
        CHECK(activeStringViews() == 0U);
    }

    // Concurrent cat/diff/destroy across threads must remain race-free and leak-free.
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(4);
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&]() {
            for (int i = 0; i < 15; ++i) {
                yams_mobile_cat_request catReq{};
                catReq.header = yams_mobile_request_header_default();
                catReq.hash = hashA.c_str();
                yams_mobile_string_view content{};
                if (yams_mobile_cat(ctx, &catReq, &content) != YAMS_MOBILE_STATUS_OK ||
                    content.data == nullptr || std::string(content.data, content.length) != bodyA) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
                yams_mobile_cat_result_destroy(&content);

                yams_mobile_diff_request diffReq{};
                diffReq.header = yams_mobile_request_header_default();
                diffReq.hash_a = hashA.c_str();
                diffReq.hash_b = hashB.c_str();
                yams_mobile_string_view diff{};
                if (yams_mobile_diff(ctx, &diffReq, &diff) != YAMS_MOBILE_STATUS_OK ||
                    diff.data == nullptr || diff.length == 0U) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
                yams_mobile_string_view_destroy(&diff);
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }
    CHECK(failures.load() == 0);
    CHECK(activeStringViews() == 0U);

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Embedded mobile grep, metadata, and download ABI round trip", "[mobile][abi]") {
    const auto workingDir = make_unique_temp_dir();
    const auto cacheDir = workingDir + "/cache";
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    config.cache_directory = cacheDir.c_str();
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    INFO(yams_mobile_last_error_message());
    REQUIRE(ctx != nullptr);

    const auto docPath = std::filesystem::path(workingDir) / "abi_coverage_note.txt";
    {
        std::ofstream out(docPath, std::ios::binary);
        REQUIRE(out.is_open());
        out << "header line\nunique_mobile_grep_needle_42 appears here\nfooter line\n";
    }

    const char* storeTags[] = {"abi-cov", nullptr};
    yams_mobile_document_store_request storeReq{};
    storeReq.header = yams_mobile_request_header_default();
    const auto docPathStr = docPath.string();
    storeReq.path = docPathStr.c_str();
    storeReq.tags = storeTags;
    storeReq.tag_count = 1;
    storeReq.sync_now = 1;

    yams_mobile_string_view storedHash{};
    REQUIRE(store_document_with_retry(ctx, storeReq, &storedHash, std::chrono::seconds(5)));
    INFO(yams_mobile_last_error_message());
    REQUIRE(storedHash.length > 0U);
    const std::string hashStr(storedHash.data, storedHash.length);

    // Attach custom metadata so get_metadata can verify it.
    const char* metaKeys[] = {"author", nullptr};
    const char* metaVals[] = {"mobile-abi-test", nullptr};
    yams_mobile_update_request updateReq{};
    updateReq.header = yams_mobile_request_header_default();
    updateReq.hash = hashStr.c_str();
    updateReq.metadata_keys = metaKeys;
    updateReq.metadata_values = metaVals;
    updateReq.metadata_count = 1;
    yams_mobile_update_result_t* updateRes = nullptr;
    REQUIRE(yams_mobile_update_document(ctx, &updateReq, &updateRes) == YAMS_MOBILE_STATUS_OK);
    yams_mobile_update_result_destroy(updateRes);

    SECTION("grep execute, json, and destroy return matching lines") {
        yams_mobile_grep_request grepReq{};
        grepReq.header = yams_mobile_request_header_default();
        grepReq.pattern = "unique_mobile_grep_needle_42";
        grepReq.literal = 1;
        grepReq.max_matches = 10;

        yams_mobile_grep_result_t* grepResult = nullptr;
        REQUIRE(yams_mobile_grep_execute(ctx, &grepReq, &grepResult) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(grepResult != nullptr);

        const auto grepJson = yams_mobile_grep_result_json(grepResult);
        REQUIRE(grepJson.data != nullptr);
        REQUIRE(grepJson.length > 0U);
        const auto parsed = nlohmann::json::parse(std::string(grepJson.data, grepJson.length));
        CHECK(parsed.at("totalMatches").template get<std::uint64_t>() >= 1U);
        REQUIRE(parsed.contains("files"));
        REQUIRE_FALSE(parsed.at("files").empty());

        yams_mobile_grep_result_destroy(grepResult);
        yams_mobile_grep_result_destroy(nullptr);
    }

    SECTION("get_metadata, json, and destroy return document tags and metadata") {
        yams_mobile_metadata_request metaReq{};
        metaReq.header = yams_mobile_request_header_default();
        metaReq.document_hash = hashStr.c_str();

        yams_mobile_metadata_result_t* metaResult = nullptr;
        REQUIRE(yams_mobile_get_metadata(ctx, &metaReq, &metaResult) == YAMS_MOBILE_STATUS_OK);
        INFO(yams_mobile_last_error_message());
        REQUIRE(metaResult != nullptr);

        const auto metaJson = yams_mobile_metadata_result_json(metaResult);
        REQUIRE(metaJson.data != nullptr);
        REQUIRE(metaJson.length > 0U);
        const auto parsed = nlohmann::json::parse(std::string(metaJson.data, metaJson.length));
        REQUIRE(parsed.is_array());
        REQUIRE(parsed.size() == 1U);
        const auto& entry = parsed.front();
        CHECK(entry.at("hash").template get<std::string>() == hashStr);
        CHECK(entry.at("name").template get<std::string>() == "abi_coverage_note.txt");
        REQUIRE(entry.contains("metadata"));
        CHECK(entry.at("metadata").at("author").template get<std::string>() == "mobile-abi-test");

        yams_mobile_metadata_result_destroy(metaResult);
        yams_mobile_metadata_result_destroy(nullptr);
    }

    SECTION("download validates arguments and downloads from a local HTTP server") {
        // Argument validation: empty URL must be rejected.
        yams_mobile_download_request badReq{};
        badReq.header = yams_mobile_request_header_default();
        badReq.url = "";
        yams_mobile_string_view badHash{};
        CHECK(yams_mobile_download(ctx, &badReq, &badHash) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

#ifndef _WIN32
        const std::string payload = "hello from local mobile download test server\n";
        int listenFd = ::socket(AF_INET, SOCK_STREAM, 0);
        REQUIRE(listenFd >= 0);

        int opt = 1;
        (void)::setsockopt(listenFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        REQUIRE(::bind(listenFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
        REQUIRE(::listen(listenFd, 4) == 0);

        socklen_t addrLen = sizeof(addr);
        REQUIRE(::getsockname(listenFd, reinterpret_cast<sockaddr*>(&addr), &addrLen) == 0);
        const uint16_t port = ntohs(addr.sin_port);

        std::atomic<bool> stopServer{false};
        std::thread serverThread([&]() {
            timeval tv{};
            tv.tv_sec = 0;
            tv.tv_usec = 100000;
            (void)::setsockopt(listenFd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            while (!stopServer.load(std::memory_order_acquire)) {
                int clientFd = ::accept(listenFd, nullptr, nullptr);
                if (clientFd < 0) {
                    continue;
                }
                char reqBuf[2048]{};
                const auto n = ::recv(clientFd, reqBuf, sizeof(reqBuf) - 1, 0);
                const bool isHead = (n >= 4 && std::strncmp(reqBuf, "HEAD", 4) == 0);
                std::string resp =
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: " +
                    std::to_string(payload.size()) + "\r\nConnection: close\r\n\r\n";
                if (!isHead) {
                    resp += payload;
                }
                std::size_t sent = 0;
                while (sent < resp.size()) {
                    const auto w = ::send(clientFd, resp.data() + sent, resp.size() - sent, 0);
                    if (w <= 0) {
                        break;
                    }
                    sent += static_cast<std::size_t>(w);
                }
                ::close(clientFd);
            }
        });

        const std::string url =
            "http://127.0.0.1:" + std::to_string(port) + "/mobile-download-test.txt";
        const char* dlTags[] = {"downloaded", nullptr};
        const char* dlMetaKeys[] = {"origin", nullptr};
        const char* dlMetaVals[] = {"loopback", nullptr};

        yams_mobile_download_request dlReq{};
        dlReq.header = yams_mobile_request_header_default();
        dlReq.url = url.c_str();
        dlReq.tags = dlTags;
        dlReq.tag_count = 1;
        dlReq.metadata_keys = dlMetaKeys;
        dlReq.metadata_values = dlMetaVals;
        dlReq.metadata_count = 1;
        dlReq.timeout_ms = 5000;
        dlReq.overwrite = 1;

        yams_mobile_string_view dlHash{};
        const auto dlStatus = yams_mobile_download(ctx, &dlReq, &dlHash);
        INFO(yams_mobile_last_error_message());

        stopServer.store(true, std::memory_order_release);
        ::close(listenFd);
        serverThread.join();

        REQUIRE(dlStatus == YAMS_MOBILE_STATUS_OK);
        REQUIRE(dlHash.data != nullptr);
        REQUIRE(dlHash.length > 0U);
#endif
    }

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Mobile sync ABI rejects null and invalid arguments", "[mobile][abi][sync]") {
    yams_mobile_string_view out{};
    CHECK(yams_mobile_sync_status(nullptr, &out) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(nullptr, "{}", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_accept_invite(nullptr, "{}", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_revoke_peer(nullptr, "{}", &out) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_trigger(nullptr, "{}", &out) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);
    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    const auto cacheDir = workingDir + "/cache";
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    CHECK(yams_mobile_sync_status(ctx, nullptr) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, nullptr, &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, "{}", nullptr) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_accept_invite(ctx, nullptr, &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_accept_invite(ctx, "{}", nullptr) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_revoke_peer(ctx, nullptr, &out) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_revoke_peer(ctx, "{}", nullptr) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_trigger(ctx, nullptr, &out) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_trigger(ctx, "{}", nullptr) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    // Malformed JSON and invalid field values
    CHECK(yams_mobile_sync_generate_invite(ctx, "{not-json", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, R"({"host":""})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, R"({"host":"127.0.0.1","port":70000})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, R"({"host":"127.0.0.1","role":"admin"})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_generate_invite(ctx, R"({"host":"127.0.0.1","ttlSec":0})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    CHECK(yams_mobile_sync_accept_invite(ctx, R"({"uri":"https://example.com"})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
    CHECK(yams_mobile_sync_revoke_peer(ctx, R"({"nodeId":"unknown-node","revokedAfterCounter":1})",
                                       &out) == YAMS_MOBILE_STATUS_NOT_FOUND);
    CHECK(yams_mobile_sync_trigger(ctx, R"({"mode":"carrier-pigeon"})", &out) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Mobile sync ABI invite, SAS enroll, trigger, revoke, and persistence",
          "[mobile][abi][sync]") {
    const auto inviterDir = make_unique_temp_dir();
    const auto joinerDir = make_unique_temp_dir();
    TempDirGuard inviterGuard(inviterDir);
    TempDirGuard joinerGuard(joinerDir);

    auto makeCtx = [](const std::string& dir) {
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = dir.c_str();
        const std::string cacheDir = dir + "/cache";
        config.cache_directory = cacheDir.c_str();
        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);
        return ctx;
    };

    auto parseAndDestroy = [](yams_mobile_string_view& view) {
        REQUIRE(view.data != nullptr);
        REQUIRE(view.length > 0U);
        auto parsed = nlohmann::json::parse(std::string(view.data, view.length));
        yams_mobile_string_view_destroy(&view);
        CHECK(view.data == nullptr);
        CHECK(view.length == 0U);
        return parsed;
    };

    yams_mobile_context_t* inviter = makeCtx(inviterDir);
    yams_mobile_context_t* joiner = makeCtx(joinerDir);

    // 1. Check initial status schema on both contexts.
    yams_mobile_string_view statusView{};
    REQUIRE(yams_mobile_sync_status(joiner, &statusView) == YAMS_MOBILE_STATUS_OK);
    const auto initialStatus = parseAndDestroy(statusView);
    CHECK(initialStatus.at("protocolVersion").get<int>() == 1);
    CHECK(initialStatus.contains("corpusId"));
    CHECK_FALSE(initialStatus.at("localNodeId").get<std::string>().empty());
    const std::string joinerNodeId = initialStatus.at("localNodeId").get<std::string>();
    CHECK(initialStatus.at("localRole").get<std::string>() == "writer");
    CHECK(initialStatus.at("onDeviceOnly").get<bool>() == false);
    REQUIRE(initialStatus.at("peers").is_array());
    CHECK(initialStatus.at("peers").empty());
    CHECK(initialStatus.at("pendingDeltas").get<std::uint64_t>() == 0U);
    CHECK(initialStatus.at("lastSyncUnixSec").get<std::int64_t>() == 0);

    // 1b. Live trigger with no paired peers returns OK with reason="no_paired_peers".
    {
        yams_mobile_string_view noPeerView{};
        REQUIRE(yams_mobile_sync_trigger(joiner, R"({"mode":"auto","dryRun":false})",
                                         &noPeerView) == YAMS_MOBILE_STATUS_OK);
        const auto noPeerJson = parseAndDestroy(noPeerView);
        CHECK(noPeerJson.at("triggered").get<bool>() == false);
        CHECK(noPeerJson.at("reason").get<std::string>() == "no_paired_peers");
    }

    // 2. Generate invite from inviter.
    const std::string genReq =
        R"({"host":"192.168.1.42","port":8443,"corpusId":"corpus-alpha","epoch":3,"role":"reader","ttlSec":600,"mailboxUrl":"https://relay.example/mb"})";
    yams_mobile_string_view inviteView{};
    REQUIRE(yams_mobile_sync_generate_invite(inviter, genReq.c_str(), &inviteView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto inviteJson = parseAndDestroy(inviteView);
    const std::string uri = inviteJson.at("uri").get<std::string>();
    const std::string token = inviteJson.at("token").get<std::string>();
    CHECK(uri.starts_with("yams://192.168.1.42:8443?"));
    CHECK(uri.find("ring=corpus-alpha") != std::string::npos);
    CHECK(uri.find("tok=yams-invite-v1") != std::string::npos);
    CHECK(uri.find("mbox=") != std::string::npos);
    CHECK(token.starts_with("yams-invite-v1:"));
    CHECK(inviteJson.at("nonceHex").get<std::string>().size() == 32U);
    CHECK(inviteJson.at("expiresAtUnixSec").get<std::int64_t>() > 0);
    CHECK(inviteJson.at("role").get<std::string>() == "reader");
    CHECK(inviteJson.at("corpusId").get<std::string>() == "corpus-alpha");
    CHECK(inviteJson.at("epoch").get<std::uint64_t>() == 3U);

    // 3. Preview invite on joiner (confirm=false) -> deterministic 6-digit SAS, not enrolled.
    const std::string previewReq = nlohmann::json{{"uri", uri}, {"confirm", false}}.dump();
    yams_mobile_string_view previewView1{};
    REQUIRE(yams_mobile_sync_accept_invite(joiner, previewReq.c_str(), &previewView1) ==
            YAMS_MOBILE_STATUS_OK);
    const auto preview1 = parseAndDestroy(previewView1);
    CHECK(preview1.at("enrolled").get<bool>() == false);
    const std::string sasCode = preview1.at("sasCode").get<std::string>();
    const std::string peerNodeId = preview1.at("peerNodeId").get<std::string>();
    CHECK(sasCode.size() == 6U);
    CHECK(std::all_of(sasCode.begin(), sasCode.end(),
                      [](unsigned char c) { return std::isdigit(c) != 0; }));
    CHECK(preview1.at("role").get<std::string>() == "reader");
    CHECK(preview1.at("corpusId").get<std::string>() == "corpus-alpha");
    CHECK(preview1.at("epoch").get<std::uint64_t>() == 3U);

    yams_mobile_string_view previewView2{};
    REQUIRE(yams_mobile_sync_accept_invite(joiner, previewReq.c_str(), &previewView2) ==
            YAMS_MOBILE_STATUS_OK);
    const auto preview2 = parseAndDestroy(previewView2);
    CHECK(preview2.at("sasCode").get<std::string>() == sasCode);

    // 4. Reject mismatched SAS code, confirm:true without confirmedSas, and tampered URI.
    const std::string wrongSas = (sasCode == "000000") ? "000001" : "000000";
    const std::string badConfirmReq =
        nlohmann::json{{"uri", uri}, {"confirmedSas", wrongSas}}.dump();
    yams_mobile_string_view badConfirmView{};
    CHECK(yams_mobile_sync_accept_invite(joiner, badConfirmReq.c_str(), &badConfirmView) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    const std::string missingSasConfirmReq = nlohmann::json{{"uri", uri}, {"confirm", true}}.dump();
    CHECK(yams_mobile_sync_accept_invite(joiner, missingSasConfirmReq.c_str(), &badConfirmView) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    // Tampering with a signed field in the URI fails token/URI cross-check.
    std::string tamperedUri = uri;
    const auto rolePos = tamperedUri.find("role=reader");
    REQUIRE(rolePos != std::string::npos);
    tamperedUri.replace(rolePos, 11, "role=writer");
    const std::string tamperedReq = nlohmann::json{{"uri", tamperedUri}, {"confirm", false}}.dump();
    CHECK(yams_mobile_sync_accept_invite(joiner, tamperedReq.c_str(), &badConfirmView) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    // 5. Confirm invite with matching SAS code -> enrolls peer.
    const std::string confirmReq = nlohmann::json{{"uri", uri}, {"confirmedSas", sasCode}}.dump();
    yams_mobile_string_view confirmView{};
    REQUIRE(yams_mobile_sync_accept_invite(joiner, confirmReq.c_str(), &confirmView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto confirmed = parseAndDestroy(confirmView);
    CHECK(confirmed.at("enrolled").get<bool>() == true);
    CHECK(confirmed.at("peerNodeId").get<std::string>() == peerNodeId);
    CHECK(confirmed.at("sasCode").get<std::string>() == sasCode);

    // Replaying the same single-use invite nonce must fail.
    yams_mobile_string_view replayView{};
    CHECK(yams_mobile_sync_accept_invite(joiner, confirmReq.c_str(), &replayView) ==
          YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

    // 6. Status now reflects enrolled peer.
    REQUIRE(yams_mobile_sync_status(joiner, &statusView) == YAMS_MOBILE_STATUS_OK);
    const auto enrolledStatus = parseAndDestroy(statusView);
    REQUIRE(enrolledStatus.at("peers").size() == 1U);
    CHECK(enrolledStatus.at("peers")[0].at("nodeId").get<std::string>() == peerNodeId);
    CHECK(enrolledStatus.at("peers")[0].at("role").get<std::string>() == "reader");
    CHECK(enrolledStatus.at("peers")[0].at("revoked").get<bool>() == false);

    // 7. Trigger sync (dryRun reports eligible peer count; on_device_only in request blocks
    // cleanly).
    yams_mobile_string_view triggerView{};
    REQUIRE(yams_mobile_sync_trigger(joiner, R"({"mode":"auto","dryRun":true})", &triggerView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto dryTrig = parseAndDestroy(triggerView);
    CHECK(dryTrig.at("triggered").get<bool>() == false);
    CHECK(dryTrig.at("dryRun").get<bool>() == true);
    CHECK(dryTrig.at("mode").get<std::string>() == "auto");
    CHECK(dryTrig.at("peerCount").get<std::uint64_t>() == 1U);
    CHECK(dryTrig.at("syncedAtUnixSec").get<std::int64_t>() > 0);

    yams_mobile_string_view onDeviceReqView{};
    REQUIRE(yams_mobile_sync_trigger(joiner,
                                     R"({"mode":"mailbox","dryRun":false,"on_device_only":true})",
                                     &onDeviceReqView) == YAMS_MOBILE_STATUS_OK);
    const auto onDeviceReqJson = parseAndDestroy(onDeviceReqView);
    CHECK(onDeviceReqJson.at("triggered").get<bool>() == false);
    CHECK(onDeviceReqJson.at("reason").get<std::string>() == "on_device_only");

    // 8. Revoke peer with revokedAfterCounter=42.
    const std::string revokeReq =
        nlohmann::json{{"nodeId", peerNodeId}, {"revokedAfterCounter", 42}}.dump();
    yams_mobile_string_view revokeView{};
    REQUIRE(yams_mobile_sync_revoke_peer(joiner, revokeReq.c_str(), &revokeView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto revokedJson = parseAndDestroy(revokeView);
    CHECK(revokedJson.at("revoked").get<bool>() == true);
    CHECK(revokedJson.at("nodeId").get<std::string>() == peerNodeId);
    CHECK(revokedJson.at("revokedAfterCounter").get<std::uint64_t>() == 42U);

    // 9. Destroy and recreate joiner context; verify full persistence.
    yams_mobile_context_destroy(joiner);
    joiner = makeCtx(joinerDir);

    REQUIRE(yams_mobile_sync_status(joiner, &statusView) == YAMS_MOBILE_STATUS_OK);
    const auto persistedStatus = parseAndDestroy(statusView);
    CHECK(persistedStatus.at("localNodeId").get<std::string>() == joinerNodeId);
    CHECK(persistedStatus.at("corpusId").get<std::string>() == "corpus-alpha");
    CHECK(persistedStatus.at("lastSyncUnixSec").get<std::int64_t>() == 0);
    REQUIRE(persistedStatus.at("peers").size() == 1U);
    CHECK(persistedStatus.at("peers")[0].at("nodeId").get<std::string>() == peerNodeId);
    CHECK(persistedStatus.at("peers")[0].at("revoked").get<bool>() == true);
    CHECK(persistedStatus.at("peers")[0].at("revokedAfterCounter").get<std::uint64_t>() == 42U);

    // Active peer count after revocation is 0.
    REQUIRE(yams_mobile_sync_trigger(joiner, R"({"mode":"auto","dryRun":true})", &triggerView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto afterRevokeTrig = parseAndDestroy(triggerView);
    CHECK(afterRevokeTrig.at("peerCount").get<std::uint64_t>() == 0U);

    // 10. onDeviceOnly=true in persisted state blocks trigger cleanly with reason="on_device_only".
    {
        const auto stateFile = std::filesystem::path(joinerDir) / "sync_state.json";
        std::ifstream in(stateFile, std::ios::binary);
        auto stateDoc = nlohmann::json::parse(in);
        stateDoc["onDeviceOnly"] = true;
        std::ofstream out(stateFile, std::ios::binary | std::ios::trunc);
        out << stateDoc.dump(2);
    }
    yams_mobile_context_destroy(joiner);
    joiner = makeCtx(joinerDir);

    REQUIRE(yams_mobile_sync_status(joiner, &statusView) == YAMS_MOBILE_STATUS_OK);
    const auto onDeviceStatus = parseAndDestroy(statusView);
    CHECK(onDeviceStatus.at("onDeviceOnly").get<bool>() == true);

    yams_mobile_string_view blockedView{};
    REQUIRE(yams_mobile_sync_trigger(joiner, R"({"mode":"auto","dryRun":false})", &blockedView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto blockedJson = parseAndDestroy(blockedView);
    CHECK(blockedJson.at("triggered").get<bool>() == false);
    CHECK(blockedJson.at("reason").get<std::string>() == "on_device_only");

    yams_mobile_context_destroy(joiner);
    yams_mobile_context_destroy(inviter);
}

TEST_CASE("Mobile sync ABI live E2E mailbox sync pulls hub delta over loopback HTTP",
          "[mobile][abi][sync]") {
    const auto rootDir = make_unique_temp_dir();
    TempDirGuard rootGuard(rootDir);
    const auto inviterDir = rootDir + "/inviter";
    const auto joinerDir = rootDir + "/joiner";
    const auto hubStoreDir = rootDir + "/hub_store";
    const auto serverStoreDir = rootDir + "/mailbox_server_store";
    std::filesystem::create_directories(inviterDir);
    std::filesystem::create_directories(joinerDir);
    std::filesystem::create_directories(hubStoreDir);
    std::filesystem::create_directories(serverStoreDir);

    auto makeCtx = [](const std::string& dir) {
        yams_mobile_context_config config = yams_mobile_context_config_default();
        config.working_directory = dir.c_str();
        const std::string cacheDir = dir + "/cache";
        config.cache_directory = cacheDir.c_str();
        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);
        return ctx;
    };

    auto parseAndDestroy = [](yams_mobile_string_view& view) {
        REQUIRE(view.data != nullptr);
        REQUIRE(view.length > 0U);
        auto parsed = nlohmann::json::parse(std::string(view.data, view.length));
        yams_mobile_string_view_destroy(&view);
        return parsed;
    };

    // 1. Start a real loopback MailboxHttpServer with capability tokens.
    auto serverBackend = std::make_shared<yams::storage::FilesystemBackend>();
    yams::storage::BackendConfig serverFsCfg;
    serverFsCfg.type = "filesystem";
    serverFsCfg.localPath = serverStoreDir;
    REQUIRE(serverBackend->initialize(serverFsCfg).has_value());

    const std::string mailboxId = "mobile-e2e-mbox";
    const std::string readToken = "e2e-read-token";
    const std::string writeToken = "e2e-write-token";
    const std::string ownerToken = "e2e-owner-token";

    auto mailboxService = std::make_shared<yams::storage::MailboxService>(serverBackend);
    yams::storage::MailboxConfig mbCfg;
    mbCfg.mailboxId = mailboxId;
    mbCfg.readTokenSha256Hex = yams::storage::MailboxService::hashToken(readToken);
    mbCfg.writeTokenSha256Hex = yams::storage::MailboxService::hashToken(writeToken);
    mbCfg.ownerTokenSha256Hex = yams::storage::MailboxService::hashToken(ownerToken);
    REQUIRE(mailboxService->registerMailbox(std::move(mbCfg)).has_value());

    yams::storage::MailboxHttpServerConfig httpServerCfg;
    httpServerCfg.bindAddress = "127.0.0.1";
    httpServerCfg.port = 0;
    yams::storage::MailboxHttpServer server(mailboxService, httpServerCfg);
    REQUIRE(server.start().has_value());
    REQUIRE(server.isRunning());
    REQUIRE(server.port() != 0);

    const std::string mailboxUrl = server.baseUrl() + "/" + mailboxId;

    // 2. Create inviter & joiner mobile contexts and pair via invite + SAS.
    yams_mobile_context_t* inviter = makeCtx(inviterDir);
    yams_mobile_context_t* joiner = makeCtx(joinerDir);

    const std::string corpusId = "corpus-e2e";
    constexpr std::uint64_t corpusEpoch = 2;

    const std::string genReq =
        nlohmann::json{
            {"host", "127.0.0.1"},      {"port", 19443},    {"corpusId", corpusId},
            {"epoch", corpusEpoch},     {"role", "writer"}, {"ttlSec", 600},
            {"mailboxUrl", mailboxUrl},
        }
            .dump();
    yams_mobile_string_view inviteView{};
    REQUIRE(yams_mobile_sync_generate_invite(inviter, genReq.c_str(), &inviteView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto inviteJson = parseAndDestroy(inviteView);
    const std::string uri = inviteJson.at("uri").get<std::string>();

    const std::string previewReq = nlohmann::json{{"uri", uri}, {"confirm", false}}.dump();
    yams_mobile_string_view previewView{};
    REQUIRE(yams_mobile_sync_accept_invite(joiner, previewReq.c_str(), &previewView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto previewJson = parseAndDestroy(previewView);
    const std::string sasCode = previewJson.at("sasCode").get<std::string>();

    const std::string confirmReq = nlohmann::json{{"uri", uri}, {"confirmedSas", sasCode}}.dump();
    yams_mobile_string_view confirmView{};
    REQUIRE(yams_mobile_sync_accept_invite(joiner, confirmReq.c_str(), &confirmView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto confirmJson = parseAndDestroy(confirmView);
    REQUIRE(confirmJson.at("enrolled").get<bool>() == true);

    // 3. Publish a signed delta from the hub MemorySyncLoop and push it to the HTTP mailbox.
    nlohmann::json inviterState;
    {
        std::ifstream in(std::filesystem::path(inviterDir) / "sync_state.json", std::ios::binary);
        REQUIRE(in.good());
        inviterState = nlohmann::json::parse(in);
    }
    const std::string hubNodeId = inviterState.at("localNodeId").get<std::string>();
    const std::string hubPrivPem = inviterState.at("localPrivateKeyPem").get<std::string>();
    const std::string hubPubPem = inviterState.at("localPublicKeyPem").get<std::string>();

    yams::memory_sync::WriterAuthConfig hubAuthCfg;
    hubAuthCfg.required = true;
    hubAuthCfg.localWriterId = hubNodeId;
    hubAuthCfg.localKeyId = hubNodeId + "-v1";
    hubAuthCfg.localPrivateKeyPem = hubPrivPem;
    hubAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = hubNodeId,
        .keyId = hubNodeId + "-v1",
        .publicKeyPem = hubPubPem,
        .revoked = false,
    });
    auto hubAuthRes = yams::memory_sync::WriterAuthenticator::create(std::move(hubAuthCfg),
                                                                     corpusId, corpusEpoch);
    REQUIRE(hubAuthRes.has_value());

    yams::storage::FilesystemBackend hubLocalStore;
    yams::storage::BackendConfig hubFsCfg;
    hubFsCfg.type = "filesystem";
    hubFsCfg.localPath = hubStoreDir;
    REQUIRE(hubLocalStore.initialize(hubFsCfg).has_value());

    yams::memory_sync::MemorySyncControl hubCtrl;
    hubCtrl.exclusiveBackend = true;
    yams::memory_sync::MemorySyncLoop hubLoop(hubLocalStore, hubNodeId, corpusId, corpusEpoch,
                                              false, {}, std::move(hubCtrl), {}, hubAuthRes.value(),
                                              corpusId + ":" + std::to_string(corpusEpoch));
    REQUIRE(hubLoop.sync().has_value());

    const std::string payloadStr = "hello from hub over live mailbox";
    std::vector<std::byte> payloadBytes(payloadStr.size());
    std::memcpy(payloadBytes.data(), payloadStr.data(), payloadStr.size());
    REQUIRE(hubLoop.publish("notes/live-e2e.md", payloadBytes).has_value());

    yams::storage::MailboxHttpBackend::Config hubHttpCfg;
    hubHttpCfg.mode = yams::storage::MailboxHttpBackend::Mode::BearerHttp;
    hubHttpCfg.endpoint = mailboxUrl;
    hubHttpCfg.secretKey = writeToken;
    hubHttpCfg.timeoutMs = 5000;
    auto hubMailboxBackend = std::make_shared<yams::storage::MailboxHttpBackend>(hubHttpCfg);

    yams::memory_sync::MailboxBridge hubBridge(hubLoop, hubMailboxBackend);
    auto hubPushRes = hubBridge.syncOnce();
    INFO("hubBridge.syncOnce error: " << (hubPushRes ? std::string{} : hubPushRes.error().message));
    REQUIRE(hubPushRes.has_value());
    REQUIRE(hubPushRes.value().push.deltasUploaded >= 1U);

    // 4. Trigger live mobile sync on joiner in mailbox mode and verify pulled delta + timestamp.
    const std::string triggerReq =
        nlohmann::json{
            {"mode", "mailbox"},
            {"dryRun", false},
            {"bearer_token", writeToken},
        }
            .dump();
    yams_mobile_string_view triggerView{};
    REQUIRE(yams_mobile_sync_trigger(joiner, triggerReq.c_str(), &triggerView) ==
            YAMS_MOBILE_STATUS_OK);
    const auto trigJson = parseAndDestroy(triggerView);
    CHECK(trigJson.at("triggered").get<bool>() == true);
    CHECK(trigJson.at("transport").get<std::string>() == "mailbox");
    CHECK(trigJson.at("pulled_deltas").get<std::uint64_t>() >= 1U);
    CHECK(trigJson.at("applied_deltas").get<std::uint64_t>() >= 1U);
    CHECK(trigJson.at("last_sync_unix_sec").get<std::int64_t>() > 0);

    // Status reflects persisted lastSyncUnixSec > 0.
    yams_mobile_string_view statusView{};
    REQUIRE(yams_mobile_sync_status(joiner, &statusView) == YAMS_MOBILE_STATUS_OK);
    const auto postSyncStatus = parseAndDestroy(statusView);
    CHECK(postSyncStatus.at("lastSyncUnixSec").get<std::int64_t>() > 0);

    server.stop();
    yams_mobile_context_destroy(joiner);
    yams_mobile_context_destroy(inviter);
}

TEST_CASE("Mobile C ABI hardening: out-params zeroed on error paths and stub status codes",
          "[mobile][abi][hardening]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    const auto cacheDir = workingDir + "/cache";
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    const char* kSentinel = "sentinel";
    auto makeSentinelView = [&]() { return yams_mobile_string_view{kSentinel, 8U}; };

    SECTION("error paths zero out_* before validation returns") {
        auto* repairRes = reinterpret_cast<yams_mobile_repair_result*>(0x1);
        yams_mobile_repair_request repairReq{};
        repairReq.header = yams_mobile_request_header_default();
        CHECK(yams_mobile_repair(nullptr, &repairReq, &repairRes) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(repairRes == nullptr);

        auto diffView = makeSentinelView();
        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = "";
        CHECK(yams_mobile_diff(ctx, &diffReq, &diffView) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(diffView.data == nullptr);
        CHECK(diffView.length == 0U);

        auto catView = makeSentinelView();
        yams_mobile_cat_request catReq{};
        catReq.header = yams_mobile_request_header_default();
        catReq.hash = "";
        CHECK(yams_mobile_cat(ctx, &catReq, &catView) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(catView.data == nullptr);
        CHECK(catView.length == 0U);

        auto restoreView = makeSentinelView();
        yams_mobile_restore_request restoreReq{};
        restoreReq.header = yams_mobile_request_header_default();
        restoreReq.output_directory = workingDir.c_str();
        CHECK(yams_mobile_restore(nullptr, &restoreReq, &restoreView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(restoreView.data == nullptr);
        CHECK(restoreView.length == 0U);

        auto* modelList = reinterpret_cast<yams_mobile_model_list_result*>(0x1);
        CHECK(yams_mobile_list_models(nullptr, &modelList) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(modelList == nullptr);

        auto doctorView = makeSentinelView();
        CHECK(yams_mobile_doctor(nullptr, &doctorView) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(doctorView.data == nullptr);
        CHECK(doctorView.length == 0U);

        yams_mobile_embedding_info embInfo{};
        std::memset(&embInfo, 0xFF, sizeof(embInfo));
        CHECK(yams_mobile_get_embedding_info(nullptr, &embInfo) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        yams_mobile_embedding_info zeroInfo;
        std::memset(&zeroInfo, 0, sizeof(zeroInfo));
        CHECK(std::memcmp(&embInfo, &zeroInfo, sizeof(embInfo)) == 0);

        auto syncView = makeSentinelView();
        CHECK(yams_mobile_sync_status(nullptr, &syncView) == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(syncView.data == nullptr);
        CHECK(syncView.length == 0U);

        syncView = makeSentinelView();
        CHECK(yams_mobile_sync_generate_invite(nullptr, "{}", &syncView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(syncView.data == nullptr);
        CHECK(syncView.length == 0U);

        syncView = makeSentinelView();
        CHECK(yams_mobile_sync_accept_invite(nullptr, "{}", &syncView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(syncView.data == nullptr);
        CHECK(syncView.length == 0U);

        syncView = makeSentinelView();
        CHECK(yams_mobile_sync_revoke_peer(nullptr, "{}", &syncView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(syncView.data == nullptr);
        CHECK(syncView.length == 0U);

        syncView = makeSentinelView();
        CHECK(yams_mobile_sync_trigger(nullptr, "{}", &syncView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(syncView.data == nullptr);
        CHECK(syncView.length == 0U);
    }

    SECTION("unsupported stubs return UNAVAILABLE and excessive array counts return INVALID") {
        auto restoreView = makeSentinelView();
        yams_mobile_restore_request restoreReq{};
        restoreReq.header = yams_mobile_request_header_default();
        restoreReq.output_directory = workingDir.c_str();
        CHECK(yams_mobile_restore(ctx, &restoreReq, &restoreView) ==
              YAMS_MOBILE_STATUS_UNAVAILABLE);
        CHECK(restoreView.data == nullptr);
        CHECK(restoreView.length == 0U);

        CHECK(yams_mobile_set_model(ctx, "some-model") == YAMS_MOBILE_STATUS_UNAVAILABLE);
        CHECK(yams_mobile_set_model(ctx, "") == YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

        const char* dummyTag = "t";
        yams_mobile_list_request listReq{};
        listReq.header = yams_mobile_request_header_default();
        listReq.tags = &dummyTag;
        listReq.tag_count = std::numeric_limits<std::size_t>::max();
        yams_mobile_list_result_t* listRes = nullptr;
        CHECK(yams_mobile_list_documents(ctx, &listReq, &listRes) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(listRes == nullptr);
    }

    yams_mobile_context_destroy(ctx);
}

TEST_CASE("Mobile C ABI hardening: dual views, non-UTF-8 JSON, UINT32_MAX paging, epoch seconds",
          "[mobile][abi][hardening]") {
    const auto workingDir = make_unique_temp_dir();
    TempDirGuard guard(workingDir);

    yams_mobile_context_config config = yams_mobile_context_config_default();
    config.working_directory = workingDir.c_str();
    const auto cacheDir = workingDir + "/cache";
    config.cache_directory = cacheDir.c_str();

    yams_mobile_context_t* ctx = nullptr;
    REQUIRE(yams_mobile_context_create(&config, &ctx) == YAMS_MOBILE_STATUS_OK);
    REQUIRE(ctx != nullptr);

    const auto docsDir = std::filesystem::path(workingDir) / "docs";
    std::filesystem::create_directories(docsDir);

    // Store a document containing invalid UTF-8 bytes alongside searchable ASCII tokens.
    const auto notePath = (docsDir / "hardening_note.txt").string();
    {
        std::ofstream out(notePath, std::ios::binary | std::ios::trunc);
        const std::string body = "alpha_sentinel_token \xFF\xFE\x80 trailing_v1\n";
        out.write(body.data(), static_cast<std::streamsize>(body.size()));
    }
    auto storeNote = [&]() {
        yams_mobile_document_store_request store{};
        store.header = yams_mobile_request_header_default();
        store.path = notePath.c_str();
        store.sync_now = 1;
        yams_mobile_string_view hash{};
        REQUIRE(store_document_with_retry(ctx, store, &hash, std::chrono::seconds(5)));
        REQUIRE(hash.length > 0U);
        return std::string(hash.data, hash.length);
    };
    const std::string hashV1 = storeNote();

    // Verify invalid UTF-8 in metadata update never terminates across extern "C".
    {
        const char* keys[] = {"raw_meta"};
        const char* vals[] = {"bad_utf8_\xFF\xFE_val"};
        yams_mobile_update_request upd{};
        upd.header = yams_mobile_request_header_default();
        upd.hash = hashV1.c_str();
        upd.metadata_keys = keys;
        upd.metadata_values = vals;
        upd.metadata_count = 1U;
        yams_mobile_update_result_t* updRes = nullptr;
        const auto updStatus = yams_mobile_update_document(ctx, &upd, &updRes);
        CHECK(
            (updStatus == YAMS_MOBILE_STATUS_OK || updStatus == YAMS_MOBILE_STATUS_INTERNAL_ERROR));
        if (updRes != nullptr) {
            const auto updView = yams_mobile_update_result_json(updRes);
            REQUIRE(updView.data != nullptr);
            CHECK_NOTHROW(nlohmann::json::parse(std::string(updView.data, updView.length)));
            yams_mobile_update_result_destroy(updRes);
        }
    }

    SECTION("non-UTF-8 document content serializes safely without throwing across extern C") {
        yams_mobile_document_get_request getReq{};
        getReq.header = yams_mobile_request_header_default();
        getReq.document_hash = hashV1.c_str();
        getReq.include_content = 1;
        getReq.include_extracted_text = 1;
        yams_mobile_document_get_result_t* getRes = nullptr;
        REQUIRE(yams_mobile_get_document(ctx, &getReq, &getRes) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(getRes != nullptr);
        const auto getView = yams_mobile_document_get_result_json(getRes);
        REQUIRE(getView.data != nullptr);
        auto parsed = nlohmann::json::parse(std::string(getView.data, getView.length));
        CHECK(parsed.contains("document"));
        yams_mobile_document_get_result_destroy(getRes);
    }

    SECTION(
        "search and grep json + stats_json views remain simultaneously valid in embedded mode") {
        yams_mobile_search_request sreq{};
        sreq.header = yams_mobile_request_header_default();
        sreq.query = "alpha_sentinel_token";
        sreq.limit = 10U;
        yams_mobile_search_result_t* sres = nullptr;
        REQUIRE(yams_mobile_search_execute(ctx, &sreq, &sres) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(sres != nullptr);

        // Hold both views simultaneously before reading/parsing either.
        const auto sJsonView = yams_mobile_search_result_json(sres);
        const auto sStatsView = yams_mobile_search_result_stats_json(sres);
        REQUIRE(sJsonView.data != nullptr);
        REQUIRE(sStatsView.data != nullptr);
        CHECK(sJsonView.data != sStatsView.data);
        auto sJson = nlohmann::json::parse(std::string(sJsonView.data, sJsonView.length));
        auto sStats = nlohmann::json::parse(std::string(sStatsView.data, sStatsView.length));
        CHECK(sJson.contains("results"));
        CHECK(sStats.contains("executionTimeMs"));
        yams_mobile_search_result_destroy(sres);

        yams_mobile_grep_request greq{};
        greq.header = yams_mobile_request_header_default();
        greq.pattern = "alpha_sentinel_token";
        greq.literal = 1;
        yams_mobile_grep_result_t* gres = nullptr;
        REQUIRE(yams_mobile_grep_execute(ctx, &greq, &gres) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(gres != nullptr);

        const auto gJsonView = yams_mobile_grep_result_json(gres);
        const auto gStatsView = yams_mobile_grep_result_stats_json(gres);
        REQUIRE(gJsonView.data != nullptr);
        REQUIRE(gStatsView.data != nullptr);
        CHECK(gJsonView.data != gStatsView.data);
        auto gJson = nlohmann::json::parse(std::string(gJsonView.data, gJsonView.length));
        auto gStats = nlohmann::json::parse(std::string(gStatsView.data, gStatsView.length));
        CHECK(gJson.contains("files"));
        CHECK(gStats.contains("totalMatches"));
        yams_mobile_grep_result_destroy(gres);
    }

    SECTION("list_documents clamps UINT32_MAX limit and offset instead of wrapping negative") {
        yams_mobile_list_request req{};
        req.header = yams_mobile_request_header_default();
        req.limit = std::numeric_limits<uint32_t>::max();
        req.offset = 0U;
        yams_mobile_list_result_t* res = nullptr;
        REQUIRE(yams_mobile_list_documents(ctx, &req, &res) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(res != nullptr);
        auto view = yams_mobile_list_result_json(res);
        auto parsed = nlohmann::json::parse(std::string(view.data, view.length));
        CHECK(parsed.at("count").get<std::uint64_t>() >= 1U);
        yams_mobile_list_result_destroy(res);

        req.limit = 10U;
        req.offset = std::numeric_limits<uint32_t>::max();
        res = nullptr;
        REQUIRE(yams_mobile_list_documents(ctx, &req, &res) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(res != nullptr);
        view = yams_mobile_list_result_json(res);
        parsed = nlohmann::json::parse(std::string(view.data, view.length));
        CHECK(parsed.at("count").get<std::uint64_t>() == 0U);
        yams_mobile_list_result_destroy(res);
    }

    SECTION("list_versions emits epoch seconds and diff with null hash_b resolves latest version") {
        {
            std::ofstream out(notePath, std::ios::binary | std::ios::trunc);
            out << "alpha_sentinel_token trailing_v2\n";
        }
        const std::string hashV2 = storeNote();
        REQUIRE(hashV2 != hashV1);

        yams_mobile_versions_request vreq{};
        vreq.header = yams_mobile_request_header_default();
        vreq.path = notePath.c_str();
        yams_mobile_metadata_result_t* vres = nullptr;
        REQUIRE(yams_mobile_list_versions(ctx, &vreq, &vres) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(vres != nullptr);
        const auto vview = yams_mobile_metadata_result_json(vres);
        const auto versions = nlohmann::json::parse(std::string(vview.data, vview.length));
        REQUIRE(versions.size() == 2U);
        for (const auto& entry : versions) {
            const auto ts = entry.at("indexedTime").get<std::int64_t>();
            // Unix epoch seconds (not milliseconds/microseconds/nanoseconds).
            CHECK(ts >= 1500000000LL);
            CHECK(ts < 4000000000LL);
        }
        yams_mobile_metadata_result_destroy(vres);

        yams_mobile_diff_request diffReq{};
        diffReq.header = yams_mobile_request_header_default();
        diffReq.hash_a = hashV1.c_str();
        diffReq.hash_b = nullptr;
        yams_mobile_string_view diffView{};
        REQUIRE(yams_mobile_diff(ctx, &diffReq, &diffView) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(diffView.data != nullptr);
        const std::string diffText(diffView.data, diffView.length);
        CHECK(diffText.find("+alpha_sentinel_token trailing_v2") != std::string::npos);
        yams_mobile_string_view_destroy(&diffView);
    }

    yams_mobile_context_destroy(ctx);
}
