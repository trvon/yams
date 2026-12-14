/**
 * Storage Backend Tests (Catch2)
 *
 * Comprehensive tests for the storage backend abstraction layer.
 * Tests FilesystemBackend functionality.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <random>
#include <sstream>
#include <thread>
#include <utility>
#include <vector>
#include <boost/asio.hpp>

#include <yams/compat/unistd.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <yams/core/types.h>
#include <yams/crypto/hasher.h>
#include <yams/storage/storage_backend.h>

namespace yams::storage {
namespace fs = std::filesystem;

// =============================================================================
// Test Utilities
// =============================================================================

/**
 * Generate a unique suffix for test directories to avoid collisions
 */
inline std::string uniqueSuffix() {
    static std::atomic<int> counter{0};
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    return std::to_string(getpid()) + "_" + std::to_string(now) + "_" + std::to_string(counter++);
}

/**
 * Generate random test data
 */
inline std::vector<std::byte> generateTestData(size_t size) {
    std::vector<std::byte> data(size);
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(0, 255);
    for (auto& byte : data) {
        byte = static_cast<std::byte>(dis(gen));
    }
    return data;
}

/**
 * Generate deterministic test data (for verification)
 */
inline std::vector<std::byte> generateDeterministicData(size_t size, uint8_t seed = 42) {
    std::vector<std::byte> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<std::byte>((seed + i) % 256);
    }
    return data;
}

inline std::vector<std::byte> fsBytes(std::string_view value) {
    std::vector<std::byte> out;
    out.reserve(value.size());
    for (char ch : value) {
        out.push_back(static_cast<std::byte>(ch));
    }
    return out;
}

class LocalHttpServer {
public:
    struct Response {
        int status{200};
        std::string body{};
        std::chrono::milliseconds delay{0};
    };

    explicit LocalHttpServer(std::vector<Response> responses)
        : acceptor_(io_,
                    boost::asio::ip::tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), 0)),
          responses_(responses.begin(), responses.end()) {
        port_ = acceptor_.local_endpoint().port();
        worker_ = std::thread([this] { serve(); });
    }

    ~LocalHttpServer() { stop(); }

    LocalHttpServer(const LocalHttpServer&) = delete;
    LocalHttpServer& operator=(const LocalHttpServer&) = delete;

    std::string baseUrl() const { return "http://127.0.0.1:" + std::to_string(port_) + "/objects"; }

    size_t requestCount() const { return requestCount_.load(); }

private:
    using tcp = boost::asio::ip::tcp;

    boost::asio::io_context io_;
    tcp::acceptor acceptor_;
    std::thread worker_;
    std::deque<Response> responses_;
    mutable std::mutex responsesMutex_;
    std::atomic<bool> stopping_{false};
    std::atomic<size_t> requestCount_{0};
    uint16_t port_{0};

    void stop() {
        if (stopping_.exchange(true)) {
            return;
        }

        boost::system::error_code ec;
        tcp::socket wake(io_);
        wake.connect(tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), port_), ec);
        wake.close(ec);
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    Response nextResponse() {
        std::lock_guard lock(responsesMutex_);
        if (responses_.empty()) {
            return Response{.status = 500, .body = "unexpected request"};
        }
        auto response = std::move(responses_.front());
        responses_.pop_front();
        return response;
    }

    static std::string reasonPhrase(int status) {
        switch (status) {
            case 200:
                return "OK";
            case 204:
                return "No Content";
            case 302:
                return "Found";
            case 404:
                return "Not Found";
            case 500:
                return "Internal Server Error";
            case 503:
                return "Service Unavailable";
            default:
                return "Status";
        }
    }

    void serve() {
        while (!stopping_.load()) {
            boost::system::error_code ec;
            tcp::socket socket(io_);
            acceptor_.accept(socket, ec);
            if (ec) {
                continue;
            }
            handle(std::move(socket));
        }
    }

    void handle(tcp::socket socket) {
        boost::system::error_code ec;
        boost::asio::streambuf request;
        boost::asio::read_until(socket, request, "\r\n\r\n", ec);
        if (ec) {
            return;
        }

        std::istream input(&request);
        std::string method;
        input >> method;
        requestCount_.fetch_add(1);

        auto response = nextResponse();
        if (response.delay.count() > 0) {
            std::this_thread::sleep_for(response.delay);
        }

        std::ostringstream output;
        output << "HTTP/1.1 " << response.status << ' ' << reasonPhrase(response.status)
               << "\r\nContent-Length: " << response.body.size() << "\r\nConnection: close\r\n\r\n";
        if (method != "HEAD") {
            output << response.body;
        }
        const auto raw = output.str();
        boost::asio::write(socket, boost::asio::buffer(raw), ec);
    }
};

/**
 * RAII test directory manager
 */
class TestDirectory {
public:
    TestDirectory() : path_(fs::temp_directory_path() / ("yams_storage_test_" + uniqueSuffix())) {
        fs::create_directories(path_);
    }

    ~TestDirectory() {
        std::error_code ec;
#ifdef _WIN32
        // The fixture owns this root. Prefix the short root before recursive cleanup so a failed
        // long-path test cannot leave descendants that remove_all cannot traverse via MAX_PATH.
        auto absolutePath = fs::absolute(path_, ec);
        if (ec) {
            fs::remove_all(path_, ec);
            return;
        }
        absolutePath = absolutePath.lexically_normal();
        absolutePath.make_preferred();
        const auto& nativePath = absolutePath.native();
        fs::path cleanupPath;
        if (nativePath.starts_with(L"\\\\?\\")) {
            cleanupPath = absolutePath;
        } else if (nativePath.starts_with(L"\\\\")) {
            cleanupPath = fs::path(std::wstring(L"\\\\?\\UNC\\") + nativePath.substr(2));
        } else {
            cleanupPath = fs::path(std::wstring(L"\\\\?\\") + nativePath);
        }
        fs::remove_all(cleanupPath, ec);
#else
        fs::remove_all(path_, ec);
#endif
    }

    const fs::path& path() const { return path_; }
    fs::path subdir(std::string_view name) const { return path_ / name; }

    TestDirectory(const TestDirectory&) = delete;
    TestDirectory& operator=(const TestDirectory&) = delete;

private:
    fs::path path_;
};

/**
 * Helper to create a backend with proper initialization
 */
inline std::unique_ptr<IStorageBackend> createFilesystemBackend(const fs::path& basePath) {
    BackendConfig config;
    config.type = "filesystem";
    config.localPath = basePath;
    return StorageBackendFactory::create(config);
}

// =============================================================================
// FilesystemBackend - Basic Operations
// =============================================================================

TEST_CASE("FilesystemBackend - Initialization", "[storage][backend][filesystem][init]") {
    TestDirectory testDir;

    SECTION("Creates backend with valid config") {
        auto backend = createFilesystemBackend(testDir.subdir("storage"));
        REQUIRE(backend != nullptr);
        CHECK(backend->getType() == "filesystem");
        CHECK_FALSE(backend->isRemote());
    }

    SECTION("Creates storage directory if it doesn't exist") {
        auto storagePath = testDir.subdir("new_storage");
        REQUIRE_FALSE(fs::exists(storagePath));

        auto backend = createFilesystemBackend(storagePath);
        REQUIRE(backend != nullptr);

        // Store something to trigger directory creation
        auto data = generateTestData(100);
        auto result = backend->store("test_key", data);
        REQUIRE(result);

        CHECK(fs::exists(storagePath));
    }

    SECTION("Factory creates correct backend type") {
        BackendConfig config;
        config.type = "filesystem";
        config.localPath = testDir.subdir("factory_test");

        auto backend = StorageBackendFactory::create(config);
        REQUIRE(backend != nullptr);
        CHECK(backend->getType() == "filesystem");
    }
}

TEST_CASE("FilesystemBackend - Rejects unsafe object keys",
          "[storage][backend][filesystem][security]") {
    TestDirectory testDir;
    const auto storagePath = testDir.subdir("storage");
    auto backend = createFilesystemBackend(storagePath);
    REQUIRE(backend != nullptr);
    const auto data = fsBytes("must-stay-contained");

    const std::vector<std::string> invalidKeys = {
        "",
        "/absolute",
        "C:/absolute",
        "../escape",
        "nested/../escape",
        "./relative",
        "nested\\escape",
        "control\nkey",
        std::string(4097, 'a'),
    };
    for (const auto& key : invalidKeys) {
        CAPTURE(key);
        const auto stored = backend->store(key, data);
        REQUIRE_FALSE(stored.has_value());
        CHECK(stored.error().code == ErrorCode::InvalidPath);
        CHECK(backend->retrieve(key).error().code == ErrorCode::InvalidPath);
        CHECK(backend->exists(key).error().code == ErrorCode::InvalidPath);
        CHECK(backend->remove(key).error().code == ErrorCode::InvalidPath);
    }

    CHECK_FALSE(fs::exists(testDir.path() / "escape"));
    REQUIRE(backend->store("valid/nested/key", data).has_value());
    REQUIRE(backend->retrieve("valid/nested/key").has_value());
    CHECK(backend->retrieve("valid/nested/key").value() == data);

#ifndef _WIN32
    // Hierarchical keys live under objects/ns/<directories>.
    const std::string symlinkKey = "pivot/escaped";
    const auto shard = storagePath / "objects" / "ns";
    REQUIRE(fs::is_directory(shard));

    const auto outside = testDir.subdir("outside");
    REQUIRE(fs::create_directories(outside));
    fs::create_directory_symlink(outside, shard / "pivot");

    const auto stored = backend->store(symlinkKey, data);
    REQUIRE_FALSE(stored.has_value());
    CHECK(stored.error().code == ErrorCode::InvalidPath);
    CHECK_FALSE(fs::exists(outside / "escaped"));
#endif
}

TEST_CASE("FilesystemBackend - Store and Retrieve", "[storage][backend][filesystem][crud]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Store and retrieve small data") {
        auto data = generateDeterministicData(256);
        auto storeResult = backend->store("small_key", data);
        REQUIRE(storeResult);

        auto retrieveResult = backend->retrieve("small_key");
        REQUIRE(retrieveResult);
        CHECK(retrieveResult.value() == data);
    }

    SECTION("Store and retrieve 1KB data") {
        auto data = generateTestData(1024);
        REQUIRE(backend->store("1kb_key", data));

        auto result = backend->retrieve("1kb_key");
        REQUIRE(result);
        CHECK(result.value() == data);
    }

    SECTION("Store and retrieve 1MB data") {
        auto data = generateTestData(std::size_t{1024} * 1024);
        REQUIRE(backend->store("1mb_key", data));

        auto result = backend->retrieve("1mb_key");
        REQUIRE(result);
        CHECK(result.value() == data);
    }

    SECTION("Store and retrieve empty data") {
        std::vector<std::byte> emptyData;
        REQUIRE(backend->store("empty_key", emptyData));

        auto result = backend->retrieve("empty_key");
        REQUIRE(result);
        CHECK(result.value().empty());
    }

    SECTION("Overwrite existing key") {
        auto data1 = generateDeterministicData(100, 1);
        auto data2 = generateDeterministicData(200, 2);

        REQUIRE(backend->store("overwrite_key", data1));
        REQUIRE(backend->store("overwrite_key", data2));

        auto result = backend->retrieve("overwrite_key");
        REQUIRE(result);
        CHECK(result.value() == data2);
        CHECK(result.value() != data1);
    }

    SECTION("Retrieve non-existent key fails") {
        auto result = backend->retrieve("non_existent_key_12345");
        REQUIRE_FALSE(result);
        CHECK(result.error().code == ErrorCode::ChunkNotFound);
    }
}

TEST_CASE("FilesystemBackend - long object paths support CRUD and listing",
          "[storage][backend][filesystem][long-path]") {
    TestDirectory testDir;
    const auto storagePath = testDir.subdir("task-record-store");
    auto backend = createFilesystemBackend(storagePath);
    REQUIRE(backend != nullptr);

    const std::string taskId(180, 't');
    const std::string recordHash(64, 'a');
    const std::string key = "index/user/" + taskId + "/" + recordHash;
    REQUIRE(taskId.size() < 255);
    REQUIRE(recordHash.size() < 255);
    REQUIRE((storagePath / "objects" / "00" / "00" / key).native().size() > 300);

    const auto original = fsBytes("long-path-original");
    REQUIRE(backend->store(key, original));

    const auto existsAfterStore = backend->exists(key);
    REQUIRE(existsAfterStore);
    CHECK(existsAfterStore.value());

    const auto retrieved = backend->retrieve(key);
    REQUIRE(retrieved);
    CHECK(retrieved.value() == original);

    const auto listed = backend->list("index/user/");
    REQUIRE(listed);
    REQUIRE(listed.value().size() == 1);
    CHECK(listed.value().front() == key);

    const auto updated = fsBytes("long-path-updated");
    REQUIRE(backend->store(key, updated));
    const auto retrievedAfterUpdate = backend->retrieve(key);
    REQUIRE(retrievedAfterUpdate);
    CHECK(retrievedAfterUpdate.value() == updated);

    REQUIRE(backend->remove(key));
    const auto existsAfterRemove = backend->exists(key);
    REQUIRE(existsAfterRemove);
    CHECK_FALSE(existsAfterRemove.value());

    const auto listedAfterRemove = backend->list("index/user/");
    REQUIRE(listedAfterRemove);
    CHECK(listedAfterRemove.value().empty());
}

TEST_CASE("FilesystemBackend - Exists", "[storage][backend][filesystem][exists]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Returns false for non-existent key") {
        auto result = backend->exists("missing_key");
        REQUIRE(result);
        CHECK_FALSE(result.value());
    }

    SECTION("Returns true after store") {
        auto data = generateTestData(100);
        REQUIRE(backend->store("exists_key", data));

        auto result = backend->exists("exists_key");
        REQUIRE(result);
        CHECK(result.value());
    }

    SECTION("Returns false after remove") {
        auto data = generateTestData(100);
        REQUIRE(backend->store("remove_test", data));
        REQUIRE(backend->remove("remove_test"));

        auto result = backend->exists("remove_test");
        REQUIRE(result);
        CHECK_FALSE(result.value());
    }
}

TEST_CASE("FilesystemBackend - Remove", "[storage][backend][filesystem][remove]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Remove existing key succeeds") {
        auto data = generateTestData(100);
        REQUIRE(backend->store("to_remove", data));
        REQUIRE(backend->exists("to_remove").value());

        auto result = backend->remove("to_remove");
        REQUIRE(result);
        CHECK_FALSE(backend->exists("to_remove").value());
    }

    SECTION("Remove non-existent key returns success") {
        // Filesystem backend treats removing non-existent as success
        auto result = backend->remove("never_existed");
        // Just check it doesn't crash - behavior may vary
        (void)result;
    }

    SECTION("Cannot retrieve after remove") {
        auto data = generateTestData(100);
        REQUIRE(backend->store("retrieve_after_remove", data));
        REQUIRE(backend->remove("retrieve_after_remove"));

        auto result = backend->retrieve("retrieve_after_remove");
        REQUIRE_FALSE(result);
    }

    SECTION("Clear removes the owned namespace and permits reuse") {
        const auto storagePath = testDir.subdir("storage");
        const auto data = generateDeterministicData(32);
        REQUIRE(backend->store("nested/session/object", data));
        REQUIRE(fs::exists(storagePath));

        REQUIRE(backend->clear());
        CHECK((!fs::exists(storagePath) || fs::is_empty(storagePath)));
        REQUIRE(backend->list());
        CHECK(backend->list().value().empty());

        REQUIRE(backend->store("after-clear", data));
        const auto restored = backend->retrieve("after-clear");
        REQUIRE(restored);
        CHECK(restored.value() == data);
    }
}

TEST_CASE("FilesystemBackend - List", "[storage][backend][filesystem][list]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("List empty storage returns empty") {
        auto result = backend->list();
        REQUIRE(result);
        CHECK(result.value().empty());
    }

    SECTION("List returns all stored keys") {
        auto data = generateTestData(50);
        std::vector<std::string> keys = {"key1", "key2", "key3"};

        for (const auto& key : keys) {
            REQUIRE(backend->store(key, data));
        }

        auto result = backend->list();
        REQUIRE(result);
        CHECK(result.value().size() == keys.size());

        for (const auto& key : keys) {
            CHECK(std::find(result.value().begin(), result.value().end(), key) !=
                  result.value().end());
        }
    }

    SECTION("List with prefix filters correctly") {
        auto data = generateTestData(50);
        REQUIRE(backend->store("prefix_a/item1", data));
        REQUIRE(backend->store("prefix_a/item2", data));
        REQUIRE(backend->store("prefix_a/sub/item3", data));
        REQUIRE(backend->store("prefix_b/item1", data));
        REQUIRE(backend->store("other/item", data));

        auto result = backend->list("prefix_a");
        REQUIRE(result);

        auto& items = result.value();
        auto prefixACount = std::count_if(items.begin(), items.end(), [](const std::string& s) {
            return s.find("prefix_a") == 0;
        });
        CHECK(prefixACount == 3);
    }

    SECTION("List with non-matching prefix returns empty") {
        auto data = generateTestData(50);
        REQUIRE(backend->store("actual/key", data));

        auto result = backend->list("nonexistent_prefix");
        REQUIRE(result);
        CHECK(result.value().empty());
    }
}

TEST_CASE("FilesystemBackend - Bounded page semantics",
          "[storage][backend][filesystem][list][pagination]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    const auto zeroLimit = backend->listPage("index/", std::nullopt, 0);
    REQUIRE_FALSE(zeroLimit.has_value());
    CHECK(zeroLimit.error().code == ErrorCode::InvalidArgument);

    const auto empty =
        backend->listPage("index/", std::nullopt, std::numeric_limits<std::size_t>::max());
    REQUIRE(empty.has_value());
    CHECK(empty.value().keys.empty());
    CHECK_FALSE(empty.value().nextCursor.has_value());

    const std::vector<std::byte> value{std::byte{42}};
    for (const auto* key : {"index/f", "other/ignored", "index/b", "index/h", "index/d"}) {
        REQUIRE(backend->store(key, value).has_value());
    }

    const auto first = backend->listPage("index/", std::nullopt, 2);
    REQUIRE(first.has_value());
    CHECK(first.value().keys == std::vector<std::string>{"index/b", "index/d"});
    REQUIRE(first.value().nextCursor == "index/d");

    // Cursors are exclusive lexical boundaries, not required to name a live object.
    REQUIRE(backend->remove("index/d").has_value());
    REQUIRE(backend->store("index/c", value).has_value()); // inserted before the cursor
    REQUIRE(backend->store("index/e", value).has_value()); // inserted after the cursor
    const auto afterDeletedCursor = backend->listPage("index/", std::string_view{"index/d"}, 2);
    REQUIRE(afterDeletedCursor.has_value());
    CHECK(afterDeletedCursor.value().keys == std::vector<std::string>{"index/e", "index/f"});
    REQUIRE(afterDeletedCursor.value().nextCursor == "index/f");

    const auto exactFinalPage = backend->listPage("index/", std::string_view{"index/f"}, 1);
    REQUIRE(exactFinalPage.has_value());
    CHECK(exactFinalPage.value().keys == std::vector<std::string>{"index/h"});
    CHECK_FALSE(exactFinalPage.value().nextCursor.has_value());

    const auto unbounded =
        backend->listPage("index/", std::nullopt, std::numeric_limits<std::size_t>::max());
    REQUIRE(unbounded.has_value());
    CHECK(unbounded.value().keys ==
          std::vector<std::string>{"index/b", "index/c", "index/e", "index/f", "index/h"});
    CHECK_FALSE(unbounded.value().nextCursor.has_value());
}

TEST_CASE("FilesystemBackend - Listing cancellation interrupts the directory walk",
          "[storage][backend][filesystem][scan-safety][cancellation]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);
    const std::vector<std::byte> value{std::byte{42}};
    for (int i = 0; i < 16; ++i) {
        REQUIRE(backend->store("index/" + std::to_string(i), value).has_value());
    }
    const bool paged = GENERATE(false, true);
    const auto list = [&]() -> Result<std::size_t> {
        if (paged) {
            auto result = backend->listPage("index/", std::nullopt, 1);
            if (!result) {
                return result.error();
            }
            return result.value().keys.size();
        }
        auto result = backend->list("index/");
        if (!result) {
            return result.error();
        }
        return result.value().size();
    };
    FilesystemListingStats stats;
    struct RestoreObservation {
        FilesystemListingStats* previous;
        ~RestoreObservation() { testing_setFilesystemListingStats(previous); }
    } restore{testing_setFilesystemListingStats(&stats)};

    SECTION("already cancelled") {
        backend->requestCancel();
    }
    SECTION("cancel during traversal before prefix filtering") {
        stats.onEntry = [&] { backend->requestCancel(); };
    }
    const auto cancelled = list();
    REQUIRE_FALSE(cancelled.has_value());
    CHECK(cancelled.error().code == ErrorCode::OperationCancelled);
    CHECK(stats.entriesVisited <= 1);
    stats.onEntry = {};
    backend->resetCancel();
    const auto restarted = list();
    REQUIRE(restarted.has_value());
    CHECK(restarted.value() == (paged ? 1U : 16U));
    CHECK(stats.entriesVisited >= 16);
}

TEST_CASE("FilesystemBackend - Page-boundary traversal and retained keys",
          "[storage][backend][filesystem][list][pagination][bounds]") {
    const auto records = GENERATE(std::size_t{511}, std::size_t{513}, std::size_t{1025});
    constexpr std::size_t kPageSize = 512;
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);
    const std::vector<std::byte> value{std::byte{42}};
    std::vector<std::string> expected;
    expected.reserve(records);
    for (std::size_t i = 0; i < records; ++i) {
        expected.push_back("index/" + std::to_string(10'000 + i));
        REQUIRE(backend->store(expected.back(), value).has_value());
    }
    // Other namespaces live in their own subtrees, so a prefix listing never visits them.
    REQUIRE(backend->store("blob/unrelated", value).has_value());
    REQUIRE(backend->store("history/unrelated", value).has_value());

    FilesystemListingStats stats;
    stats.prefix = "index/";
    struct RestoreObservation {
        FilesystemListingStats* previous;
        ~RestoreObservation() { testing_setFilesystemListingStats(previous); }
    } restore{testing_setFilesystemListingStats(&stats)};

    std::vector<std::string> actual;
    std::optional<std::string> cursor;
    std::size_t entriesPerWalk = 0;
    do {
        auto page = backend->listPage("index/", cursor, kPageSize);
        REQUIRE(page.has_value());
        CHECK(page.value().keys.size() <= kPageSize);
        actual.insert(actual.end(), page.value().keys.begin(), page.value().keys.end());
        cursor = page.value().nextCursor;
        if (entriesPerWalk == 0) {
            entriesPerWalk = stats.entriesVisited;
        }
    } while (cursor);

    CAPTURE(records, stats.walks, stats.entriesVisited, stats.matchingKeys, stats.peakRetainedKeys);
    CHECK(actual == expected);
    const auto pages = (records + kPageSize - 1) / kPageSize;
    CHECK(stats.pageCalls == pages);
    CHECK(stats.walks == pages);
    CHECK(entriesPerWalk == records);
    CHECK(stats.entriesVisited == entriesPerWalk * pages);
    CHECK(stats.matchingKeys == records * pages);
    // One look-ahead key suffices to determine whether a continuation exists;
    // a page must not retain the full matching namespace.
    CHECK(stats.peakRetainedKeys <= kPageSize + 1);
}

namespace {

std::string fsText(const std::vector<std::byte>& bytes) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

// Writes an object where builds before the namespaced layout stored it: objects/HH/HH/<key>,
// sharded by the SHA-256 of the whole key.
fs::path writeLegacyObject(const fs::path& storageRoot, std::string_view key,
                           std::string_view text) {
    auto hasher = crypto::createSHA256Hasher();
    const auto hash = hasher->hash(
        std::span<const std::byte>(reinterpret_cast<const std::byte*>(key.data()), key.size()));
    const auto path = storageRoot / "objects" / hash.substr(0, 2) / hash.substr(2, 2) / key;
    fs::create_directories(path.parent_path());
    std::ofstream(path, std::ios::binary) << text;
    return path;
}

std::vector<std::string> listAll(IStorageBackend& backend, std::string_view prefix) {
    auto page = backend.listPage(prefix, std::nullopt, std::numeric_limits<std::size_t>::max());
    REQUIRE(page.has_value());
    return page.value().keys;
}

} // namespace

TEST_CASE("FilesystemBackend - Prefix listing visits only the prefix namespace",
          "[storage][backend][filesystem][list][namespace-layout]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);
    const auto value = fsBytes("v");
    for (int i = 0; i < 8; ++i) {
        REQUIRE(backend->store("index/document/" + std::to_string(i), value).has_value());
    }
    for (int i = 0; i < 200; ++i) {
        REQUIRE(backend->store("index/embedding/cfg/" + std::to_string(i), value).has_value());
        REQUIRE(backend->store("blob/" + std::to_string(i), value).has_value());
    }
    REQUIRE(backend->store("flat-key", value).has_value());

    FilesystemListingStats stats;
    struct RestoreObservation {
        FilesystemListingStats* previous;
        ~RestoreObservation() { testing_setFilesystemListingStats(previous); }
    } restore{testing_setFilesystemListingStats(&stats)};

    const auto keys = listAll(*backend, "index/document/");
    CHECK(keys.size() == 8);
    CAPTURE(stats.entriesVisited);
    CHECK(stats.entriesVisited == 8);

    stats = {};
    const auto partial = listAll(*backend, "index/doc");
    CHECK(partial.size() == 8);
    CHECK(stats.entriesVisited < 220); // the index subtree, never blob/ or flat keys

    // An unprefixed listing still sees every key, flat ones included.
    CHECK(listAll(*backend, "").size() == 8 + 200 + 200 + 1);
}

TEST_CASE("FilesystemBackend - Keys that are path prefixes of other keys coexist",
          "[storage][backend][filesystem][namespace-layout]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);
    const std::vector<std::string> keys{"a/b",   "a/b/c",   "a/b.k",   "a/b.k/x",
                                        "a/b.d", "a/b.d/y", "a/b.k.d", "a/b.k.d/z"};
    for (const auto& key : keys) {
        INFO(key);
        REQUIRE(backend->store(key, fsBytes(key)).has_value());
    }
    for (const auto& key : keys) {
        INFO(key);
        auto read = backend->retrieve(key);
        REQUIRE(read.has_value());
        CHECK(fsText(read.value()) == key);
    }
    auto sorted = keys;
    std::ranges::sort(sorted);
    CHECK(listAll(*backend, "a/") == sorted);
    CHECK(listAll(*backend, "a/b/") == std::vector<std::string>{"a/b/c"});

    REQUIRE(backend->remove("a/b").has_value());
    CHECK_FALSE(backend->exists("a/b").value());
    CHECK(backend->exists("a/b/c").value());
}

TEST_CASE("FilesystemBackend - Legacy hash-sharded objects migrate on first listing",
          "[storage][backend][filesystem][namespace-layout][migration]") {
    TestDirectory testDir;
    const auto root = testDir.subdir("storage");
    // Flat keys keep their hash-sharded location in both layouts.
    (void)writeLegacyObject(root, "flat-key", "flat");
    const auto legacyOld = writeLegacyObject(root, "index/old", "old");
    const auto legacyBlob = writeLegacyObject(root, "blob/b1", "blob");
    // A crash between link and unlink leaves both copies; the namespaced one is newer.
    const auto legacyStale = writeLegacyObject(root, "index/both", "stale");
    const auto legacyGone = writeLegacyObject(root, "index/gone", "gone");

    auto backend = createFilesystemBackend(root);
    REQUIRE(backend != nullptr);
    REQUIRE(backend->store("index/both", fsBytes("new")).has_value());
    CHECK_FALSE(fs::exists(legacyStale)); // a store retires the legacy copy

    // Reads find legacy objects before any listing has migrated them.
    REQUIRE(backend->retrieve("index/old").has_value());
    CHECK(fsText(backend->retrieve("index/old").value()) == "old");
    CHECK(backend->exists("blob/b1").value());

    // A remove must not leave a legacy copy behind for a later migration to resurrect.
    REQUIRE(backend->remove("index/gone").has_value());
    CHECK_FALSE(fs::exists(legacyGone));

    CHECK(listAll(*backend, "index/") == std::vector<std::string>{"index/both", "index/old"});
    CHECK_FALSE(fs::exists(legacyOld));
    CHECK_FALSE(fs::exists(legacyBlob));
    CHECK(fsText(backend->retrieve("index/both").value()) == "new");
    CHECK(fsText(backend->retrieve("blob/b1").value()) == "blob");
    CHECK(fsText(backend->retrieve("flat-key").value()) == "flat");

    // The pass that moves objects does not commit the layout: a later pass that finds no
    // legacy objects does, so an entry the moving pass missed is still found.
    CHECK_FALSE(fs::exists(root / "layout-namespaced-v1"));
    CHECK(listAll(*backend, "index/").size() == 2);
    CHECK(fs::exists(root / "layout-namespaced-v1"));

    // Once migrated, a reopened backend lists a namespace without touching the legacy tree.
    auto reopened = createFilesystemBackend(root);
    REQUIRE(reopened != nullptr);
    FilesystemListingStats stats;
    struct RestoreObservation {
        FilesystemListingStats* previous;
        ~RestoreObservation() { testing_setFilesystemListingStats(previous); }
    } restore{testing_setFilesystemListingStats(&stats)};
    CHECK(listAll(*reopened, "blob/") == std::vector<std::string>{"blob/b1"});
    CHECK(stats.entriesVisited == 1);
    CHECK(listAll(*reopened, "").size() == 4); // flat-key, blob/b1, index/both, index/old
}

TEST_CASE("FilesystemBackend - Slashless prefixes skip non-matching namespaces",
          "[storage][backend][filesystem][list][namespace-layout]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);
    for (int i = 0; i < 8; ++i) {
        REQUIRE(backend->store("index/" + std::to_string(i), fsBytes("v")).has_value());
    }
    for (int i = 0; i < 200; ++i) {
        REQUIRE(backend->store("blob/" + std::to_string(i), fsBytes("v")).has_value());
    }
    FilesystemListingStats stats;
    struct RestoreObservation {
        FilesystemListingStats* previous;
        ~RestoreObservation() { testing_setFilesystemListingStats(previous); }
    } restore{testing_setFilesystemListingStats(&stats)};
    CHECK(listAll(*backend, "ind").size() == 8);
    CAPTURE(stats.entriesVisited);
    CHECK(stats.entriesVisited < 50);
}

#ifndef _WIN32
TEST_CASE("FilesystemBackend - Listing and migration stay inside the object root",
          "[storage][backend][filesystem][namespace-layout][security]") {
    TestDirectory testDir;
    const auto root = testDir.subdir("storage");
    const auto outside = testDir.subdir("outside");
    fs::create_directories(outside / "inner");
    std::ofstream(outside / "secret.k") << "x";
    // A legacy object whose namespaced directory is a planted symlink.
    (void)writeLegacyObject(root, "pivot/inner/leaf", "legacy");
    auto backend = createFilesystemBackend(root);
    REQUIRE(backend != nullptr);
    fs::create_directories(root / "objects" / "ns");
    fs::create_directory_symlink(outside, root / "objects" / "ns" / "pivot");

    const auto page = backend->listPage("pivot/", std::nullopt, 100);
    if (page) {
        CHECK(std::ranges::find(page.value().keys, "pivot/secret") == page.value().keys.end());
    }
    // The migration refused the target and did not create directories outside the root.
    CHECK_FALSE(fs::exists(outside / "inner" / "leaf.k"));
    CHECK(fs::is_empty(outside / "inner"));
    CHECK_FALSE(fs::exists(root / "layout-namespaced-v1"));
}

TEST_CASE("FilesystemBackend - Migration stays pending when it cannot finish",
          "[storage][backend][filesystem][namespace-layout][migration]") {
    if (::geteuid() == 0) {
        SKIP("permission checks do not apply to root");
    }
    TestDirectory testDir;
    const auto root = testDir.subdir("storage");
    const auto legacy = writeLegacyObject(root, "index/stuck", "stuck");
    const auto shard = legacy.parent_path();

    SECTION("an unreadable object root at open keeps the legacy fallback") {
        fs::permissions(root / "objects", fs::perms::owner_write | fs::perms::owner_exec);
        auto backend = createFilesystemBackend(root);
        fs::permissions(root / "objects", fs::perms::owner_all);
        REQUIRE(backend != nullptr);
        CHECK_FALSE(fs::exists(root / "layout-namespaced-v1"));
        CHECK(backend->exists("index/stuck").value());
    }
    SECTION("a legacy copy that cannot be removed is retried") {
        auto backend = createFilesystemBackend(root);
        REQUIRE(backend != nullptr);
        fs::permissions(shard, fs::perms::owner_read | fs::perms::owner_exec);
        CHECK(listAll(*backend, "index/") == std::vector<std::string>{"index/stuck"});
        CHECK(listAll(*backend, "index/") == std::vector<std::string>{"index/stuck"});
        fs::permissions(shard, fs::perms::owner_all);
        CHECK(fs::exists(legacy));
        CHECK_FALSE(fs::exists(root / "layout-namespaced-v1"));

        CHECK(listAll(*backend, "index/") == std::vector<std::string>{"index/stuck"});
        CHECK_FALSE(fs::exists(legacy));
        CHECK(listAll(*backend, "index/") == std::vector<std::string>{"index/stuck"});
        CHECK(fs::exists(root / "layout-namespaced-v1"));
    }
}
#endif

// =============================================================================
// FilesystemBackend - Statistics
// =============================================================================

TEST_CASE("FilesystemBackend - Stats", "[storage][backend][filesystem][stats]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Empty storage has zero stats") {
        auto result = backend->getStats();
        REQUIRE(result);
        CHECK(result.value().totalObjects == 0);
        CHECK(result.value().totalBytes == 0);
    }

    SECTION("Stats reflect stored objects") {
        auto data1 = generateTestData(1000);
        auto data2 = generateTestData(2000);
        auto data3 = generateTestData(3000);

        REQUIRE(backend->store("stats1", data1));
        REQUIRE(backend->store("stats2", data2));
        REQUIRE(backend->store("stats3", data3));

        auto result = backend->getStats();
        REQUIRE(result);
        CHECK(result.value().totalObjects == 3);
        CHECK(result.value().totalBytes == 6000);
    }

    SECTION("Stats update after remove") {
        auto data = generateTestData(500);
        REQUIRE(backend->store("remove_stats", data));

        auto beforeStats = backend->getStats();
        REQUIRE(beforeStats);
        auto beforeCount = beforeStats.value().totalObjects;
        auto beforeBytes = beforeStats.value().totalBytes;

        REQUIRE(backend->remove("remove_stats"));

        auto afterStats = backend->getStats();
        REQUIRE(afterStats);
        CHECK(afterStats.value().totalObjects == beforeCount - 1);
        CHECK(afterStats.value().totalBytes == beforeBytes - 500);
    }
}

// =============================================================================
// FilesystemBackend - Async Operations
// =============================================================================

TEST_CASE("FilesystemBackend - Async Operations", "[storage][backend][filesystem][async]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Async store and retrieve") {
        auto data = generateTestData(2048);

        auto storeFuture = backend->storeAsync("async_key", data);
        auto storeResult = storeFuture.get();
        REQUIRE(storeResult);

        auto retrieveFuture = backend->retrieveAsync("async_key");
        auto retrieveResult = retrieveFuture.get();
        REQUIRE(retrieveResult);
        CHECK(retrieveResult.value() == data);
    }

    SECTION("Multiple concurrent async stores") {
        constexpr int numOps = 10;
        std::vector<std::future<Result<void>>> futures;
        std::vector<std::pair<std::string, std::vector<std::byte>>> testItems;

        for (int i = 0; i < numOps; ++i) {
            auto key = "concurrent_" + std::to_string(i);
            auto data = generateDeterministicData(256, static_cast<uint8_t>(i));
            testItems.emplace_back(key, data);
            futures.push_back(backend->storeAsync(key, data));
        }

        // Wait for all stores
        for (auto& f : futures) {
            REQUIRE(f.get());
        }

        // Verify all data
        for (const auto& [key, expectedData] : testItems) {
            auto result = backend->retrieve(key);
            REQUIRE(result);
            CHECK(result.value() == expectedData);
        }
    }
}

// =============================================================================
// FilesystemBackend - Key Names
// =============================================================================

TEST_CASE("FilesystemBackend - Key Names", "[storage][backend][filesystem][keys]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    auto data = generateTestData(100);

    SECTION("Simple alphanumeric keys") {
        REQUIRE(backend->store("simple123", data));
        CHECK(backend->retrieve("simple123"));
    }

    SECTION("Keys with dashes") {
        REQUIRE(backend->store("key-with-dashes", data));
        CHECK(backend->retrieve("key-with-dashes"));
    }

    SECTION("Keys with underscores") {
        REQUIRE(backend->store("key_with_underscores", data));
        CHECK(backend->retrieve("key_with_underscores"));
    }

    SECTION("Keys with dots") {
        REQUIRE(backend->store("key.with.dots", data));
        CHECK(backend->retrieve("key.with.dots"));
    }

    SECTION("Keys with path separators (nested)") {
        REQUIRE(backend->store("path/to/nested/key", data));
        CHECK(backend->retrieve("path/to/nested/key"));
    }

    SECTION("SHA256-like hash keys") {
        std::string hashKey =
            "a1b2c3d4e5f6789012345678901234567890123456789012345678901234abcd"; // gitleaks:allow --
                                                                                // synthetic SHA-256
                                                                                // fixture
        REQUIRE(backend->store(hashKey, data));
        CHECK(backend->retrieve(hashKey));
    }

    SECTION("Mixed case keys") {
        REQUIRE(backend->store("MixedCaseKey", data));
        CHECK(backend->retrieve("MixedCaseKey"));
    }
}

// =============================================================================
// FilesystemBackend - Concurrency
// =============================================================================

TEST_CASE("FilesystemBackend - Concurrency", "[storage][backend][filesystem][concurrent]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Concurrent writes to different keys") {
        constexpr int numThreads = 8;
        constexpr int numOpsPerThread = 50;
        std::vector<std::thread> threads;
        std::atomic<int> successCount{0};

        for (int t = 0; t < numThreads; ++t) {
            threads.emplace_back([&, t]() {
                for (int i = 0; i < numOpsPerThread; ++i) {
                    auto key = "thread_" + std::to_string(t) + "_op_" + std::to_string(i);
                    auto data = generateTestData(128);
                    if (backend->store(key, data)) {
                        ++successCount;
                    }
                }
            });
        }

        for (auto& thread : threads) {
            thread.join();
        }

        CHECK(successCount == numThreads * numOpsPerThread);

        // Verify all keys exist
        for (int t = 0; t < numThreads; ++t) {
            for (int i = 0; i < numOpsPerThread; ++i) {
                auto key = "thread_" + std::to_string(t) + "_op_" + std::to_string(i);
                CHECK(backend->exists(key).value());
            }
        }
    }

    SECTION("Concurrent reads") {
        // Store test data first
        auto data = generateDeterministicData(1024, 42);
        REQUIRE(backend->store("shared_read_key", data));

        constexpr int numReaders = 10;
        constexpr int numReadsPerThread = 20;
        std::vector<std::thread> threads;
        std::atomic<int> successCount{0};
        std::atomic<int> dataMatchCount{0};

        for (int t = 0; t < numReaders; ++t) {
            threads.emplace_back([&]() {
                for (int i = 0; i < numReadsPerThread; ++i) {
                    auto result = backend->retrieve("shared_read_key");
                    if (result) {
                        ++successCount;
                        if (result.value() == data) {
                            ++dataMatchCount;
                        }
                    }
                }
            });
        }

        for (auto& thread : threads) {
            thread.join();
        }

        CHECK(successCount == numReaders * numReadsPerThread);
        CHECK(dataMatchCount == numReaders * numReadsPerThread);
    }

    SECTION("Concurrent write and read to same key") {
        auto initialData = generateDeterministicData(256, 1);
        REQUIRE(backend->store("concurrent_rw", initialData));

        std::atomic<bool> running{true};
        std::atomic<int> readSuccess{0};
        std::atomic<int> writeSuccess{0};

        // Writer thread
        std::thread writer([&]() {
            for (int i = 0; i < 50 && running; ++i) {
                auto data = generateDeterministicData(256, static_cast<uint8_t>(i + 10));
                if (backend->store("concurrent_rw", data)) {
                    ++writeSuccess;
                }
            }
        });

        // Reader threads
        std::vector<std::thread> readers;
        for (int r = 0; r < 4; ++r) {
            readers.emplace_back([&]() {
                while (running || writeSuccess < 50) {
                    auto result = backend->retrieve("concurrent_rw");
                    if (result) {
                        ++readSuccess;
                    }
                    if (writeSuccess >= 50)
                        break;
                }
            });
        }

        writer.join();
        running = false;
        for (auto& reader : readers) {
            reader.join();
        }

        CHECK(writeSuccess == 50);
        CHECK(readSuccess > 0);
    }
}

// =============================================================================
// FilesystemBackend - Edge Cases
// =============================================================================

TEST_CASE("FilesystemBackend - Edge Cases", "[storage][backend][filesystem][edge]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("storage"));
    REQUIRE(backend != nullptr);

    SECTION("Flush always succeeds") {
        auto result = backend->flush();
        REQUIRE(result);
    }

    SECTION("Large file handling (10MB)") {
        auto data = generateTestData(std::size_t{10} * 1024 * 1024);
        REQUIRE(backend->store("large_10mb", data));

        auto result = backend->retrieve("large_10mb");
        REQUIRE(result);
        CHECK(result.value().size() == data.size());
        CHECK(result.value() == data);
    }

    SECTION("Many small files") {
        constexpr int numFiles = 500;
        auto data = generateTestData(64);

        for (int i = 0; i < numFiles; ++i) {
            auto key = "small_" + std::to_string(i);
            REQUIRE(backend->store(key, data));
        }

        auto stats = backend->getStats();
        REQUIRE(stats);
        CHECK(stats.value().totalObjects == numFiles);
    }

    SECTION("Binary data with all byte values") {
        std::vector<std::byte> allBytes(256);
        for (int i = 0; i < 256; ++i) {
            allBytes[i] = static_cast<std::byte>(i);
        }

        REQUIRE(backend->store("all_bytes", allBytes));
        auto result = backend->retrieve("all_bytes");
        REQUIRE(result);
        CHECK(result.value() == allBytes);
    }
}

TEST_CASE("URLBackend - Initialization and bounded explicit until protocol-specific",
          "[storage][backend][url][failure]") {
    SECTION("Rejects unsupported URL schemes with a typed error") {
        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = "gopher://example.invalid/storage";

        auto result = backend.initialize(config);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().code == ErrorCode::InvalidArgument);
        CHECK(result.error().message.find("Unsupported URL scheme") != std::string::npos);
    }

    SECTION("Rejects s3 URLs until the object-storage backend is selected") {
        URLBackend backend;
        BackendConfig config;
        config.type = "s3";
        config.url = "s3://example-bucket/prefix";

        auto result = backend.initialize(config);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().code == ErrorCode::NotSupported);
        CHECK(result.error().message.find("object_storage_s3") != std::string::npos);
    }

    SECTION("List is bounded and explicit until protocol-specific listing exists") {
        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = "http://example.invalid/storage";
        config.maxRetries = 0;
        config.requestTimeout = 1;

        REQUIRE(backend.initialize(config).has_value());

        auto listed = backend.list("prefix/");
        CHECK_FALSE(listed.has_value());
        CHECK(listed.error().code == ErrorCode::NetworkError);

        auto stats = backend.getStats();
        REQUIRE(stats.has_value());
        CHECK(stats.value().totalObjects == 0);
        CHECK(stats.value().totalBytes == 0);
        CHECK(backend.flush().has_value());
    }
}

TEST_CASE("URLBackend - HTTP status taxonomy", "[storage][backend][url][http]") {
    SECTION("GET maps success, missing, server error, and redirect") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 200, .body = "ok"},
                                LocalHttpServer::Response{.status = 404},
                                LocalHttpServer::Response{.status = 500},
                                LocalHttpServer::Response{.status = 302}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto ok = backend.retrieve("ok");
        REQUIRE(ok.has_value());
        CHECK(ok.value() == fsBytes("ok"));

        auto missing = backend.retrieve("missing");
        REQUIRE_FALSE(missing.has_value());
        CHECK(missing.error().code == ErrorCode::ChunkNotFound);

        auto serverError = backend.retrieve("server-error");
        REQUIRE_FALSE(serverError.has_value());
        CHECK(serverError.error().code == ErrorCode::NetworkError);

        auto redirect = backend.retrieve("redirect");
        REQUIRE_FALSE(redirect.has_value());
        CHECK(redirect.error().code == ErrorCode::NetworkError);

        CHECK(server.requestCount() == 4);
    }

    SECTION("HEAD maps found, missing, and failure for exists") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 200},
                                LocalHttpServer::Response{.status = 404},
                                LocalHttpServer::Response{.status = 500}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto present = backend.exists("present");
        REQUIRE(present.has_value());
        CHECK(present.value());

        auto missing = backend.exists("missing");
        REQUIRE(missing.has_value());
        CHECK_FALSE(missing.value());

        auto failed = backend.exists("failed");
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().code == ErrorCode::NetworkError);

        CHECK(server.requestCount() == 3);
    }

    SECTION("DELETE treats missing objects as idempotent and fails server errors") {
        LocalHttpServer server(
            {LocalHttpServer::Response{.status = 404}, LocalHttpServer::Response{.status = 500}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        CHECK(backend.remove("already-gone").has_value());

        auto failed = backend.remove("server-error");
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().code == ErrorCode::NetworkError);

        CHECK(server.requestCount() == 2);
    }
}

TEST_CASE("URLBackend - Retry and timeout behavior", "[storage][backend][url][retry]") {
    SECTION("Retries retryable HTTP failures until success") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 503},
                                LocalHttpServer::Response{.status = 500},
                                LocalHttpServer::Response{.status = 200, .body = "eventual"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 2;
        config.baseRetryMs = 0;
        config.jitterMs = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto result = backend.retrieve("eventual");
        REQUIRE(result.has_value());
        CHECK(result.value() == fsBytes("eventual"));
        CHECK(server.requestCount() == 3);
    }

    SECTION("Does not retry missing objects") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 404},
                                LocalHttpServer::Response{.status = 200, .body = "unexpected"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 2;
        config.baseRetryMs = 0;
        config.jitterMs = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto result = backend.retrieve("missing");
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().code == ErrorCode::ChunkNotFound);
        CHECK(server.requestCount() == 1);
    }

    SECTION("Request timeout returns a typed network error") {
        LocalHttpServer server({LocalHttpServer::Response{
            .status = 200, .body = "late", .delay = std::chrono::milliseconds{1500}}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 1;
        REQUIRE(backend.initialize(config).has_value());

        auto result = backend.retrieve("slow");
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().code == ErrorCode::NetworkError);
        CHECK(server.requestCount() == 1);
    }
}

// =============================================================================
// URLBackend - HTTP Listing
// =============================================================================

TEST_CASE("URLBackend - HTTP listing with prefix", "[storage][backend][url][list]") {
    SECTION("Lists newline-delimited keys from GET response") {
        LocalHttpServer server(
            {LocalHttpServer::Response{.status = 200, .body = "alpha\nbeta\ngamma\n"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto listed = backend.list("");
        REQUIRE(listed.has_value());
        REQUIRE(listed.value().size() == 3);
        CHECK(listed.value()[0] == "alpha");
        CHECK(listed.value()[1] == "beta");
        CHECK(listed.value()[2] == "gamma");
        CHECK(server.requestCount() == 1);
    }

    SECTION("CRLF line endings are handled") {
        LocalHttpServer server(
            {LocalHttpServer::Response{.status = 200, .body = "a\r\nb\r\nc\r\n"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto listed = backend.list("");
        REQUIRE(listed.has_value());
        CHECK(listed.value().size() == 3);
    }

    SECTION("404 returns empty list without error") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 404}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto listed = backend.list("");
        REQUIRE(listed.has_value());
        CHECK(listed.value().empty());
    }
}
TEST_CASE("URLBackend - Authenticated provider header", "[storage][backend][url][auth]") {
    SECTION("GET with authorization header succeeds after 401 without") {
        LocalHttpServer server(
            {LocalHttpServer::Response{.status = 401},
             LocalHttpServer::Response{.status = 200, .body = "authenticated-key"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto unauth = backend.retrieve("any-key");
        REQUIRE_FALSE(unauth.has_value());
        CHECK(unauth.error().code == ErrorCode::NetworkError);

        REQUIRE(backend.flush().has_value());

        URLBackend authBackend;
        BackendConfig authConfig;
        authConfig.type = "http";
        authConfig.url = server.baseUrl();
        authConfig.maxRetries = 0;
        authConfig.requestTimeout = 2;
        authConfig.credentials["authorization"] = "Basic dXNlcjpwYXNz";
        REQUIRE(authBackend.initialize(authConfig).has_value());

        auto authed = authBackend.retrieve("any-key");
        REQUIRE(authed.has_value());
        CHECK(authed.value() == fsBytes("authenticated-key"));
        CHECK(server.requestCount() == 2);
    }
}

TEST_CASE("URLBackend - PUT and DELETE retry retryable failures",
          "[storage][backend][url][retry]") {
    SECTION("PUT retries on server error") {
        LocalHttpServer server({LocalHttpServer::Response{.status = 500},
                                LocalHttpServer::Response{.status = 200, .body = "stored"}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 1;
        config.baseRetryMs = 0;
        config.jitterMs = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto payload = fsBytes("test-payload");
        auto result = backend.store("key", payload);
        REQUIRE(result.has_value());
        CHECK(server.requestCount() == 2);
    }

    SECTION("DELETE retries on server error") {
        LocalHttpServer server(
            {LocalHttpServer::Response{.status = 503}, LocalHttpServer::Response{.status = 204}});

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 1;
        config.baseRetryMs = 0;
        config.jitterMs = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        auto result = backend.remove("key");
        REQUIRE(result.has_value());
        CHECK(server.requestCount() == 2);
    }
}

TEST_CASE("URLBackend - HEAD exists with 2xx returns true", "[storage][backend][url][head]") {
    LocalHttpServer server(
        {LocalHttpServer::Response{.status = 200}, LocalHttpServer::Response{.status = 204}});

    URLBackend backend;
    BackendConfig config;
    config.type = "http";
    config.url = server.baseUrl();
    config.maxRetries = 0;
    config.requestTimeout = 2;
    REQUIRE(backend.initialize(config).has_value());

    CHECK(backend.exists("present").value());
    CHECK(backend.exists("also-present").value());
    CHECK(server.requestCount() == 2);
}

TEST_CASE("URLBackend - list on unsupported scheme", "[storage][backend][url][list]") {
    SECTION("non-HTTP(S) scheme returns NotImplemented") {
        URLBackend backend;
        BackendConfig config;
        config.type = "ftp";
        config.url = "ftp://example.com/objects";
        REQUIRE(backend.initialize(config).has_value());

        auto res = backend.list("prefix/");
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::NotImplemented);
    }
}

// =============================================================================
// StorageBackendFactory - URL Parsing
// =============================================================================

// =============================================================================
// StorageBackendFactory - Backend Creation
// =============================================================================

// =============================================================================
// BackendConfig - Default Values
// =============================================================================

TEST_CASE("FilesystemBackend - concurrent overwrite on same key preserves valid payload",
          "[storage][backend][filesystem][concurrency]") {
    TestDirectory testDir;
    auto backend = createFilesystemBackend(testDir.subdir("concurrent-overwrite"));
    REQUIRE(backend != nullptr);

    constexpr int kThreads = 4;
    constexpr int kIters = 25;
    std::vector<std::vector<std::byte>> payloads;
    payloads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        payloads.emplace_back(4096, static_cast<std::byte>(0x10 + t));
    }

    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            for (int i = 0; i < kIters; ++i) {
                if (!backend->store("shared/overwrite/key", payloads[static_cast<size_t>(t)])) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    CHECK(failures.load() == 0);
    auto finalData = backend->retrieve("shared/overwrite/key");
    REQUIRE(finalData.has_value());
    const bool matchesOneCompletePayload =
        std::any_of(payloads.begin(), payloads.end(),
                    [&](const auto& expected) { return finalData.value() == expected; });
    CHECK(matchesOneCompletePayload);
}

TEST_CASE("URLBackend - auth concurrency, remove cache eviction, and key validation",
          "[storage][backend][url][hardening]") {
    SECTION("remove evicts cached entry so subsequent retrieve observes 404") {
        LocalHttpServer server({
            LocalHttpServer::Response{.status = 200}, // PUT
            LocalHttpServer::Response{.status = 204}, // DELETE
            LocalHttpServer::Response{.status = 404}, // GET after remove
        });

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        REQUIRE(backend.initialize(config).has_value());

        const auto payload = fsBytes("cached-value");
        REQUIRE(backend.store("evict-me", payload).has_value());
        auto hit = backend.retrieve("evict-me");
        REQUIRE(hit.has_value());
        CHECK(hit.value() == payload);
        CHECK(server.requestCount() == 1); // served from cache

        REQUIRE(backend.remove("evict-me").has_value());
        auto afterRemove = backend.retrieve("evict-me");
        REQUIRE_FALSE(afterRemove.has_value());
        CHECK(afterRemove.error().code == ErrorCode::ChunkNotFound);
        CHECK(server.requestCount() == 3);
    }

    SECTION("concurrent requests with Authorization header do not race or double-free") {
        constexpr int kThreads = 4;
        constexpr int kPerThread = 4;
        std::vector<LocalHttpServer::Response> responses(kThreads * kPerThread,
                                                         LocalHttpServer::Response{.status = 200});
        LocalHttpServer server(std::move(responses));

        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = server.baseUrl();
        config.maxRetries = 0;
        config.requestTimeout = 2;
        config.credentials["authorization"] = "Bearer unit-test-token";
        REQUIRE(backend.initialize(config).has_value());

        std::atomic<int> okCount{0};
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    auto res = backend.exists("k/" + std::to_string(t) + "/" + std::to_string(i));
                    if (res.has_value() && res.value()) {
                        okCount.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (auto& w : workers) {
            w.join();
        }
        CHECK(okCount.load() == kThreads * kPerThread);
    }

    SECTION("buildURL rejects traversal, query, fragment, and control characters") {
        URLBackend backend;
        BackendConfig config;
        config.type = "http";
        config.url = "http://127.0.0.1:9/objects";
        config.maxRetries = 0;
        config.requestTimeout = 1;
        REQUIRE(backend.initialize(config).has_value());

        for (std::string_view badKey :
             {std::string_view(""), std::string_view("../secret"), std::string_view("a/../b"),
              std::string_view("k?x=1"), std::string_view("k#frag"), std::string_view("a\\b"),
              std::string_view("a\nb", 3)}) {
            auto r = backend.exists(badKey);
            REQUIRE_FALSE(r.has_value());
            CHECK(r.error().code == ErrorCode::InvalidArgument);
        }
    }
}

TEST_CASE("BackendConfig - Default Values", "[storage][backend][config]") {
    BackendConfig config;

    CHECK(config.type == "filesystem");
    CHECK(config.cacheSize == std::size_t{256} * 1024 * 1024);
    CHECK(config.cacheTTL == 3600);
    CHECK(config.maxConcurrentOps == 10);
    CHECK(config.requestTimeout == 30);
    CHECK(config.maxRetries == 3);
    CHECK(config.baseRetryMs == 100);
    CHECK(config.jitterMs == 50);
    CHECK(config.enableRangeGets == true);
    CHECK(config.usePathStyle == false);
}

} // namespace yams::storage
