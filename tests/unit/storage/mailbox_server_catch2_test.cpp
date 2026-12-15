// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <nlohmann/json.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <yams/storage/mailbox_server.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <future>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using namespace yams;
using namespace yams::storage;

std::vector<std::byte> bytesOf(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

std::string stringOf(const std::vector<std::byte>& data) {
    return std::string(reinterpret_cast<const char*>(data.data()), data.size());
}

class InMemoryBackend final : public IStorageBackend {
public:
    Result<void> initialize(const BackendConfig& /*config*/) override { return {}; }

    Result<void> store(std::string_view key, std::span<const std::byte> data) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_[std::string(key)] = std::vector<std::byte>(data.begin(), data.end());
        return {};
    }

    Result<std::vector<std::byte>> retrieve(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = store_.find(std::string(key));
        if (it == store_.end()) {
            return Error{ErrorCode::NotFound, "object not found"};
        }
        return it->second;
    }

    Result<bool> exists(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return store_.find(std::string(key)) != store_.end();
    }

    Result<void> remove(std::string_view key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = store_.find(std::string(key));
        if (it == store_.end()) {
            return Error{ErrorCode::NotFound, "object not found"};
        }
        store_.erase(it);
        return {};
    }

    Result<std::vector<std::string>> list(std::string_view prefix) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<std::string> keys;
        for (const auto& [k, _] : store_) {
            if (k.starts_with(prefix)) {
                keys.push_back(k);
            }
        }
        return keys;
    }

    Result<StorageStats> getStats() const override { return StorageStats{}; }

    std::future<Result<void>> storeAsync(std::string_view key,
                                         std::span<const std::byte> data) override {
        std::promise<Result<void>> p;
        p.set_value(store(key, data));
        return p.get_future();
    }

    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view key) const override {
        std::promise<Result<std::vector<std::byte>>> p;
        p.set_value(retrieve(key));
        return p.get_future();
    }

    std::string getType() const override { return "memory"; }
    bool isRemote() const override { return false; }
    Result<void> flush() override { return {}; }

private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<std::byte>> store_;
};

MailboxConfig makeDefaultConfig(std::string mailboxId, std::string_view readTok,
                                std::string_view writeTok, std::string_view ownerTok,
                                std::uint64_t quotaBytes = std::uint64_t{1024} * 1024) {
    MailboxConfig cfg;
    cfg.mailboxId = std::move(mailboxId);
    cfg.readTokenSha256Hex = MailboxService::hashToken(readTok);
    cfg.writeTokenSha256Hex = MailboxService::hashToken(writeTok);
    cfg.ownerTokenSha256Hex = MailboxService::hashToken(ownerTok);
    cfg.maxQuotaBytes = quotaBytes;
    return cfg;
}

MailboxHttpRequest makeReq(std::string method, std::string target,
                           std::optional<std::string> bearerToken = std::nullopt,
                           std::vector<std::byte> body = {}) {
    MailboxHttpRequest req;
    req.method = std::move(method);
    req.target = std::move(target);
    if (bearerToken) {
        req.headers["Authorization"] = "Bearer " + *bearerToken;
    }
    req.body = std::move(body);
    return req;
}

struct RawHttpReply {
    int statusCode{0};
    std::unordered_map<std::string, std::string> headers;
    std::string body;
};

RawHttpReply sendLoopbackHttpRequest(std::uint16_t port, const std::string& method,
                                     const std::string& target,
                                     const std::vector<std::pair<std::string, std::string>>& hdrs,
                                     const std::string& body = {}) {
    using tcp = boost::asio::ip::tcp;
    boost::asio::io_context ioc;
    tcp::socket socket(ioc);
    socket.connect(tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), port));

    std::ostringstream req;
    req << method << ' ' << target << " HTTP/1.1\r\n";
    req << "Host: 127.0.0.1:" << port << "\r\n";
    for (const auto& [k, v] : hdrs) {
        req << k << ": " << v << "\r\n";
    }
    if (!body.empty() || method == "PUT" || method == "POST") {
        req << "Content-Length: " << body.size() << "\r\n";
    }
    req << "Connection: close\r\n\r\n";
    req << body;

    const std::string rawReq = req.str();
    boost::asio::write(socket, boost::asio::buffer(rawReq));

    std::string rawResp;
    boost::system::error_code ec;
    std::array<char, 4096> buf{};
    for (;;) {
        const std::size_t n = socket.read_some(boost::asio::buffer(buf), ec);
        if (n > 0) {
            rawResp.append(buf.data(), n);
        }
        if (ec == boost::asio::error::eof) {
            break;
        }
        REQUIRE(!ec);
    }

    const auto hdrEnd = rawResp.find("\r\n\r\n");
    REQUIRE(hdrEnd != std::string::npos);

    RawHttpReply reply;
    const std::string headerPart = rawResp.substr(0, hdrEnd);
    reply.body = rawResp.substr(hdrEnd + 4);

    std::istringstream iss(headerPart);
    std::string statusLine;
    REQUIRE(std::getline(iss, statusLine));
    if (!statusLine.empty() && statusLine.back() == '\r') {
        statusLine.pop_back();
    }
    const auto sp1 = statusLine.find(' ');
    REQUIRE(sp1 != std::string::npos);
    const auto sp2 = statusLine.find(' ', sp1 + 1);
    REQUIRE(sp2 != std::string::npos);
    reply.statusCode = std::stoi(statusLine.substr(sp1 + 1, sp2 - sp1 - 1));

    std::string line;
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        const auto colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        std::string key = line.substr(0, colon);
        std::transform(key.begin(), key.end(), key.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        std::string val = line.substr(colon + 1);
        while (!val.empty() && val.front() == ' ') {
            val.erase(val.begin());
        }
        reply.headers[std::move(key)] = std::move(val);
    }
    return reply;
}

} // namespace

TEST_CASE("MailboxService hides mailbox existence on missing or wrong tokens",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(
        service.registerMailbox(makeDefaultConfig("mbox-1", "read-tok", "write-tok", "owner-tok"))
            .has_value());

    // Missing token on existing mailbox -> 404
    auto missing = service.handleRequest(makeReq("GET", "/mbox-1/head"));
    CHECK(missing.statusCode == 404);

    // Wrong token on existing mailbox -> 404
    auto wrong = service.handleRequest(makeReq("GET", "/mbox-1/head", "wrong-tok"));
    CHECK(wrong.statusCode == 404);

    // Valid token for wrong mailbox -> 404
    auto unknownMbox = service.handleRequest(makeReq("GET", "/mbox-missing/head", "owner-tok"));
    CHECK(unknownMbox.statusCode == 404);

    // Same 404 behavior on PUT / DELETE with wrong token (never reveals existence)
    CHECK(
        service.handleRequest(makeReq("PUT", "/mbox-1/head", "bad-tok", bytesOf("x"))).statusCode ==
        404);
    CHECK(service.handleRequest(makeReq("DELETE", "/mbox-1/head", "bad-tok")).statusCode == 404);
}

TEST_CASE("MailboxService enforces reader role and paginated listing", "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-r", "r-tok", "w-tok", "o-tok"))
                .has_value());

    // Seed objects via writer token
    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-r/head", "w-tok", bytesOf("head-v1")))
                .statusCode == 200);
    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-r/index/001", "w-tok", bytesOf("seg1")))
                .statusCode == 200);
    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-r/index/002", "w-tok", bytesOf("seg2")))
                .statusCode == 200);
    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-r/index/003", "w-tok", bytesOf("seg3")))
                .statusCode == 200);
    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-r/blob/abc", "w-tok", bytesOf("blob-data")))
                .statusCode == 200);

    // Reader can GET and HEAD
    auto getHead = service.handleRequest(makeReq("GET", "/mbox-r/head", "r-tok"));
    CHECK(getHead.statusCode == 200);
    CHECK(stringOf(getHead.body) == "head-v1");
    CHECK(getHead.headers.contains("ETag"));

    auto headResp = service.handleRequest(makeReq("HEAD", "/mbox-r/head", "r-tok"));
    CHECK(headResp.statusCode == 200);
    CHECK(headResp.body.empty());
    CHECK(headResp.headers["ETag"] == getHead.headers["ETag"]);
    CHECK(headResp.headers["Content-Length"] == "7");

    // Reader can list with pagination + prefix
    auto page1 = service.handleRequest(
        makeReq("GET", "/mbox-r?list-type=2&prefix=index/&max-keys=2", "r-tok"));
    REQUIRE(page1.statusCode == 200);
    auto j1 = nlohmann::json::parse(stringOf(page1.body));
    CHECK(j1["isTruncated"] == true);
    CHECK(j1["keys"] == nlohmann::json::array({"index/001", "index/002"}));
    REQUIRE(j1.contains("nextContinuationToken"));

    const std::string token1 = j1["nextContinuationToken"].get<std::string>();
    auto page2 = service.handleRequest(
        makeReq("GET", "/mbox-r?list-type=2&prefix=index/&max-keys=2&continuation-token=" + token1,
                "r-tok"));
    REQUIRE(page2.statusCode == 200);
    auto j2 = nlohmann::json::parse(stringOf(page2.body));
    CHECK(j2["isTruncated"] == false);
    CHECK(j2["keys"] == nlohmann::json::array({"index/003"}));
    CHECK_FALSE(j2.contains("nextContinuationToken"));

    // Reader cannot PUT, DELETE, or rotate
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-r/head", "r-tok", bytesOf("x"))).statusCode ==
          403);
    CHECK(service.handleRequest(makeReq("DELETE", "/mbox-r/head", "r-tok")).statusCode == 403);
    CHECK(service.handleRequest(makeReq("POST", "/mbox-r/_rotate", "r-tok", bytesOf("{}")))
              .statusCode == 403);
}

TEST_CASE("MailboxService enforces writer append-only immutability and control-key rewrites",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-w", "r-tok", "w-tok", "o-tok"))
                .has_value());

    // Immutable PUT succeeds once, then 409 Conflict on overwrite
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/index/seg-1", "w-tok", bytesOf("v1")))
              .statusCode == 200);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/index/seg-1", "w-tok", bytesOf("v2")))
              .statusCode == 409);

    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/blob/sha-1", "w-tok", bytesOf("b1")))
              .statusCode == 200);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/blob/sha-1", "w-tok", bytesOf("b2")))
              .statusCode == 409);

    // Original immutable content is preserved
    auto got = service.handleRequest(makeReq("GET", "/mbox-w/index/seg-1", "r-tok"));
    CHECK(got.statusCode == 200);
    CHECK(stringOf(got.body) == "v1");

    // Allowlisted control keys can be rewritten freely
    CHECK(
        service.handleRequest(makeReq("PUT", "/mbox-w/head", "w-tok", bytesOf("h1"))).statusCode ==
        200);
    CHECK(
        service.handleRequest(makeReq("PUT", "/mbox-w/head", "w-tok", bytesOf("h2"))).statusCode ==
        200);
    CHECK(stringOf(service.handleRequest(makeReq("GET", "/mbox-w/head", "r-tok")).body) == "h2");

    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/checkpoint/peer-a", "w-tok", bytesOf("c1")))
              .statusCode == 200);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/checkpoint/peer-a", "w-tok", bytesOf("c2")))
              .statusCode == 200);
    CHECK(stringOf(
              service.handleRequest(makeReq("GET", "/mbox-w/checkpoint/peer-a", "r-tok")).body) ==
          "c2");

    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/ack/peer-a", "w-tok", bytesOf("a1")))
              .statusCode == 200);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-w/ack/peer-a", "w-tok", bytesOf("a2")))
              .statusCode == 200);

    // Writer cannot DELETE or rotate
    CHECK(service.handleRequest(makeReq("DELETE", "/mbox-w/head", "w-tok")).statusCode == 403);
    CHECK(service.handleRequest(makeReq("POST", "/mbox-w/_rotate", "w-tok", bytesOf("{}")))
              .statusCode == 403);
}

TEST_CASE("MailboxService supports ETag and If-None-Match 304 Not Modified", "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-e", "r-tok", "w-tok", "o-tok"))
                .has_value());

    auto put1 = service.handleRequest(makeReq("PUT", "/mbox-e/head", "w-tok", bytesOf("epoch-1")));
    REQUIRE(put1.statusCode == 200);
    const std::string etag1 = put1.headers["ETag"];
    REQUIRE(!etag1.empty());

    // GET with matching If-None-Match -> 304 empty body
    auto getReq = makeReq("GET", "/mbox-e/head", "r-tok");
    getReq.headers["If-None-Match"] = etag1;
    auto get304 = service.handleRequest(getReq);
    CHECK(get304.statusCode == 304);
    CHECK(get304.body.empty());
    CHECK(get304.headers["ETag"] == etag1);

    // HEAD with matching If-None-Match -> 304 empty body
    auto headReq = makeReq("HEAD", "/mbox-e/head", "r-tok");
    headReq.headers["If-None-Match"] = etag1;
    auto head304 = service.handleRequest(headReq);
    CHECK(head304.statusCode == 304);
    CHECK(head304.body.empty());
    CHECK(head304.headers["ETag"] == etag1);

    // Update head -> old ETag now returns 200 OK with new ETag and body
    auto put2 = service.handleRequest(makeReq("PUT", "/mbox-e/head", "w-tok", bytesOf("epoch-2")));
    REQUIRE(put2.statusCode == 200);
    const std::string etag2 = put2.headers["ETag"];
    CHECK(etag2 != etag1);

    auto get200 = service.handleRequest(getReq);
    CHECK(get200.statusCode == 200);
    CHECK(stringOf(get200.body) == "epoch-2");
    CHECK(get200.headers["ETag"] == etag2);
}

TEST_CASE("MailboxService enforces byte quota cap and reclaims space on owner DELETE",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-q", "r-tok", "w-tok", "o-tok", 16))
                .has_value());

    // Write 10 bytes -> fits in 16-byte quota
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-q/blob/a", "w-tok", bytesOf("0123456789")))
              .statusCode == 200);
    auto stats1 = service.getQuotaStats("mbox-q");
    REQUIRE(stats1.has_value());
    CHECK(stats1.value().usedBytes == 10);

    // Write 7 bytes -> 17 > 16 -> 507 Insufficient Storage, never stored
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-q/blob/b", "w-tok", bytesOf("1234567")))
              .statusCode == 507);
    CHECK(service.handleRequest(makeReq("GET", "/mbox-q/blob/b", "r-tok")).statusCode == 404);
    CHECK_FALSE(backend->exists("mbox-q/blob/b").value());

    // Owner DELETE frees 10 bytes
    CHECK(service.handleRequest(makeReq("DELETE", "/mbox-q/blob/a", "o-tok")).statusCode == 204);
    auto stats2 = service.getQuotaStats("mbox-q");
    REQUIRE(stats2.has_value());
    CHECK(stats2.value().usedBytes == 0);

    // Previously rejected 7-byte PUT now succeeds
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-q/blob/b", "w-tok", bytesOf("1234567")))
              .statusCode == 200);
    CHECK(service.getQuotaStats("mbox-q").value().usedBytes == 7);
}

TEST_CASE("MailboxService owner token rotation invalidates old read/write tokens",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(
        service.registerMailbox(makeDefaultConfig("mbox-rot", "read-old", "write-old", "owner-tok"))
            .has_value());

    REQUIRE(service.handleRequest(makeReq("PUT", "/mbox-rot/head", "write-old", bytesOf("v1")))
                .statusCode == 200);
    REQUIRE(service.handleRequest(makeReq("GET", "/mbox-rot/head", "read-old")).statusCode == 200);

    // Rotate read and write token hashes
    const nlohmann::json rotateBody = {
        {"readTokenSha256", MailboxService::hashToken("read-new")},
        {"writeTokenSha256", MailboxService::hashToken("write-new")},
    };
    auto rotResp = service.handleRequest(
        makeReq("POST", "/mbox-rot/_rotate", "owner-tok", bytesOf(rotateBody.dump())));
    REQUIRE(rotResp.statusCode == 200);

    // Old tokens immediately return 404
    CHECK(service.handleRequest(makeReq("GET", "/mbox-rot/head", "read-old")).statusCode == 404);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-rot/head", "write-old", bytesOf("v2")))
              .statusCode == 404);

    // New tokens immediately work
    CHECK(service.handleRequest(makeReq("GET", "/mbox-rot/head", "read-new")).statusCode == 200);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-rot/head", "write-new", bytesOf("v2")))
              .statusCode == 200);
}

TEST_CASE("MailboxService rejects path traversal, leading slashes, NUL bytes, and oversized keys",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-sec", "r-tok", "w-tok", "o-tok"))
                .has_value());

    CHECK(service.handleRequest(makeReq("GET", "/mbox-sec/../secret", "r-tok")).statusCode == 400);
    CHECK(service.handleRequest(makeReq("GET", "/mbox-sec/index/../secret", "r-tok")).statusCode ==
          400);
    CHECK(service.handleRequest(makeReq("GET", "/mbox-sec/%2e%2e/secret", "r-tok")).statusCode ==
          400);
    CHECK(service.handleRequest(makeReq("GET", "/mbox-sec//head", "r-tok")).statusCode == 400);

    // Raw NUL byte in target and percent-encoded NUL byte
    std::string nulTarget = "/mbox-sec/index/a";
    nulTarget.push_back('\0');
    nulTarget.append("b");
    CHECK(service.handleRequest(makeReq("GET", nulTarget, "r-tok")).statusCode == 400);
    CHECK(service.handleRequest(makeReq("GET", "/mbox-sec/index/a%00b", "r-tok")).statusCode ==
          400);

    // Key > 1024 bytes -> 400
    const std::string longKey = "index/" + std::string(1025, 'a');
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-sec/" + longKey, "w-tok", bytesOf("x")))
              .statusCode == 400);
}

TEST_CASE("MailboxHttpServer loopback HTTP/1.1 PUT/HEAD/GET/304 round-trip",
          "[storage][mailbox][network]") {
    const auto tmpDir = std::filesystem::temp_directory_path() / "yams_mailbox_http_loopback_test";
    std::error_code ec;
    std::filesystem::remove_all(tmpDir, ec);
    std::filesystem::create_directories(tmpDir);

    auto fsBackend = std::make_shared<FilesystemBackend>();
    BackendConfig cfg;
    cfg.type = "filesystem";
    cfg.localPath = tmpDir;
    REQUIRE(fsBackend->initialize(cfg).has_value());

    auto service = std::make_shared<MailboxService>(fsBackend);
    REQUIRE(service->registerMailbox(makeDefaultConfig("loop-mbox", "r-tok", "w-tok", "o-tok"))
                .has_value());

    MailboxHttpServerConfig serverCfg;
    serverCfg.bindAddress = "127.0.0.1";
    serverCfg.port = 0; // Ephemeral port
    MailboxHttpServer server(service, serverCfg);
    REQUIRE(server.start().has_value());
    REQUIRE(server.isRunning());
    REQUIRE(server.port() != 0);

    const std::uint16_t port = server.port();

    // PUT /loop-mbox/head over real TCP HTTP/1.1
    auto putReply = sendLoopbackHttpRequest(port, "PUT", "/loop-mbox/head",
                                            {{"Authorization", "Bearer w-tok"}}, "head-payload-1");
    REQUIRE(putReply.statusCode == 200);
    const std::string etag = putReply.headers["etag"];
    REQUIRE(!etag.empty());

    // HEAD /loop-mbox/head
    auto headReply = sendLoopbackHttpRequest(port, "HEAD", "/loop-mbox/head",
                                             {{"Authorization", "Bearer r-tok"}});
    CHECK(headReply.statusCode == 200);
    CHECK(headReply.body.empty());
    CHECK(headReply.headers["etag"] == etag);
    CHECK(headReply.headers["content-length"] == "14");

    // GET /loop-mbox/head
    auto getReply = sendLoopbackHttpRequest(port, "GET", "/loop-mbox/head",
                                            {{"Authorization", "Bearer r-tok"}});
    CHECK(getReply.statusCode == 200);
    CHECK(getReply.body == "head-payload-1");
    CHECK(getReply.headers["etag"] == etag);

    // GET /loop-mbox/head with matching If-None-Match -> 304 Not Modified
    auto get304 =
        sendLoopbackHttpRequest(port, "GET", "/loop-mbox/head",
                                {{"Authorization", "Bearer r-tok"}, {"If-None-Match", etag}});
    CHECK(get304.statusCode == 304);
    CHECK(get304.body.empty());
    CHECK(get304.headers["etag"] == etag);

    // HEAD /loop-mbox/head with matching If-None-Match -> 304 Not Modified
    auto head304 =
        sendLoopbackHttpRequest(port, "HEAD", "/loop-mbox/head",
                                {{"Authorization", "Bearer r-tok"}, {"If-None-Match", etag}});
    CHECK(head304.statusCode == 304);
    CHECK(head304.body.empty());

    server.stop();
    CHECK_FALSE(server.isRunning());

    std::filesystem::remove_all(tmpDir, ec);
}

TEST_CASE("MailboxService rejects duplicate capability token hashes on registration and rotation",
          "[storage][mailbox]") {
    auto backend = std::make_shared<InMemoryBackend>();
    MailboxService service(backend);

    // Registration rejects owner == writer, owner == reader, writer == reader.
    auto dupOW = service.registerMailbox(makeDefaultConfig("dup-ow", "r-tok", "same", "same"));
    REQUIRE_FALSE(dupOW.has_value());
    CHECK(dupOW.error().code == ErrorCode::InvalidArgument);

    auto dupOR = service.registerMailbox(makeDefaultConfig("dup-or", "same", "w-tok", "same"));
    REQUIRE_FALSE(dupOR.has_value());
    CHECK(dupOR.error().code == ErrorCode::InvalidArgument);

    auto dupWR = service.registerMailbox(makeDefaultConfig("dup-wr", "same", "same", "o-tok"));
    REQUIRE_FALSE(dupWR.has_value());
    CHECK(dupWR.error().code == ErrorCode::InvalidArgument);

    // Register with distinct tokens, then verify rotation also rejects collisions.
    REQUIRE(service.registerMailbox(makeDefaultConfig("mbox-dup", "r-tok", "w-tok", "o-tok"))
                .has_value());

    const nlohmann::json collideOwner = {
        {"readTokenSha256", MailboxService::hashToken("o-tok")},
    };
    auto r1 = service.handleRequest(
        makeReq("POST", "/mbox-dup/_rotate", "o-tok", bytesOf(collideOwner.dump())));
    CHECK(r1.statusCode == 400);

    const nlohmann::json collideWriter = {
        {"readTokenSha256", MailboxService::hashToken("w-tok")},
    };
    auto r2 = service.handleRequest(
        makeReq("POST", "/mbox-dup/_rotate", "o-tok", bytesOf(collideWriter.dump())));
    CHECK(r2.statusCode == 400);

    const nlohmann::json collideBatch = {
        {"readTokenSha256", MailboxService::hashToken("new-same")},
        {"writeTokenSha256", MailboxService::hashToken("new-same")},
    };
    auto r3 = service.handleRequest(
        makeReq("POST", "/mbox-dup/_rotate", "o-tok", bytesOf(collideBatch.dump())));
    CHECK(r3.statusCode == 400);

    // Original tokens remain valid and role-separated after failed rotations.
    CHECK(
        service.handleRequest(makeReq("PUT", "/mbox-dup/head", "r-tok", bytesOf("x"))).statusCode ==
        403);
    CHECK(service.handleRequest(makeReq("PUT", "/mbox-dup/head", "w-tok", bytesOf("ok")))
              .statusCode == 200);
}

TEST_CASE("MailboxHttpServer rejects Transfer-Encoding chunked, oversized headers, and restarts",
          "[storage][mailbox][network]") {
    auto backend = std::make_shared<InMemoryBackend>();
    auto service = std::make_shared<MailboxService>(backend);
    REQUIRE(service->registerMailbox(makeDefaultConfig("mbox-http", "r-tok", "w-tok", "o-tok"))
                .has_value());

    MailboxHttpServerConfig serverCfg;
    serverCfg.bindAddress = "127.0.0.1";
    serverCfg.port = 0;
    serverCfg.maxHeaderBytes = 256;
    MailboxHttpServer server(service, serverCfg);
    REQUIRE(server.start().has_value());
    REQUIRE(server.isRunning());

    auto sendRaw = [](std::uint16_t port, const std::string& rawRequest) {
        using tcp = boost::asio::ip::tcp;
        boost::asio::io_context ioc;
        tcp::socket socket(ioc);
        socket.connect(tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), port));
        boost::system::error_code writeEc;
        boost::asio::write(socket, boost::asio::buffer(rawRequest), writeEc);

        std::string rawResp;
        boost::system::error_code readEc;
        std::array<char, 4096> buf{};
        for (;;) {
            const std::size_t n = socket.read_some(boost::asio::buffer(buf), readEc);
            if (n > 0) {
                rawResp.append(buf.data(), n);
            }
            if (readEc == boost::asio::error::eof || readEc) {
                break;
            }
        }
        return rawResp;
    };

    const std::uint16_t port1 = server.port();
    REQUIRE(port1 != 0);

    // 1. Transfer-Encoding: chunked is rejected with 501 Not Implemented and stores nothing.
    const std::string chunkedReq = "PUT /mbox-http/head HTTP/1.1\r\n"
                                   "Host: 127.0.0.1\r\n"
                                   "Authorization: Bearer w-tok\r\n"
                                   "Transfer-Encoding: chunked\r\n"
                                   "\r\n"
                                   "4\r\ndata\r\n0\r\n\r\n";
    const std::string chunkedResp = sendRaw(port1, chunkedReq);
    CHECK(chunkedResp.starts_with("HTTP/1.1 501 "));
    CHECK_FALSE(backend->exists("mbox-http/head").value());

    // 2. Oversized header without CRLFCRLF is bounded and rejected with 431.
    const std::string oversizedHdr =
        "GET /mbox-http/head HTTP/1.1\r\nX-Pad: " + std::string(512, 'A');
    const std::string hdrResp = sendRaw(port1, oversizedHdr);
    CHECK(hdrResp.starts_with("HTTP/1.1 431 "));

    // 3. Deterministic stop() -> start() restart succeeds and serves requests.
    server.stop();
    CHECK_FALSE(server.isRunning());

    REQUIRE(server.start().has_value());
    REQUIRE(server.isRunning());
    const std::uint16_t port2 = server.port();
    REQUIRE(port2 != 0);

    auto putReply = sendLoopbackHttpRequest(port2, "PUT", "/mbox-http/head",
                                            {{"Authorization", "Bearer w-tok"}}, "after-restart");
    CHECK(putReply.statusCode == 200);
    auto getReply = sendLoopbackHttpRequest(port2, "GET", "/mbox-http/head",
                                            {{"Authorization", "Bearer r-tok"}});
    CHECK(getReply.statusCode == 200);
    CHECK(getReply.body == "after-restart");

    server.stop();
    CHECK_FALSE(server.isRunning());
}

TEST_CASE("MailboxHttpServer rejects unauthenticated large Content-Length pre-body and duplicate "
          "Content-Length headers",
          "[storage][mailbox][network][security]") {
    auto backend = std::make_shared<InMemoryBackend>();
    auto service = std::make_shared<MailboxService>(backend);
    REQUIRE(service->registerMailbox(makeDefaultConfig("mbox-sec", "r-tok", "w-tok", "o-tok"))
                .has_value());

    MailboxHttpServerConfig serverCfg;
    serverCfg.bindAddress = "127.0.0.1";
    serverCfg.port = 0;
    MailboxHttpServer server(service, serverCfg);
    REQUIRE(server.start().has_value());

    auto sendHeadersOnlyAndRead = [](std::uint16_t port, const std::string& rawHeaders) {
        using tcp = boost::asio::ip::tcp;
        boost::asio::io_context ioc;
        tcp::socket socket(ioc);
        socket.connect(tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), port));
        boost::system::error_code writeEc;
        boost::asio::write(socket, boost::asio::buffer(rawHeaders), writeEc);

        std::string rawResp;
        boost::system::error_code readEc;
        std::array<char, 4096> buf{};
        for (;;) {
            const std::size_t n = socket.read_some(boost::asio::buffer(buf), readEc);
            if (n > 0) {
                rawResp.append(buf.data(), n);
            }
            if (readEc == boost::asio::error::eof || readEc) {
                break;
            }
        }
        return rawResp;
    };

    const std::uint16_t port = server.port();
    REQUIRE(port != 0);

    // 1. Unauthenticated client declaring a 10 MiB body without sending any body bytes
    //    must be rejected immediately with 404 before body allocation/read.
    const std::string unauthLargeReq = "PUT /mbox-sec/head HTTP/1.1\r\n"
                                       "Host: 127.0.0.1\r\n"
                                       "Authorization: Bearer wrong-token\r\n"
                                       "Content-Length: 10485760\r\n"
                                       "\r\n";
    const std::string unauthResp = sendHeadersOnlyAndRead(port, unauthLargeReq);
    CHECK(unauthResp.starts_with("HTTP/1.1 404 "));
    CHECK_FALSE(backend->exists("mbox-sec/head").value());

    // 2. Duplicate Content-Length headers must be rejected with 400 Bad Request.
    const std::string dupClReq = "PUT /mbox-sec/head HTTP/1.1\r\n"
                                 "Host: 127.0.0.1\r\n"
                                 "Authorization: Bearer w-tok\r\n"
                                 "Content-Length: 4\r\n"
                                 "Content-Length: 4\r\n"
                                 "\r\n"
                                 "test";
    const std::string dupClResp = sendHeadersOnlyAndRead(port, dupClReq);
    CHECK(dupClResp.starts_with("HTTP/1.1 400 "));
    CHECK(dupClResp.find("duplicate_content_length") != std::string::npos);
    CHECK_FALSE(backend->exists("mbox-sec/head").value());

    server.stop();
    CHECK_FALSE(server.isRunning());
}

TEST_CASE("MailboxHttpServer clean teardown with in-flight connection",
          "[storage][mailbox][network][hardening]") {
    auto backend = std::make_shared<InMemoryBackend>();
    auto service = std::make_shared<MailboxService>(backend);
    REQUIRE(service->registerMailbox(makeDefaultConfig("mbox-td", "r-tok", "w-tok", "o-tok"))
                .has_value());

    using tcp = boost::asio::ip::tcp;
    boost::asio::io_context clientIoc;
    tcp::socket slowClient(clientIoc);

    {
        MailboxHttpServerConfig serverCfg;
        serverCfg.bindAddress = "127.0.0.1";
        serverCfg.port = 0;
        serverCfg.connectionTimeoutSeconds = 30;
        MailboxHttpServer server(service, serverCfg);
        REQUIRE(server.start().has_value());

        slowClient.connect(
            tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), server.port()));
        const std::string partialHeaders = "GET /mbox-td/head HTTP/1.1\r\nHost: 127.0.0.1\r\n";
        boost::system::error_code writeEc;
        boost::asio::write(slowClient, boost::asio::buffer(partialHeaders), writeEc);
        REQUIRE_FALSE(writeEc);

        // Wait deterministically until the server's accept callback has created and armed the
        // Connection (observable via activeConnections()), then destroy MailboxHttpServer directly
        // while Connection is still owned by ioContext_.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (server.activeConnections() == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        REQUIRE(server.activeConnections() >= 1);
    }

    boost::system::error_code closeEc;
    [[maybe_unused]] const auto ignoredCloseEc = slowClient.close(closeEc);
    SUCCEED("MailboxHttpServer destroyed cleanly with active connection");
}
