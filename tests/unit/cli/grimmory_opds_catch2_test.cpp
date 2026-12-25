#include <catch2/catch_test_macros.hpp>

#include <yams/cli/grimmory_opds.h>
#include <yams/config/config_helpers.h>

#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace {

using namespace yams::cli;
using namespace yams::downloader;

class MockHttpAdapter final : public IHttpAdapter {
public:
    struct RecordedRequest {
        std::string url;
        std::vector<Header> headers;
        TlsConfig tls;
        std::chrono::milliseconds timeout{0};
    };

    std::map<std::string, std::string> responses;
    std::map<std::string, Error> errors;
    mutable std::vector<RecordedRequest> recorded;

    Expected<void> probe(std::string_view, const std::vector<Header>&, bool&,
                         std::optional<std::uint64_t>&, std::optional<std::string>&,
                         std::optional<std::string>&, std::optional<std::string>&,
                         std::optional<std::string>&, const TlsConfig&,
                         const std::optional<std::string>&, bool,
                         std::chrono::milliseconds) override {
        return {};
    }

    Expected<void> fetchRange(std::string_view url, const std::vector<Header>& headers,
                              std::uint64_t, std::uint64_t, const TlsConfig& tls,
                              const std::optional<std::string>&, std::chrono::milliseconds timeout,
                              const std::function<Expected<void>(std::span<const std::byte>)>& sink,
                              const ShouldCancel&, const ProgressCallback&) override {
        const std::string urlStr(url);
        recorded.push_back(RecordedRequest{urlStr, headers, tls, timeout});
        if (auto errIt = errors.find(urlStr); errIt != errors.end()) {
            return errIt->second;
        }
        auto it = responses.find(urlStr);
        if (it == responses.end()) {
            return Error{ErrorCode::ServerError, "404 Not Found: " + urlStr};
        }
        const auto& body = it->second;
        return sink(std::span<const std::byte>(reinterpret_cast<const std::byte*>(body.data()),
                                               body.size()));
    }
};

std::string findHeader(const std::vector<Header>& headers, std::string_view name) {
    for (const auto& h : headers) {
        if (h.name == name) {
            return h.value;
        }
    }
    return {};
}

} // namespace

TEST_CASE("parseGrimmoryConfigToml parses multiple instances and resolves defaults",
          "[cli][grimmory][config]") {
    constexpr std::string_view kToml = R"(
[core]
data_dir = "/tmp/yams"

[grimmory]
default_instance = "home"

[grimmory.instances.home]
base_url = "https://grimmory.tailnet.ts.net/"
username = "opds-reader"
password_env = "YAMS_TEST_GRIMMORY_PWD"
tags = ["books", "ebooks"]
timeout_ms = 15000
max_bytes = 1048576

[grimmory.instances.lab]
base_url = "http://127.0.0.1:6060"
username = "lab-user"
password = "dev-password"
)";

    auto regRes = parseGrimmoryConfigToml(kToml);
    REQUIRE(regRes.has_value());
    const auto& reg = regRes.value();
    CHECK(reg.defaultInstance == "home");
    REQUIRE(reg.instances.size() == 2);

    auto defRes = reg.resolveInstance();
    REQUIRE(defRes.has_value());
    CHECK(defRes.value().name == "home");
    CHECK(defRes.value().baseUrl == "https://grimmory.tailnet.ts.net");
    CHECK(defRes.value().username == "opds-reader");
    CHECK(defRes.value().timeoutMs == 15000);
    CHECK(defRes.value().maxBytes == 1048576);
    CHECK(defRes.value().tags == std::vector<std::string>{"books", "ebooks"});

    auto labRes = reg.resolveInstance("lab");
    REQUIRE(labRes.has_value());
    CHECK(labRes.value().baseUrl == "http://127.0.0.1:6060");

    auto missingRes = reg.resolveInstance("nonexistent");
    CHECK_FALSE(missingRes.has_value());
}

TEST_CASE("parseGrimmoryConfigToml rejects invalid base_url scheme", "[cli][grimmory][config]") {
    constexpr std::string_view kBad = R"(
[grimmory.instances.bad]
base_url = "ftp://example.com"
)";
    auto res = parseGrimmoryConfigToml(kBad);
    CHECK_FALSE(res.has_value());
}

TEST_CASE("resolveGrimmoryPassword reads 0600 password_file and fails closed when unset",
          "[cli][grimmory][auth]") {
    const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    const auto dir =
        std::filesystem::temp_directory_path() / ("yams_grimmory_test_" + std::to_string(now));
    std::filesystem::create_directories(dir);
#ifndef _WIN32
    std::filesystem::permissions(dir, std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace);
#endif
    const auto pwdPath = dir / "opds-pass";
    {
        std::ofstream out(pwdPath, std::ios::binary);
        out << "s3cr3t-opds-pass\n";
    }
#ifndef _WIN32
    std::filesystem::permissions(
        pwdPath, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write,
        std::filesystem::perm_options::replace);
#endif

    GrimmoryInstanceConfig inst;
    inst.name = "home";
    inst.passwordFile = pwdPath.string();
    auto res = resolveGrimmoryPassword(inst);
    REQUIRE(res.has_value());
    CHECK(res.value() == "s3cr3t-opds-pass");

    GrimmoryInstanceConfig emptyInst;
    emptyInst.name = "empty";
    CHECK_FALSE(resolveGrimmoryPassword(emptyInst).has_value());

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}

TEST_CASE("parseOpdsAtomFeed parses Grimmory v3.7.0 Atom entries, entities, and links",
          "[cli][grimmory][opds]") {
    constexpr std::string_view kFeed = R"(<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Grimmory OPDS Catalog</title>
  <link rel="next" href="/api/v1/opds/search?q=river&amp;page=1&amp;size=25" type="application/atom+xml"/>
  <entry>
    <id>urn:booklore:book:1</id>
    <title>River &amp; Stone</title>
    <author><name>Ada Lovelace</name></author>
    <author><name>Grace Hopper</name></author>
    <updated>2026-12-20T10:00:00Z</updated>
    <summary>A &lt;synthetic&gt; test EPUB.</summary>
    <category term="systems" label="Systems"/>
    <link rel="http://opds-spec.org/acquisition" href="/api/v1/opds/1/download" type="application/epub+zip"/>
  </entry>
</feed>)";

    auto feedRes = parseOpdsAtomFeed(kFeed, "https://grimmory.example.ts.net/");
    REQUIRE(feedRes.has_value());
    const auto& feed = feedRes.value();
    CHECK(feed.title == "Grimmory OPDS Catalog");
    CHECK(feed.nextHref ==
          "https://grimmory.example.ts.net/api/v1/opds/search?q=river&page=1&size=25");
    REQUIRE(feed.entries.size() == 1);

    const auto& e = feed.entries.front();
    CHECK(e.atomId == "urn:booklore:book:1");
    CHECK(e.bookId == "1");
    CHECK(e.title == "River & Stone");
    CHECK(e.authors == std::vector<std::string>{"Ada Lovelace", "Grace Hopper"});
    CHECK(e.summary == "A <synthetic> test EPUB.");
    CHECK(e.categories == std::vector<std::string>{"Systems"});
    CHECK(e.acquisitionHref == "https://grimmory.example.ts.net/api/v1/opds/1/download");
    CHECK(e.acquisitionType == "application/epub+zip");

    CHECK(buildGrimmoryDocumentName("home", e) == "grimmory/home/1-river-stone.epub");
}

TEST_CASE("GrimmoryOpdsClient sends Basic auth, searches, downloads with SHA-256 and max_bytes cap",
          "[cli][grimmory][client]") {
    auto mock = std::make_shared<MockHttpAdapter>();
    mock->responses["https://grimmory.test/api/v1/healthcheck"] = R"({"status":"ok"})";
    mock->responses["https://grimmory.test/api/v1/opds/search?q=river%20song&page=0&size=10"] =
        R"(<feed><title>Search</title><entry><id>urn:booklore:book:7</id><title>River Song</title><link rel="http://opds-spec.org/acquisition" href="/api/v1/opds/7/download" type="application/epub+zip"/></entry></feed>)";
    mock->responses["https://grimmory.test/api/v1/opds/7/download"] = "EPUB-TEST-PAYLOAD-1234";

    GrimmoryInstanceConfig cfg;
    cfg.name = "home";
    cfg.baseUrl = "https://grimmory.test/";
    cfg.username = "reader";
    cfg.password = "secret";
    cfg.maxBytes = 1024;

    GrimmoryOpdsClient client(cfg, mock);

    auto health = client.healthcheck();
    REQUIRE(health.has_value());
    CHECK(health.value());
    REQUIRE(mock->recorded.size() == 1);
    CHECK(findHeader(mock->recorded[0].headers, "Authorization").empty());

    auto feed = client.search("river song", 0, 10);
    REQUIRE(feed.has_value());
    REQUIRE(feed.value().entries.size() == 1);
    CHECK(feed.value().entries[0].bookId == "7");
    REQUIRE(mock->recorded.size() == 2);
    // base64("reader:secret") == "cmVhZGVyOnNlY3JldA=="
    CHECK(findHeader(mock->recorded[1].headers, "Authorization") == "Basic cmVhZGVyOnNlY3JldA==");

    auto book = client.downloadBook("7", "application/epub+zip");
    REQUIRE(book.has_value());
    CHECK(book.value().bookId == "7");
    CHECK(book.value().bytes == "EPUB-TEST-PAYLOAD-1234");
    CHECK(book.value().sha256Hex.size() == 64);

    // Enforce max_bytes cap
    auto tooBig = client.downloadBook("7", "application/epub+zip", /*maxBytesOverride=*/8);
    CHECK_FALSE(tooBig.has_value());

    // Reject non-numeric book IDs when not a URL
    CHECK_FALSE(client.downloadBook("not-a-number").has_value());
}
