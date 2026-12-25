#pragma once

#include <yams/core/types.h>
#include <yams/downloader/downloader.hpp>

#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace yams::cli {

/// Configuration for a single Grimmory OPDS instance resolved from config.toml.
struct GrimmoryInstanceConfig {
    std::string name;
    std::string baseUrl;
    std::string username;
    std::string passwordFile;
    std::string passwordEnv;
    std::string password; // inline fallback (discouraged in favor of password_file / password_env)
    std::string caPath;
    bool insecure{false};
    std::uint32_t timeoutMs{30000};
    std::uint64_t maxBytes{64ULL * 1024ULL * 1024ULL}; // 64 MiB default cap
    std::vector<std::string> tags;
};

/// Collection of configured Grimmory instances from config.toml.
struct GrimmoryRegistryConfig {
    std::string defaultInstance;
    std::map<std::string, GrimmoryInstanceConfig> instances;

    [[nodiscard]] Result<GrimmoryInstanceConfig>
    resolveInstance(std::string_view requestedName = {}) const;
};

/// Parsed book entry from a Grimmory OPDS Atom feed.
struct GrimmoryOpdsEntry {
    std::string atomId; // raw <id>, e.g. "urn:booklore:book:1"
    std::string bookId; // extracted numeric ID when present (e.g. "1"), else atomId
    std::string title;
    std::vector<std::string> authors;
    std::string summary;
    std::string updated;
    std::vector<std::string> categories;
    std::string acquisitionHref; // resolved absolute URL when present
    std::string acquisitionType; // MIME type, e.g. "application/epub+zip"
};

/// Parsed OPDS Atom feed page.
struct GrimmoryOpdsFeed {
    std::string title;
    std::vector<GrimmoryOpdsEntry> entries;
    std::string nextHref; // resolved absolute URL for rel="next" if present
};

/// Downloaded book payload with verified SHA-256 digest.
struct GrimmoryDownloadedBook {
    std::string bookId;
    std::string bytes;
    std::string sha256Hex;
    std::string mimeType;
    std::string suggestedName;
};

/// Parse `[grimmory]` and `[grimmory.instances.<name>]` sections from a TOML string.
[[nodiscard]] Result<GrimmoryRegistryConfig> parseGrimmoryConfigToml(std::string_view tomlContent);

/// Load `[grimmory]` configuration from a config.toml file. Missing file yields an empty registry.
[[nodiscard]] Result<GrimmoryRegistryConfig>
loadGrimmoryConfig(const std::filesystem::path& configPath);

/// Resolve the OPDS password for an instance from `password_file`, `password_env`, or inline
/// `password`. Fails closed when none is configured or the file/env is missing/empty.
[[nodiscard]] Result<std::string> resolveGrimmoryPassword(const GrimmoryInstanceConfig& instance);

/// Parse an OPDS Atom XML feed and resolve relative acquisition/pagination links against `baseUrl`.
[[nodiscard]] Result<GrimmoryOpdsFeed> parseOpdsAtomFeed(std::string_view xml,
                                                         std::string_view baseUrl);

/// Extract a numeric book ID from an Atom `<id>` (e.g. `urn:booklore:book:42` -> `"42"`),
/// or return the raw ID trimmed if not numeric.
[[nodiscard]] std::string extractGrimmoryBookId(std::string_view atomId);

/// Build a safe YAMS logical document name for a downloaded Grimmory book.
[[nodiscard]] std::string buildGrimmoryDocumentName(std::string_view instanceName,
                                                    const GrimmoryOpdsEntry& entry,
                                                    std::string_view fallbackMime = {});

/// HTTP/OPDS client for Grimmory instances (Basic auth, Atom search/catalog, bounded download).
class GrimmoryOpdsClient {
public:
    explicit GrimmoryOpdsClient(GrimmoryInstanceConfig config,
                                std::shared_ptr<downloader::IHttpAdapter> http = nullptr);

    /// Unauthenticated GET `<baseUrl>/api/v1/healthcheck`.
    [[nodiscard]] Result<bool> healthcheck() const;

    /// Authenticated OPDS catalog browse (when `query` is empty) or search (`?q=...&page=&size=`).
    [[nodiscard]] Result<GrimmoryOpdsFeed> search(std::string_view query, std::uint32_t page = 0,
                                                  std::uint32_t size = 25) const;

    /// Fetch an arbitrary resolved OPDS feed URL (e.g., `feed.nextHref`).
    [[nodiscard]] Result<GrimmoryOpdsFeed> fetchFeedUrl(std::string_view feedUrl) const;

    /// Download a book by acquisition URL or numeric book ID (`/api/v1/opds/<id>/download`),
    /// enforcing `maxBytesOverride` (or `config_.maxBytes` when 0) and computing SHA-256.
    [[nodiscard]] Result<GrimmoryDownloadedBook>
    downloadBook(std::string_view bookIdOrHref, std::string_view expectedMime = {},
                 std::uint64_t maxBytesOverride = 0) const;

    [[nodiscard]] const GrimmoryInstanceConfig& config() const noexcept { return config_; }

private:
    [[nodiscard]] Result<std::string> fetchBytes(std::string_view url, bool authenticate,
                                                 std::string_view acceptHeader,
                                                 std::uint64_t maxBytes) const;

    GrimmoryInstanceConfig config_;
    std::shared_ptr<downloader::IHttpAdapter> http_;
};

} // namespace yams::cli
