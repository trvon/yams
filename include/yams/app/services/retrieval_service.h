#pragma once

#include <cstddef>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include <yams/core/types.h>
// Ensure boost::asio symbols used by daemon_client.h are declared in TU including this header
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::app::services {

struct RetrievalOptions {
    // Optional explicit daemon socket path (overrides default resolver)
    std::optional<std::filesystem::path> socketPath;
    std::optional<std::filesystem::path> explicitDataDir; // only when user overrides
    std::optional<boost::asio::any_io_executor> executor;
    bool enableStreaming{true};
    bool progressiveOutput{false};
    bool singleUseConnections{false};
    std::size_t maxChunkSize{512 * 1024};
    int headerTimeoutMs{30000};
    int bodyTimeoutMs{120000};
    int requestTimeoutMs{30000};
    bool acceptCompressed{
        false}; // Default to false for text output; set true for binary efficiency
    std::optional<yams::daemon::ClientTransportMode> transportMode;
    std::optional<bool> autoStart;
    std::shared_ptr<yams::daemon::IClientTransport> transport;
};

struct GetOptions {
    std::string hash;
    std::string name;
    bool byName = false;
    std::string fileType;
    std::string mimeType;
    std::string extension;
    bool binaryOnly = false;
    bool textOnly = false;
    std::string createdAfter;
    std::string createdBefore;
    std::string modifiedAfter;
    std::string modifiedBefore;
    std::string indexedAfter;
    std::string indexedBefore;
    bool latest = false;
    bool oldest = false;
    uint64_t version = 0;
    std::string outputPath;
    bool metadataOnly = false;
    uint64_t maxBytes = 0;
    uint32_t chunkSize = 524288;
    bool raw = false;
    bool extract = false;
    bool acceptCompressed = false;
    bool showGraph = false;
    int graphDepth = 1;
    bool verbose = false;
};

struct GrepOptions {
    std::string pattern;
    std::vector<std::string> paths;
    std::string scopePathPrefix;
    bool caseInsensitive = false;
    bool invertMatch = false;
    int contextLines = 0;
    size_t maxMatches = 0;
    // Cap on match records returned across all files. Unset: daemon default window (20).
    // 0: no cap.
    std::optional<size_t> resultLimit;
    std::vector<std::string> includePatterns;
    bool recursive = true;
    bool wholeWord = false;
    bool showLineNumbers = false;
    bool showFilename = false;
    bool noFilename = false;
    bool countOnly = false;
    bool filesOnly = false;
    bool filesWithoutMatch = false;
    bool pathsOnly = false;
    bool literalText = false;
    bool regexOnly = false;
    size_t semanticLimit = 10;
    std::vector<std::string> filterTags;
    bool matchAllTags = false;
    std::string colorMode = "auto";
    int beforeContext = 0;
    int afterContext = 0;
    bool showDiff = false;

    // Session scoping (controls hot/cold path behavior)
    bool useSession = false; // if true, allow hot path optimization for session-warmed docs
    std::string sessionName; // optional explicit session name
};

struct ListOptions {
    size_t limit = 20;
    std::vector<std::string> tags;
    std::map<std::string, std::string> metadataFilters; // metadata key-value filters
    std::string format = "table";
    std::string sortBy = "date";
    std::string fileType;
    std::string mimeType;
    std::string extensions;
    std::string createdAfter;
    std::string createdBefore;
    std::string modifiedAfter;
    std::string modifiedBefore;
    std::string indexedAfter;
    std::string indexedBefore;
    std::string sinceTime;
    std::string changeWindow = "24h";
    std::string filterTags;
    std::string namePattern;
    std::string sessionId;      // filter by session ID
    std::string collection;     // filter by collection name (always ANDed)
    std::string ifNoneMatch;    // Optional ETag for 304-equivalent unchanged short-circuit
    uint64_t afterSeq = 0;      // Optional change_seq cursor for reactive long-poll
    uint32_t waitTimeoutMs = 0; // Optional max wait in ms for change_seq > cursor (clamped to 60s)
    int offset = 0;
    int recentCount = 0;
    int snippetLength = 50;
    bool recent = true;
    bool reverse = false;
    bool verbose = false;
    bool showSnippets = true;
    bool showMetadata = false;
    bool showTags = true;
    bool groupBySession = false;
    bool noSnippets = false;
    bool pathsOnly = false;
    bool binaryOnly = false;
    bool textOnly = false;
    bool showChanges = false;
    bool showDiffTags = false;
    bool showDeleted = false;
    bool matchAllTags = false;
    bool matchAllMetadata = true; // AND vs OR for metadata filters
    bool latestPerName = false;   // Collapse versions per path to current live head
};

struct GetInitOptions {
    std::string hash;
    std::string name;
    bool byName = false;
    bool metadataOnly = false;
    uint64_t maxBytes = 0;
    uint32_t chunkSize = 512 * 1024;
};

struct SearchOptions {
    std::string query;
    size_t limit = 20;
    bool fuzzy = false;
    bool literalText = false;
    double similarity = 0.7;
    std::string searchType = "keyword";
    bool pathsOnly = false;
    bool showHash = false;
    bool verbose = false;
    bool jsonOutput = false;
    bool showLineNumbers = false;
    int afterContext = 0;
    int beforeContext = 0;
    int context = 0;
    std::string hashQuery;
    std::string pathPattern;
    std::vector<std::string> pathPatterns;
    std::string scopePathPrefix;
    std::vector<std::string> tags;
    bool matchAllTags = false;
    std::string extension;
    std::string mimeType;
    std::string fileType;
    bool textOnly = false;
    bool binaryOnly = false;
    std::string createdAfter;
    std::string createdBefore;
    std::string modifiedAfter;
    std::string modifiedBefore;
    std::string indexedAfter;
    std::string indexedBefore;
    int vectorStageTimeoutMs = 0;
    int keywordStageTimeoutMs = 0;
    int snippetHydrationTimeoutMs = 0;
    bool useSession = false;
    std::string sessionName;
    bool globalSearch = false;
};

class RetrievalService {
public:
    RetrievalService() = default;
    explicit RetrievalService(std::shared_ptr<yams::daemon::DaemonClient> client);

    Result<yams::daemon::GetResponse> get(const GetOptions& req,
                                          const RetrievalOptions& opts) const;

    Result<yams::daemon::GrepResponse> grep(const GrepOptions& req,
                                            const RetrievalOptions& opts) const;

    Result<yams::daemon::ListResponse> list(const ListOptions& req,
                                            const RetrievalOptions& opts) const;

    Result<void> getToStdout(const GetInitOptions& req, const RetrievalOptions& opts) const;

    Result<void> getToFile(const GetInitOptions& req, const std::filesystem::path& outputPath,
                           const RetrievalOptions& opts) const;

    struct ChunkedGetResult {
        yams::daemon::GetInitResponse init;
        std::string content; // potentially truncated to cap
    };

    Result<ChunkedGetResult> getChunkedBuffer(const GetInitOptions& req, std::size_t capBytes,
                                              const RetrievalOptions& opts) const;

    // Smart name resolution and retrieval: tries resolver->session list->hybrid search, then get
    Result<yams::daemon::GetResponse>
    getByNameSmart(const std::string& name, bool oldest, bool includeContent, bool useSession,
                   const std::string& sessionName, const RetrievalOptions& opts,
                   std::function<Result<std::string>(const std::string&)> resolver = {}) const;

    Result<std::string> resolveHashPrefix(const std::string& hashPrefix, bool preferOldest,
                                          bool preferLatest, const RetrievalOptions& opts,
                                          std::size_t limit = 32) const;

    // New operations delegating to daemon client
    Result<yams::daemon::SearchResponse> search(const SearchOptions& req,
                                                const RetrievalOptions& opts = {}) const;
    Result<yams::daemon::StatusResponse> status(const RetrievalOptions& opts = {}) const;
    Result<yams::daemon::GraphQueryResponse> graphQuery(const yams::daemon::GraphQueryRequest& req,
                                                        const RetrievalOptions& opts = {}) const;
    Result<yams::daemon::DownloadResponse> download(const yams::daemon::DownloadRequest& req,
                                                    const RetrievalOptions& opts = {}) const;

private:
    std::shared_ptr<yams::daemon::DaemonClient> client_; // optional shared client
    std::shared_ptr<yams::daemon::DaemonClient>
    getOrCreateClient(const RetrievalOptions& opts) const;
};

/// Pick the document a hash prefix names from hash-search results. Results whose hash does not
/// start with the prefix (case-insensitive) are ignored; several results with the same hash (one
/// document at several paths) count once. More than one distinct document is ambiguous unless
/// preferLatest / preferOldest picks by indexed time (oldest wins when both are set).
Result<std::string> selectHashPrefixMatch(const std::vector<yams::daemon::SearchResult>& results,
                                          const std::string& hashPrefix, bool preferOldest,
                                          bool preferLatest);

#ifdef YAMS_TESTING
namespace testing {
yams::daemon::ClientConfig makeClientConfigForTest(const RetrievalOptions& opts);
yams::daemon::GetRequest makeGetRequestForTest(const GetOptions& req, const RetrievalOptions& opts);
yams::daemon::GrepRequest makeGrepRequestForTest(const GrepOptions& req);
yams::daemon::ListRequest makeListRequestForTest(const ListOptions& req);
yams::daemon::GetInitRequest makeGetInitRequestForTest(const GetInitOptions& req);
yams::daemon::SearchRequest makeSearchRequestForTest(const SearchOptions& req);
} // namespace testing
#endif

} // namespace yams::app::services
