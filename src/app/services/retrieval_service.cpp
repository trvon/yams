#include <yams/app/services/retrieval_service.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <filesystem>
#include <optional>
#include <sstream>
#include <boost/asio/awaitable.hpp>
#include <yams/app/services/literal_extractor.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

namespace yams::app::services {

RetrievalService::RetrievalService(std::shared_ptr<yams::daemon::DaemonClient> client)
    : client_(std::move(client)) {}

static yams::daemon::ClientConfig makeClientConfig(const RetrievalOptions& opts) {
    yams::daemon::ClientConfig cfg;
    if (opts.socketPath && !opts.socketPath->empty()) {
        cfg.socketPath = *opts.socketPath;
    }
    if (opts.explicitDataDir && !opts.explicitDataDir->empty()) {
        cfg.dataDir = *opts.explicitDataDir;
    }
    cfg.enableChunkedResponses = opts.enableStreaming;
    cfg.progressiveOutput = opts.progressiveOutput;
    cfg.singleUseConnections = opts.singleUseConnections;
    cfg.maxChunkSize = opts.maxChunkSize;
    cfg.headerTimeout = std::chrono::milliseconds(opts.headerTimeoutMs);
    cfg.bodyTimeout = std::chrono::milliseconds(opts.bodyTimeoutMs);
    cfg.requestTimeout = std::chrono::milliseconds(opts.requestTimeoutMs);
    if (opts.transportMode.has_value()) {
        cfg.transportMode = *opts.transportMode;
    }
    if (opts.autoStart.has_value()) {
        cfg.autoStart = *opts.autoStart;
    }
    cfg.executor = opts.executor;
    cfg.transport = opts.transport;
    return cfg;
}

static yams::daemon::GetRequest makeGetRequest(const GetOptions& req_opts,
                                               const RetrievalOptions& opts) {
    yams::daemon::GetRequest req;
    req.hash = req_opts.hash;
    req.acceptCompressed = req_opts.acceptCompressed || opts.acceptCompressed;
    req.name = req_opts.name;
    req.byName = req_opts.byName;
    req.fileType = req_opts.fileType;
    req.mimeType = req_opts.mimeType;
    req.extension = req_opts.extension;
    req.binaryOnly = req_opts.binaryOnly;
    req.textOnly = req_opts.textOnly;
    req.createdAfter = req_opts.createdAfter;
    req.createdBefore = req_opts.createdBefore;
    req.modifiedAfter = req_opts.modifiedAfter;
    req.modifiedBefore = req_opts.modifiedBefore;
    req.indexedAfter = req_opts.indexedAfter;
    req.indexedBefore = req_opts.indexedBefore;
    req.latest = req_opts.latest;
    req.oldest = req_opts.oldest;
    req.version = req_opts.version;
    req.outputPath = req_opts.outputPath;
    req.metadataOnly = req_opts.metadataOnly;
    req.maxBytes = req_opts.maxBytes;
    req.chunkSize = req_opts.chunkSize;
    req.raw = req_opts.raw;
    req.extract = req_opts.extract;
    req.showGraph = req_opts.showGraph;
    req.graphDepth = req_opts.graphDepth;
    req.verbose = req_opts.verbose;
    return req;
}

static yams::daemon::GrepRequest makeGrepRequest(const GrepOptions& req_opts) {
    yams::daemon::GrepRequest req;
    req.pattern = req_opts.pattern;
    req.paths = req_opts.paths;
    req.scopePathPrefix = req_opts.scopePathPrefix;
    req.caseInsensitive = req_opts.caseInsensitive;
    req.invertMatch = req_opts.invertMatch;
    req.contextLines = req_opts.contextLines;
    req.maxMatches = req_opts.maxMatches;
    req.resultLimit = req_opts.resultLimit;
    req.includePatterns = req_opts.includePatterns;
    req.recursive = req_opts.recursive;
    req.wholeWord = req_opts.wholeWord;
    req.showLineNumbers = req_opts.showLineNumbers;
    req.showFilename = req_opts.showFilename;
    req.noFilename = req_opts.noFilename;
    req.countOnly = req_opts.countOnly;
    req.filesOnly = req_opts.filesOnly;
    req.filesWithoutMatch = req_opts.filesWithoutMatch;
    req.pathsOnly = req_opts.pathsOnly;
    req.literalText = req_opts.literalText;
    req.regexOnly = req_opts.regexOnly;
    req.semanticLimit = req_opts.semanticLimit;
    req.filterTags = req_opts.filterTags;
    req.matchAllTags = req_opts.matchAllTags;
    req.colorMode = req_opts.colorMode;
    req.beforeContext = req_opts.beforeContext;
    req.afterContext = req_opts.afterContext;
    req.showDiff = req_opts.showDiff;
    req.useSession = req_opts.useSession;
    req.sessionName = req_opts.sessionName;
    return req;
}

static yams::daemon::ListRequest makeListRequest(const ListOptions& req_opts) {
    yams::daemon::ListRequest req;
    req.limit = req_opts.limit;
    req.tags = req_opts.tags;
    req.format = req_opts.format;
    req.sortBy = req_opts.sortBy;
    req.fileType = req_opts.fileType;
    req.mimeType = req_opts.mimeType;
    req.extensions = req_opts.extensions;
    req.createdAfter = req_opts.createdAfter;
    req.createdBefore = req_opts.createdBefore;
    req.modifiedAfter = req_opts.modifiedAfter;
    req.modifiedBefore = req_opts.modifiedBefore;
    req.indexedAfter = req_opts.indexedAfter;
    req.indexedBefore = req_opts.indexedBefore;
    req.sinceTime = req_opts.sinceTime;
    req.changeWindow = req_opts.changeWindow;
    req.filterTags = req_opts.filterTags;
    req.namePattern = req_opts.namePattern;
    req.offset = req_opts.offset;
    req.recentCount = req_opts.recentCount;
    req.snippetLength = req_opts.snippetLength;
    req.recent = req_opts.recent;
    req.reverse = req_opts.reverse;
    req.verbose = req_opts.verbose;
    req.showSnippets = req_opts.showSnippets;
    req.showMetadata = req_opts.showMetadata;
    req.showTags = req_opts.showTags;
    req.groupBySession = req_opts.groupBySession;
    req.noSnippets = req_opts.noSnippets;
    req.pathsOnly = req_opts.pathsOnly;
    req.binaryOnly = req_opts.binaryOnly;
    req.textOnly = req_opts.textOnly;
    req.showChanges = req_opts.showChanges;
    req.showDiffTags = req_opts.showDiffTags;
    req.showDeleted = req_opts.showDeleted;
    req.matchAllTags = req_opts.matchAllTags;
    req.metadataFilters = req_opts.metadataFilters;
    req.matchAllMetadata = req_opts.matchAllMetadata;
    req.latestPerName = req_opts.latestPerName;
    req.sessionId = req_opts.sessionId;
    req.collection = req_opts.collection;
    req.ifNoneMatch = req_opts.ifNoneMatch;
    req.afterSeq = req_opts.afterSeq;
    req.waitTimeoutMs = req_opts.waitTimeoutMs;
    return req;
}

static yams::daemon::GetInitRequest makeGetInitRequest(const GetInitOptions& req_opts) {
    yams::daemon::GetInitRequest req;
    req.hash = req_opts.hash;
    req.name = req_opts.name;
    req.byName = req_opts.byName;
    req.metadataOnly = req_opts.metadataOnly;
    req.maxBytes = req_opts.maxBytes;
    req.chunkSize = req_opts.chunkSize;
    return req;
}

static yams::daemon::SearchRequest makeSearchRequest(const SearchOptions& req_opts) {
    yams::daemon::SearchRequest req;
    req.query = req_opts.query;
    req.limit = req_opts.limit;
    req.fuzzy = req_opts.fuzzy;
    req.literalText = req_opts.literalText;
    req.similarity = req_opts.similarity;
    req.searchType = req_opts.searchType;
    req.pathsOnly = req_opts.pathsOnly;
    req.showHash = req_opts.showHash;
    req.verbose = req_opts.verbose;
    req.jsonOutput = req_opts.jsonOutput;
    req.showLineNumbers = req_opts.showLineNumbers;
    req.afterContext = req_opts.afterContext;
    req.beforeContext = req_opts.beforeContext;
    req.context = req_opts.context;
    req.hashQuery = req_opts.hashQuery;
    req.pathPattern = req_opts.pathPattern;
    req.pathPatterns = req_opts.pathPatterns;
    req.scopePathPrefix = req_opts.scopePathPrefix;
    req.tags = req_opts.tags;
    req.matchAllTags = req_opts.matchAllTags;
    req.extension = req_opts.extension;
    req.mimeType = req_opts.mimeType;
    req.fileType = req_opts.fileType;
    req.textOnly = req_opts.textOnly;
    req.binaryOnly = req_opts.binaryOnly;
    req.createdAfter = req_opts.createdAfter;
    req.createdBefore = req_opts.createdBefore;
    req.modifiedAfter = req_opts.modifiedAfter;
    req.modifiedBefore = req_opts.modifiedBefore;
    req.indexedAfter = req_opts.indexedAfter;
    req.indexedBefore = req_opts.indexedBefore;
    req.vectorStageTimeoutMs = req_opts.vectorStageTimeoutMs;
    req.keywordStageTimeoutMs = req_opts.keywordStageTimeoutMs;
    req.snippetHydrationTimeoutMs = req_opts.snippetHydrationTimeoutMs;
    req.useSession = req_opts.useSession;
    req.sessionName = req_opts.sessionName;
    req.globalSearch = req_opts.globalSearch;
    return req;
}

namespace testing {
yams::daemon::ClientConfig makeClientConfigForTest(const RetrievalOptions& opts) {
    return makeClientConfig(opts);
}

yams::daemon::GetRequest makeGetRequestForTest(const GetOptions& req,
                                               const RetrievalOptions& opts) {
    return makeGetRequest(req, opts);
}

yams::daemon::GrepRequest makeGrepRequestForTest(const GrepOptions& req) {
    return makeGrepRequest(req);
}

yams::daemon::ListRequest makeListRequestForTest(const ListOptions& req) {
    return makeListRequest(req);
}

yams::daemon::GetInitRequest makeGetInitRequestForTest(const GetInitOptions& req) {
    return makeGetInitRequest(req);
}

yams::daemon::SearchRequest makeSearchRequestForTest(const SearchOptions& req) {
    return makeSearchRequest(req);
}
} // namespace testing

static boost::asio::any_io_executor selectExecutor(const RetrievalOptions& opts) {
    if (opts.executor.has_value()) {
        return *opts.executor;
    }
    return yams::daemon::GlobalIOContext::global_executor();
}

template <typename T, typename AwaitableFactory>
Result<T> runClientCallWithTimeout(const RetrievalOptions& opts, std::string_view opName,
                                   AwaitableFactory&& makeAwaitable) {
    return yams::daemon::detail::awaitResultSync<T>(
        selectExecutor(opts), std::forward<AwaitableFactory>(makeAwaitable),
        std::chrono::milliseconds(std::max(1, opts.requestTimeoutMs)), opName,
        yams::daemon::detail::AtDeadline::FinishInBackground);
}

std::shared_ptr<yams::daemon::DaemonClient>
RetrievalService::getOrCreateClient(const RetrievalOptions& opts) const {
    if (client_)
        return client_;
    return std::make_shared<yams::daemon::DaemonClient>(makeClientConfig(opts));
}

Result<yams::daemon::GetResponse> RetrievalService::get(const GetOptions& req_opts,
                                                        const RetrievalOptions& opts) const {
    auto req = makeGetRequest(req_opts, opts);

    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::GetResponse>(
        opts, "get", [client, req = std::move(req)]() { return client->get(req); });
}

Result<yams::daemon::GrepResponse> RetrievalService::grep(const GrepOptions& req_opts,
                                                          const RetrievalOptions& opts) const {
    // TODO: Future enhancement - use path-tree metadata internally to find related/duplicate files
    // and enrich results with "Related files" section based on:
    // - Same parent directory (siblings)
    // - Similar centroid embeddings (similar code paths)
    // - Directory hierarchy relationships

    // Normal daemon grep request
    auto req = makeGrepRequest(req_opts);

    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::GrepResponse>(
        opts, "grep", [client, req = std::move(req)]() { return client->streamingGrep(req); });
}

Result<yams::daemon::ListResponse> RetrievalService::list(const ListOptions& req_opts,
                                                          const RetrievalOptions& opts) const {
    auto req = makeListRequest(req_opts);

    RetrievalOptions effectiveOpts = opts;
    if (req.waitTimeoutMs > 0) {
        const int clampedWaitMs = static_cast<int>(std::min<uint32_t>(req.waitTimeoutMs, 60000U));
        const int minTimeoutMs = clampedWaitMs + 10000;
        effectiveOpts.requestTimeoutMs = std::max(effectiveOpts.requestTimeoutMs, minTimeoutMs);
        effectiveOpts.headerTimeoutMs = std::max(effectiveOpts.headerTimeoutMs, minTimeoutMs);
        effectiveOpts.bodyTimeoutMs = std::max(effectiveOpts.bodyTimeoutMs, minTimeoutMs);
        effectiveOpts.singleUseConnections = true;
    }

    auto client = getOrCreateClient(effectiveOpts);
    return runClientCallWithTimeout<yams::daemon::ListResponse>(
        effectiveOpts, "list",
        [client, req = std::move(req)]() { return client->streamingList(req); });
}

Result<void> RetrievalService::getToStdout(const GetInitOptions& req_opts,
                                           const RetrievalOptions& opts) const {
    auto req = makeGetInitRequest(req_opts);

    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<void>(
        opts, "get", [client, req = std::move(req)]() { return client->getToStdout(req); });
}

Result<void> RetrievalService::getToFile(const GetInitOptions& req_opts,
                                         const std::filesystem::path& outputPath,
                                         const RetrievalOptions& opts) const {
    auto req = makeGetInitRequest(req_opts);

    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<void>(opts, "get",
                                          [client, req = std::move(req), outputPath]() {
                                              return client->getToFile(req, outputPath);
                                          });
}

Result<RetrievalService::ChunkedGetResult>
RetrievalService::getChunkedBuffer(const GetInitOptions& req_opts, std::size_t capBytes,
                                   const RetrievalOptions& opts) const {
    auto req = makeGetInitRequest(req_opts);

    // Prefer native chunked protocol; fallback to unary Get on error/timeout
    {
        auto client = getOrCreateClient(opts);
        auto chunkedResult = runClientCallWithTimeout<ChunkedGetResult>(
            opts, "get",
            [client, req, capBytes]() mutable -> boost::asio::awaitable<Result<ChunkedGetResult>> {
                auto init = co_await client->getInit(req);
                if (!init) {
                    co_return init.error();
                }
                const auto& ir = init.value();
                std::string buffer;
                buffer.reserve(
                    static_cast<std::size_t>(std::min<std::uint64_t>(capBytes, ir.totalSize)));
                std::uint64_t offset = 0;
                const std::uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : 64 * 1024;
                while (offset < ir.totalSize && buffer.size() < capBytes) {
                    yams::daemon::GetChunkRequest c{};
                    c.transferId = ir.transferId;
                    c.offset = offset;
                    c.length = static_cast<std::uint32_t>(
                        std::min<std::uint64_t>(step, ir.totalSize - offset));
                    auto cRes = co_await client->getChunk(c);
                    if (!cRes) {
                        yams::daemon::GetEndRequest e{};
                        e.transferId = ir.transferId;
                        (void)co_await client->getEnd(e);
                        co_return cRes.error();
                    }
                    const auto& chunk = cRes.value();
                    const auto wrote = chunk.data.size();
                    if (wrote > 0) {
                        auto remain = capBytes - buffer.size();
                        buffer.append(chunk.data.data(), std::min<std::size_t>(remain, wrote));
                    }
                    offset += static_cast<uint64_t>(wrote);
                    if (chunk.bytesRemaining == 0)
                        break;
                }
                yams::daemon::GetEndRequest end{};
                end.transferId = ir.transferId;
                (void)co_await client->getEnd(end);
                ChunkedGetResult out{ir, std::move(buffer)};
                co_return Result<ChunkedGetResult>(std::move(out));
            });
        if (chunkedResult) {
            return chunkedResult;
        }
        {
            // If streaming is explicitly enabled, don't fallback; propagate error.
            if (opts.enableStreaming) {
                return chunkedResult.error();
            }
            // Otherwise, fall through to unary fallback only for common transport limits
            auto ec = chunkedResult.error().code;
            if (ec != ErrorCode::NotImplemented && ec != ErrorCode::NetworkError) {
                return chunkedResult.error();
            }
        }
    }
    // Fallback to unary Get
    GetOptions greq_opts;
    greq_opts.hash = req.hash;
    greq_opts.name = req.name;
    greq_opts.byName = !req.name.empty();
    greq_opts.metadataOnly = false;
    auto r = get(greq_opts, opts);
    if (!r)
        return r.error();
    const auto& gr = r.value();
    if (!gr.hasContent)
        return Error{ErrorCode::NotFound, "content not available"};
    std::string content = gr.content;
    if (content.size() > capBytes)
        content.resize(capBytes);
    yams::daemon::GetInitResponse fake{};
    fake.transferId = 0;
    fake.totalSize = static_cast<uint64_t>(gr.size);
    fake.chunkSize = 64 * 1024;
    return ChunkedGetResult{fake, std::move(content)};
}

Result<std::string> selectHashPrefixMatch(const std::vector<yams::daemon::SearchResult>& results,
                                          const std::string& hashPrefix, bool preferOldest,
                                          bool preferLatest) {
    if (results.empty()) {
        return Error{ErrorCode::NotFound, "No documents match the provided hash prefix."};
    }

    struct Candidate {
        const yams::daemon::SearchResult* result;
        std::string hash;
        std::string path;
        int64_t indexed = 0;
    };

    std::vector<Candidate> matches;
    matches.reserve(results.size());

    for (const auto& item : results) {
        auto hashIt = item.metadata.find("hash");
        if (hashIt == item.metadata.end())
            continue;

        std::string hash = hashIt->second;
        std::string loweredHash = hash;
        std::transform(loweredHash.begin(), loweredHash.end(), loweredHash.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        std::string loweredPrefix = hashPrefix;
        std::transform(loweredPrefix.begin(), loweredPrefix.end(), loweredPrefix.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (loweredHash.compare(0, loweredPrefix.size(), loweredPrefix) != 0)
            continue;

        int64_t indexed = 0;
        if (auto idxIt = item.metadata.find("indexed"); idxIt != item.metadata.end()) {
            try {
                indexed = std::stoll(idxIt->second);
            } catch (...) {
                indexed = 0;
            }
        }

        // One document listed at several locations is still one match.
        if (std::any_of(matches.begin(), matches.end(),
                        [&](const Candidate& c) { return c.hash == hash; }))
            continue;
        matches.push_back(Candidate{&item, std::move(hash), item.path, indexed});
    }

    if (matches.empty()) {
        return Error{ErrorCode::NotFound, "No documents match the provided hash prefix."};
    }

    auto chooseByIndexed = [&](bool oldest) -> const Candidate& {
        const Candidate* best = &matches.front();
        for (const auto& entry : matches) {
            if (oldest) {
                if (entry.indexed < best->indexed)
                    best = &entry;
            } else {
                if (entry.indexed > best->indexed)
                    best = &entry;
            }
        }
        return *best;
    };

    const Candidate* chosen = nullptr;
    if (preferOldest) {
        // Oldest also wins when both flags are set, to match legacy behavior.
        chosen = &chooseByIndexed(true);
    } else if (preferLatest) {
        chosen = &chooseByIndexed(false);
    } else if (matches.size() == 1) {
        chosen = &matches.front();
    }

    if (!chosen) {
        std::ostringstream oss;
        oss << "Hash prefix '" << hashPrefix << "' is ambiguous (" << matches.size()
            << " matches). Provide a longer prefix or use --latest/--oldest."
            << " Matches include:";
        const std::size_t maxExamples = 5;
        for (std::size_t i = 0; i < std::min(matches.size(), maxExamples); ++i) {
            const auto& entry = matches[i];
            oss << "\n  " << entry.hash.substr(0, 12) << "...  "
                << (entry.path.empty() ? "(unknown path)" : entry.path);
        }
        if (matches.size() > maxExamples) {
            oss << "\n  ...";
        }
        return Error{ErrorCode::InvalidOperation, oss.str()};
    }

    return chosen->hash;
}

Result<std::string> RetrievalService::resolveHashPrefix(const std::string& hashPrefix,
                                                        bool preferOldest, bool preferLatest,
                                                        const RetrievalOptions& opts,
                                                        std::size_t limit) const {
    if (hashPrefix.size() < 6 || hashPrefix.size() > 64) {
        return Error{ErrorCode::InvalidArgument,
                     "Hash prefix must be between 6 and 64 hexadecimal characters."};
    }

    yams::daemon::SearchRequest sreq;
    sreq.query = hashPrefix;
    sreq.hashQuery = hashPrefix;
    sreq.searchType = "hash";
    sreq.limit = static_cast<uint32_t>(std::max<std::size_t>(limit, 1));
    sreq.showHash = true;
    sreq.pathsOnly = false;

    auto client = getOrCreateClient(opts);
    auto searchResult = runClientCallWithTimeout<yams::daemon::SearchResponse>(
        opts, "search",
        [client, sreq = std::move(sreq)]() { return client->streamingSearch(sreq); });
    if (!searchResult)
        return searchResult.error();

    return selectHashPrefixMatch(searchResult.value().results, hashPrefix, preferOldest,
                                 preferLatest);
}

} // namespace yams::app::services

namespace yams::app::services {

Result<yams::daemon::GetResponse> RetrievalService::getByNameSmart(
    const std::string& name, bool oldest, bool includeContent, bool useSession,
    const std::string& sessionName, const RetrievalOptions& opts,
    std::function<Result<std::string>(const std::string&)> resolver) const {
    if (name.empty())
        return Error{ErrorCode::InvalidArgument, "empty name"};

    // 1) Resolver (DocumentService::resolveNameToHash). It falls back to
    //    contains-path patterns and picks the newest of several matches, so its
    //    answer counts only when that document's path or basename is exactly
    //    `name`. Globs and loose names go through the stages below.
    if (resolver && name.find_first_of("*?") == std::string::npos) {
        auto rh = resolver(name);
        if (rh) {
            GetOptions meta_opts;
            meta_opts.hash = rh.value();
            meta_opts.metadataOnly = true;
            auto meta = get(meta_opts, opts);
            if (meta) {
                const auto& path = meta.value().path;
                const std::string suffix = "/" + name;
                const bool exact =
                    path == name || meta.value().name == name ||
                    (path.size() > suffix.size() &&
                     path.compare(path.size() - suffix.size(), suffix.size(), suffix) == 0);
                if (exact) {
                    if (!includeContent)
                        return meta;
                    GetOptions greq_opts;
                    greq_opts.hash = rh.value();
                    return get(greq_opts, opts);
                }
            }
        }
    }

    // Helper: choose candidate by newest/oldest when multiple
    auto pick_by_time = [&](const std::vector<yams::daemon::ListEntry>& items)
        -> std::optional<yams::daemon::ListEntry> {
        if (items.empty())
            return std::nullopt;
        const yams::daemon::ListEntry* chosen = nullptr;
        for (const auto& it : items) {
            if (!chosen) {
                chosen = &it;
            } else if (oldest) {
                if (it.indexed < chosen->indexed)
                    chosen = &it;
            } else {
                if (it.indexed > chosen->indexed)
                    chosen = &it;
            }
        }
        return chosen ? std::optional<yams::daemon::ListEntry>(*chosen) : std::nullopt;
    };

    // Helper: attempt a List with a glob/path pattern and return best candidate
    auto try_list_pattern = [&](const std::string& pat,
                                uint32_t limit) -> std::optional<yams::daemon::ListEntry> {
        ListOptions lreq_opts;
        lreq_opts.namePattern = pat;
        lreq_opts.limit = limit;
        lreq_opts.pathsOnly = false;
        lreq_opts.reverse = oldest;
        auto lr = list(lreq_opts, opts);
        if (!lr || lr.value().items.empty())
            return std::nullopt;
        return pick_by_time(lr.value().items);
    };

    // 2) Path-like input: prefer exact path/logical name, then leading-slash variant
    bool looksPathLike =
        (name.find('/') != std::string::npos) || (name.find('\\') != std::string::npos);
    const bool hasWildcardEarly = name.find_first_of("*?") != std::string::npos;
    if (looksPathLike) {
        // Exact path / logical name
        if (auto exact = try_list_pattern(name, 256)) {
            GetOptions greq_opts;
            greq_opts.hash = exact->hash;
            greq_opts.metadataOnly = !includeContent;
            return get(greq_opts, opts);
        }
        if (!hasWildcardEarly && !name.empty() && name.front() != '/') {
            if (auto exactAbs = try_list_pattern("/" + name, 256)) {
                GetOptions greq_opts;
                greq_opts.hash = exactAbs->hash;
                greq_opts.metadataOnly = !includeContent;
                return get(greq_opts, opts);
            }
        }
    }

    // 3) Try session-aware list by (base)name equality
    if (useSession) {
        try {
            auto sess = makeSessionService(nullptr);
            auto pats = sess->activeIncludePatterns(sessionName.empty()
                                                        ? std::optional<std::string>{}
                                                        : std::optional<std::string>{sessionName});
            for (const auto& pat : pats) {
                ListOptions lreq_opts;
                lreq_opts.namePattern = pat;
                lreq_opts.limit = 128;
                lreq_opts.pathsOnly = false;
                auto lres = list(lreq_opts, opts);
                if (lres) {
                    const auto& items = lres.value().items;
                    // Prefer exact basename match first within the session
                    std::vector<yams::daemon::ListEntry> eq;
                    eq.reserve(items.size());

                    // Optimization: Parallel filtering for large session lists (>100 items)
                    if (items.size() > 100) {
                        auto basenameFuture = std::async(std::launch::async, [&items, &name]() {
                            std::vector<yams::daemon::ListEntry> results;
                            results.reserve(items.size() / 10); // Reserve some space
                            for (const auto& item : items) {
                                if (item.name == name && !item.hash.empty()) {
                                    results.push_back(item);
                                }
                            }
                            return results;
                        });
                        eq = basenameFuture.get();
                    } else {
                        // Sequential path for small lists
                        for (const auto& item : items) {
                            if (item.name == name && !item.hash.empty())
                                eq.push_back(item);
                        }
                    }

                    if (!eq.empty()) {
                        auto chosen = pick_by_time(eq);
                        if (chosen) {
                            GetOptions greq_opts;
                            greq_opts.hash = chosen->hash;
                            greq_opts.metadataOnly = !includeContent;
                            return get(greq_opts, opts);
                        }
                    }

                    // If no exact match, allow session-scoped suffix matching on paths
                    if (looksPathLike) {
                        std::vector<yams::daemon::ListEntry> suffix;

                        // Optimization: Use BMH for suffix matching when >100 candidates
                        if (items.size() > 100 && name.size() >= 3) {
                            // BMH is faster for repeated pattern matching
                            yams::app::services::BMHSearcher bmh(name, false);
                            for (const auto& item : items) {
                                if (!item.path.empty() && item.path.size() >= name.size()) {
                                    size_t pos = bmh.find(item.path);
                                    if (pos != std::string::npos &&
                                        pos == item.path.size() - name.size()) {
                                        suffix.push_back(item);
                                    }
                                }
                            }
                        } else {
                            // Sequential path for small candidate sets
                            for (const auto& item : items) {
                                if (!item.path.empty() && (item.path.size() >= name.size()) &&
                                    item.path.rfind(name) == item.path.size() - name.size()) {
                                    suffix.push_back(item);
                                }
                            }
                        }

                        if (!suffix.empty()) {
                            auto chosen = pick_by_time(suffix);
                            if (chosen) {
                                GetOptions greq_opts;
                                greq_opts.hash = chosen->hash;
                                greq_opts.metadataOnly = !includeContent;
                                return get(greq_opts, opts);
                            }
                        }
                    }

                    // Otherwise continue to general fallback below
                }
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // ignore session errors and continue
        }
    }

    // List patterns are globs: `*` and `?` are wildcards, everything else is literal.
    auto list_matches = [&](const std::string& pat,
                            uint32_t limit) -> std::vector<yams::daemon::ListEntry> {
        ListOptions lreq_opts;
        lreq_opts.namePattern = pat;
        lreq_opts.limit = limit;
        lreq_opts.pathsOnly = false;
        // Newest first by default; oldest first when asked, so the limit never
        // drops the version the caller wants.
        lreq_opts.reverse = oldest;
        auto lr = list(lreq_opts, opts);
        if (!lr)
            return {};
        std::vector<yams::daemon::ListEntry> unique;
        for (auto& item : lr.value().items) {
            if (item.hash.empty())
                continue;
            const bool seen = std::any_of(unique.begin(), unique.end(),
                                          [&](const auto& u) { return u.hash == item.hash; });
            if (!seen)
                unique.push_back(std::move(item));
        }
        return unique;
    };
    auto get_hash = [&](const std::string& hash) {
        GetOptions greq_opts;
        greq_opts.hash = hash;
        greq_opts.metadataOnly = !includeContent;
        return get(greq_opts, opts);
    };

    const bool hasWildcard = name.find_first_of("*?") != std::string::npos;
    bool isAbsolute = false;
    try {
        isAbsolute = std::filesystem::path(name).is_absolute();
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }

    // 4) Whole-name matches: the exact basename, exact slash-qualified logical name, or a
    //    relative path that is a suffix of the stored path. Several versions may share a name;
    //    pick by time as documented for --latest/--oldest.
    if (!hasWildcard && !isAbsolute) {
        std::vector<yams::daemon::ListEntry> whole;
        if (looksPathLike) {
            const std::string suffix = "/" + name;
            for (auto& item : list_matches("*" + suffix, 256)) {
                if (item.name == name || item.path == name ||
                    (item.path.size() >= suffix.size() &&
                     item.path.compare(item.path.size() - suffix.size(), suffix.size(), suffix) ==
                         0))
                    whole.push_back(std::move(item));
            }
        } else {
            whole = list_matches(name, 256);
        }
        if (auto chosen = pick_by_time(whole))
            return get_hash(chosen->hash);
    }

    // 4b) Exact slash-qualified --name fallback when no local resolver was supplied (e.g. a
    //     disk-backed file stored under a different file_path with `--name r19/swarm12/x`).
    if (!resolver && looksPathLike && !hasWildcard) {
        GetOptions meta_opts;
        meta_opts.name = name;
        meta_opts.byName = true;
        meta_opts.latest = !oldest;
        meta_opts.oldest = oldest;
        meta_opts.metadataOnly = true;
        auto meta = get(meta_opts, opts);
        if (meta) {
            const auto& path = meta.value().path;
            const std::string suffix = "/" + name;
            const bool exact =
                meta.value().name == name || path == name ||
                (path.size() >= suffix.size() &&
                 path.compare(path.size() - suffix.size(), suffix.size(), suffix) == 0);
            if (exact) {
                if (!includeContent)
                    return meta;
                return get_hash(meta.value().hash);
            }
        }
    }

    // 5) Loose matches (stem prefix, then substring of the basename) resolve
    //    only when exactly one document matches. No search fallback: a name
    //    that matches nothing is NotFound, never the nearest search hit.
    if (!looksPathLike) {
        std::string stem = name;
        try {
            stem = std::filesystem::path(name).stem().string();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        std::vector<std::string> loose;
        if (hasWildcard) {
            loose.push_back(name);
        } else {
            if (!stem.empty())
                loose.push_back(stem + "*");
            loose.push_back("*" + name + "*");
        }
        for (const auto& pat : loose) {
            auto items = list_matches(pat, 6);
            if (items.size() == 1)
                return get_hash(items.front().hash);
            if (items.size() > 1) {
                std::string candidates;
                for (std::size_t i = 0; i < items.size() && i < 5; ++i) {
                    candidates +=
                        (i ? ", " : "") + (items[i].path.empty() ? items[i].name : items[i].path);
                }
                return Error{ErrorCode::InvalidArgument,
                             "ambiguous name '" + name + "' matches several documents (" +
                                 candidates + "); pass a full path or --hash"};
            }
        }
    }

    return Error{ErrorCode::NotFound, "no document named '" + name + "'"};
}

Result<yams::daemon::SearchResponse> RetrievalService::search(const SearchOptions& req_opts,
                                                              const RetrievalOptions& opts) const {
    auto req = makeSearchRequest(req_opts);

    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::SearchResponse>(
        opts, "search", [client, req = std::move(req)]() { return client->streamingSearch(req); });
}

Result<yams::daemon::StatusResponse> RetrievalService::status(const RetrievalOptions& opts) const {
    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::StatusResponse>(
        opts, "status", [client]() { return client->status(); });
}

Result<yams::daemon::GraphQueryResponse>
RetrievalService::graphQuery(const yams::daemon::GraphQueryRequest& req,
                             const RetrievalOptions& opts) const {
    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::GraphQueryResponse>(
        opts, "graphQuery",
        [client, req]() { return client->call<yams::daemon::GraphQueryRequest>(req); });
}

Result<yams::daemon::DownloadResponse>
RetrievalService::download(const yams::daemon::DownloadRequest& req,
                           const RetrievalOptions& opts) const {
    auto client = getOrCreateClient(opts);
    return runClientCallWithTimeout<yams::daemon::DownloadResponse>(
        opts, "download",
        [client, req]() { return client->call<yams::daemon::DownloadRequest>(req); });
}

} // namespace yams::app::services
