#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/core/uuid.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#if !defined(YAMS_WASI)
#include "mcp_retrieval_options.h"

#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/graph_helpers.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/compressor_interface.h>
#include <yams/config/config_helpers.h>
#include <yams/core/task.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/socket_utils.h>
#include <yams/diff/unified_diff.h>
#include <yams/downloader/downloader.hpp>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/migration.h>
#endif

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#if !defined(YAMS_WASI)
#include <boost/asio/local/stream_protocol.hpp>
#endif
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/this_coro.hpp>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <regex>
#include <set>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

namespace yams::mcp {

namespace {
// In-band logging helper (level + message variant) - YAMS extension, not standard MCP
nlohmann::json createLogNotification(const std::string& level, const std::string& message) {
    // NOTE: This is a YAMS-specific extension. Standard MCP only supports notifications/log from
    // client->server Wrap simple textual message inside a data object for consistency with the
    // (level,data,logger) overload
    nlohmann::json params = {{"level", level}, {"data", nlohmann::json{{"message", message}}}};
    return {{"jsonrpc", "2.0"}, {"method", "notifications/message"}, {"params", params}};
}
} // namespace

// Modern C++20 tool handler implementations
boost::asio::awaitable<Result<MCPSearchResponse>>
MCPServer::handleSearchDocuments(const MCPSearchRequest& req) {
#if defined(YAMS_WASI)
    (void)req;
    co_return Error{ErrorCode::NotSupported, "search is not supported on WASI build"};
#else
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    yams::daemon::SearchRequest dreq;
    // Preserve the user's query as-is; rely on dedicated fields for filters
    dreq.query = req.query;
    // Heuristic: enable literal-text for code-like queries to avoid FTS parse issues
    {
        const std::string& q = dreq.query;
        bool punct = false;
        for (char c : q) {
            if (c == '(' || c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '"' ||
                c == '\'' || c == '\\' || c == '`' || c == ';') {
                punct = true;
                break;
            }
        }
        if (punct || q.find("::") != std::string::npos || q.find("->") != std::string::npos ||
            q.find("#include") != std::string::npos || q.find("std::") != std::string::npos) {
            dreq.literalText = true;
        }
    }
    // Pass through engine-level filters directly instead of injecting into the query
    std::string pathPattern = req.pathPattern;
    if (!pathPattern.empty()) {
        auto normalized = yams::app::services::utils::normalizeLookupPath(pathPattern);
        if (!normalized.hasWildcards && normalized.changed) {
            pathPattern = normalized.normalized;
        }
    }
    dreq.pathPattern = pathPattern;

    // Populate pathPatterns for multi-pattern server-side filtering
    if (!req.includePatterns.empty()) {
        dreq.pathPatterns = req.includePatterns;
    } else if (!pathPattern.empty()) {
        dreq.pathPatterns.push_back(pathPattern);
    }

    if (!req.cwd.empty()) {
        dreq.scopePathPrefix = req.cwd;
        spdlog::debug("[MCP] Scoping search to workspace: {}", req.cwd);
    }

    dreq.tags = req.tags;
    dreq.matchAllTags = req.matchAllTags;
    dreq.limit = req.limit;
    // Mirror CLI default: enable fuzzy matching by default
    dreq.fuzzy = true;
    dreq.similarity = (req.similarity > 0.0f) ? static_cast<double>(req.similarity) : 0.7;
    // Pass-through hash when present to enable hash-first search
    dreq.hashQuery = req.hash;
    dreq.searchType = req.type.empty() ? std::string("hybrid") : req.type;
    dreq.verbose = req.verbose;
    // Always request full hits from daemon; MCP can project paths-only reliably.
    // This avoids transport/result-shape inconsistencies seen with daemon pathsOnly mode.
    dreq.pathsOnly = false;
    dreq.showLineNumbers = req.lineNumbers;
    dreq.beforeContext = req.beforeContext;
    dreq.afterContext = req.afterContext;
    dreq.context = req.context;

    // Send early progress notification
    sendProgress("search", 0.0, "search started");

    // If keyword search was explicitly requested, skip vector scoring entirely
    if (dreq.searchType == "keyword") {
        dreq.similarity = 0.0; // disable vector path
    } else {
        // Note: removed pre-flight status check to avoid extra IPC round-trip.
        // The daemon handles degradation internally; this matches CLI behavior.
    }

    MCPSearchResponse out;
    // Propagate session explicitly (avoid env var coupling)
    std::string sessionName;
    if (!req.sessionName.empty()) {
        sessionName = req.sessionName;
    } else if (req.useSession) {
        auto sessionSvc = app::services::makeSessionService(nullptr);
        sessionName = sessionSvc->current().value_or("");
    }
    if (!sessionName.empty()) {
        spdlog::debug("[MCP] search: using session '{}'", sessionName);
        dreq.useSession = true;
        dreq.sessionName = sessionName;
        // Inject instance tag for session-scoped isolation (unless globalSearch)
        if (!req.tags.empty() || !instanceId_.empty()) {
            if (!instanceId_.empty() && !dreq.globalSearch) {
                dreq.tags.push_back("inst:" + instanceId_);
            }
        }
    }

    // Optional fast-first strategy: quick keyword preview before full hybrid
    if (dreq.searchType == "hybrid") {
        const auto fastFirst = yams::config::getenv_copy("YAMS_MCP_SEARCH_FAST_FIRST");
        if (!fastFirst.empty() && fastFirst.front() != '0') {
            yams::daemon::SearchRequest kreq = dreq;
            kreq.searchType = "keyword";
            kreq.fuzzy = false;    // keep preview snappy
            kreq.similarity = 0.0; // skip vector
            kreq.limit = std::min<size_t>(dreq.limit > 0 ? dreq.limit : 10, 10);
            auto kres = co_await daemon_client_->streamingSearch(kreq);
            if (kres) {
                const auto& kr = kres.value();
                // Notify clients about quick keyword candidates
                json partial;
                partial["jsonrpc"] = "2.0";
                partial["method"] = "notifications/search_partial"; // YAMS extension
                json params;
                params["query"] = dreq.query;
                params["type"] = "keyword";
                params["total"] = kr.totalCount;
                if (dreq.pathsOnly) {
                    json paths = json::array();
                    for (const auto& item : kr.results) {
                        std::string path = !item.path.empty() ? item.path
                                                              : (item.metadata.count("path")
                                                                     ? item.metadata.at("path")
                                                                     : std::string());
                        if (path.empty())
                            path = item.id;
                        paths.push_back(path);
                    }
                    params["paths"] = std::move(paths);
                }
                partial["params"] = std::move(params);
                sendResponse(partial);
                sendProgress("search", 25.0, "keyword candidates ready");
            }
        }
    }

    // Streaming-only path for search to match CLI and reduce protocol complexity.
    // Direct co_await avoids the blocking promise/future pattern that stalls the IO thread.
    Result<yams::daemon::SearchResponse> res = co_await daemon_client_->streamingSearch(dreq);
    if (!res) {
        co_return res.error();
    }
    const auto& r = res.value();
    out.total = r.totalCount;
    out.type = "daemon";
    out.executionTimeMs = r.elapsed.count();
    out.traceId = r.traceId;
    out.queryInfo = r.queryInfo;
    out.searchStats = r.searchStats;

    std::optional<yams::daemon::ListResponse> tagListSnapshot;
    if (!req.tags.empty()) {
        yams::daemon::ListRequest tagReq;
        tagReq.tags = req.tags;
        tagReq.matchAllTags = req.matchAllTags;
        tagReq.limit = 10000;
        auto tagRes = co_await daemon_client_->list(tagReq);
        if (tagRes) {
            tagListSnapshot = tagRes.value();
        }
    }
    auto tagAllowed = [&](const yams::daemon::SearchResult& item) {
        if (!tagListSnapshot.has_value()) {
            return true;
        }
        static const std::string kEmpty;
        const std::string& hash = item.metadata.count("hash") ? item.metadata.at("hash") : kEmpty;
        const std::string& path =
            !item.path.empty() ? item.path
                               : (item.metadata.count("path") ? item.metadata.at("path") : kEmpty);
        for (const auto& it : tagListSnapshot->items) {
            if (!hash.empty() && it.hash == hash) {
                return true;
            }
            if (!path.empty() && it.path == path) {
                return true;
            }
        }
        return false;
    };
    // When pathsOnly was requested by the MCP client, populate the 'paths' field
    // to mirror CLI behavior and make it easy for clients to consume.
    if (req.pathsOnly) {
        out.pathsOnly = true;
        out.paths.reserve(r.results.size());
        for (const auto& item : r.results) {
            if (!tagAllowed(item)) {
                continue;
            }
            std::string path =
                !item.path.empty()
                    ? item.path
                    : (item.metadata.count("path") ? item.metadata.at("path") : std::string());
            if (path.empty())
                path = item.id; // last-resort fallback
            out.paths.push_back(std::move(path));
        }
        out.total = out.paths.size();
        // Retain compact result identities alongside paths for JSON hydration.
        // The serializer omits snippets and scores in this mode.
    }
    // Full result objects (with robust path fallback)
    auto parseMetaFloat = [](const std::map<std::string, std::string>& md,
                             const std::string& key) -> std::optional<float> {
        auto it = md.find(key);
        if (it == md.end() || it->second.empty()) {
            return std::nullopt;
        }
        try {
            return std::stof(it->second);
        } catch (...) {
            return std::nullopt;
        }
    };
    auto parseMetaUint = [](const std::map<std::string, std::string>& md,
                            const std::string& key) -> std::optional<uint64_t> {
        auto it = md.find(key);
        if (it == md.end() || it->second.empty()) {
            return std::nullopt;
        }
        try {
            return static_cast<uint64_t>(std::stoull(it->second));
        } catch (...) {
            return std::nullopt;
        }
    };
    auto parseMetaBool = [](const std::map<std::string, std::string>& md,
                            const std::string& key) -> bool {
        auto it = md.find(key);
        if (it == md.end()) {
            return false;
        }
        auto v = it->second;
        std::transform(v.begin(), v.end(), v.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return v == "1" || v == "true" || v == "yes";
    };

    for (const auto& item : r.results) {
        if (!tagAllowed(item)) {
            continue;
        }
        MCPSearchResponse::Result m;
        m.id = item.id;
        m.hash = item.metadata.count("hash") ? item.metadata.at("hash") : "";
        m.title = item.title;
        // Fallback to metadata.path when daemon omitted direct path field
        m.path = !item.path.empty()
                     ? item.path
                     : (item.metadata.count("path") ? item.metadata.at("path") : std::string());
        m.score = static_cast<float>(item.score);
        m.snippet = item.snippet;
        m.vectorScore = parseMetaFloat(item.metadata, "vector_score");
        m.keywordScore = parseMetaFloat(item.metadata, "keyword_score");
        m.kgEntityScore = parseMetaFloat(item.metadata, "kg_entity_score");
        m.structuralScore = parseMetaFloat(item.metadata, "structural_score");
        m.lineStart = parseMetaUint(item.metadata, "line_start");
        if (!m.lineStart.has_value()) {
            m.lineStart = parseMetaUint(item.metadata, "line");
        }
        m.lineEnd = parseMetaUint(item.metadata, "line_end");
        m.charStart = parseMetaUint(item.metadata, "char_start");
        m.charEnd = parseMetaUint(item.metadata, "char_end");
        m.snippetTruncated = parseMetaBool(item.metadata, "snippet_truncated") ||
                             parseMetaBool(item.metadata, "truncated");
        out.results.push_back(std::move(m));
    }
    if (!req.tags.empty()) {
        out.total = out.results.size();
    }
    // Optional diff parity: when includeDiff=true and pathPattern is a local file, attach a
    // structured diff to the matching search result.
    if (!req.pathsOnly && req.includeDiff && !req.pathPattern.empty()) {
        auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(req.pathPattern);
        if (resolved.isLocalFile && resolved.absPath.has_value()) {
            try {
                // Find a matching result by filename equality
                std::string base = std::filesystem::path(*resolved.absPath).filename().string();
                size_t idx = static_cast<size_t>(-1);
                for (size_t i = 0; i < out.results.size(); ++i) {
                    const auto& rr = out.results[i];
                    if (!rr.path.empty() &&
                        std::filesystem::path(rr.path).filename().string() == base) {
                        idx = i;
                        break;
                    }
                }
                if (idx != static_cast<size_t>(-1)) {
                    // Prefer using known hash if present
                    std::string hash = out.results[idx].hash;
                    if (hash.empty()) {
                        // best-effort resolve by name if missing
                        auto appContext = app::services::AppContext{};
                        (void)appContext;
                    }
                    // Retrieve indexed content by hash when available
                    std::string indexedContent;
                    if (!hash.empty()) {
                        daemon::GetRequest greq;
                        greq.hash = hash;
                        greq.metadataOnly = false;
                        auto gr = co_await daemon_client_->get(greq);
                        if (gr)
                            indexedContent = gr.value().content;
                    }
                    // Load local content (limit ~1MB)
                    std::ifstream ifs(*resolved.absPath);
                    if (ifs) {
                        std::string local((std::istreambuf_iterator<char>(ifs)),
                                          std::istreambuf_iterator<char>());
                        if (!indexedContent.empty()) {
                            yams::diff::UnifiedDiffOptions diffOpts;
                            diffOpts.labelA = "local";
                            diffOpts.labelB = "indexed";
                            auto diffRes =
                                yams::diff::computeUnifiedDiff(local, indexedContent, diffOpts);
                            if (!diffRes.identical) {
                                std::vector<std::string> added;
                                std::vector<std::string> removed;
                                constexpr size_t maxShown = 200;
                                size_t shown = 0;
                                bool hitCap = false;
                                for (const auto& hunk : diffRes.hunks) {
                                    for (const auto& line : hunk.lines) {
                                        if (line.kind == yams::diff::DiffLine::Kind::Added) {
                                            if (shown < maxShown) {
                                                added.push_back(line.text);
                                                ++shown;
                                            } else {
                                                hitCap = true;
                                            }
                                        } else if (line.kind ==
                                                   yams::diff::DiffLine::Kind::Removed) {
                                            if (shown < maxShown) {
                                                removed.push_back(line.text);
                                                ++shown;
                                            } else {
                                                hitCap = true;
                                            }
                                        }
                                    }
                                }
                                constexpr size_t maxUnifiedBytes = 32768;
                                std::string unifiedText = diffRes.unifiedText;
                                if (unifiedText.size() > maxUnifiedBytes) {
                                    unifiedText.resize(maxUnifiedBytes);
                                    hitCap = true;
                                }
                                out.results[idx].diff =
                                    json{{"added", added},
                                         {"removed", removed},
                                         {"binary", diffRes.binary},
                                         {"truncated", diffRes.truncated || hitCap},
                                         {"unified", std::move(unifiedText)}};
                                out.results[idx].localInputFile = *resolved.absPath;
                            }
                        }
                    }
                }
            } catch (...) {
                spdlog::debug("Unable to build local search-result diff");
            }
        }
    }
    sendProgress("search", 100.0, "done");
    co_return out;
}

#endif

    boost::asio::awaitable<Result<MCPGrepResponse>> MCPServer::handleGrepDocuments(
        const MCPGrepRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "grep is not supported on WASI build"};
#else
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    daemon::GrepRequest dreq;
    dreq.pattern = req.pattern;
    dreq.paths = req.paths;
    dreq.caseInsensitive = req.ignoreCase;
    dreq.wholeWord = req.word;
    dreq.invertMatch = req.invert;
    dreq.showLineNumbers = req.lineNumbers;
    dreq.showFilename = req.withFilename;
    dreq.countOnly = req.count;
    dreq.filesOnly = req.filesWithMatches;
    dreq.filesWithoutMatch = req.filesWithoutMatch;
    dreq.afterContext = req.afterContext;
    dreq.beforeContext = req.beforeContext;
    dreq.contextLines = req.context;
    dreq.colorMode = req.color;
    if (req.maxCount)
        dreq.maxMatches = *req.maxCount;

    // Pass include patterns to daemon and enable recursive by default
    if (!req.includePatterns.empty()) {
        dreq.includePatterns = req.includePatterns;
        dreq.recursive = true;
    }

    if (!req.cwd.empty()) {
        dreq.scopePathPrefix = req.cwd;
        dreq.recursive = true;
        spdlog::debug("[MCP] Scoping grep to workspace: {}", req.cwd);
    }

    std::vector<std::string> initial_paths = req.paths;
    if (!req.name.empty()) {
        initial_paths.push_back(req.name);
    }

    std::unordered_set<std::string> final_paths;
    for (const auto& p : initial_paths) {
        if (p.empty())
            continue;

        // Add original and normalized paths
        final_paths.insert(p);
        auto normalized = yams::app::services::utils::normalizeLookupPath(p);
        if (normalized.changed) {
            final_paths.insert(normalized.normalized);
        }

        // Add suffix match for non-wildcard paths
        const bool has_wild =
            (p.find('*') != std::string::npos) || (p.find('?') != std::string::npos);
        if (!has_wild) {
            if (req.subpath) {
                final_paths.insert(std::string("*") + p);
                if (normalized.changed) {
                    final_paths.insert(std::string("*") + normalized.normalized);
                }
            }
            // Basename fallback
            std::string base = p;
            try {
                base = std::filesystem::path(p).filename().string();
            } catch (...) {
                spdlog::debug("Unable to derive grep basename from '{}'", p);
            }
            if (!base.empty() && base != p) {
                final_paths.insert(std::string("*") + base);
            }
        }
    }
    dreq.paths.assign(final_paths.begin(), final_paths.end());

    // Pass user-provided tags through to the grep engine
    if (!req.tags.empty()) {
        dreq.filterTags.insert(dreq.filterTags.end(), req.tags.begin(), req.tags.end());
        if (req.matchAllTags) {
            dreq.matchAllTags = true;
        }
    }

    // Session scoping for grep follows the CLI contract: selectors become include filters,
    // while useSession only enables the hot path. Existing watched corpus documents do not
    // necessarily carry MCP instance tags, so avoid narrowing grep by instance here.
    if (req.useSession) {
        auto sess = app::services::makeSessionService(nullptr);
        auto pats = sess->activeIncludePatterns(req.sessionName.empty()
                                                    ? std::optional<std::string>{}
                                                    : std::optional<std::string>{req.sessionName});
        if (!pats.empty()) {
            for (const auto& p : pats) {
                dreq.includePatterns.push_back(p);
                const bool hasWild = p.find_first_of("*?") != std::string::npos;
                if (!hasWild && !p.empty()) {
                    dreq.includePatterns.push_back(p + "/**");
                    dreq.includePatterns.push_back(p + "/**/*");
                }
            }
            dreq.recursive = true;
        }
    }

    // Fast-first path: emit early semantic suggestions and return immediately if requested
    if (req.fastFirst) {
        try {
            if (transport_) {
                sendResponse(createLogNotification(
                    "info", "grep fast-first: returning semantic semantic suggestions"));
            }
        } catch (...) {
            spdlog::debug("Unable to send grep fast-first notification");
        }
        yams::daemon::SearchRequest sreq;
        sreq.query = req.pattern;
        sreq.limit = 10;
        sreq.fuzzy = true;
        sreq.searchType = "hybrid";
        sreq.pathsOnly = false;
        auto sres = co_await daemon_client_->streamingSearch(sreq);
        if (sres) {
            const auto& sr = sres.value();
            MCPGrepResponse early;
            std::ostringstream oss_;
            for (const auto& item : sr.results) {
                const auto& p = !item.path.empty() ? item.path : item.title;
                if (!p.empty()) {
                    oss_ << "[S] " << p << "\n";
                }
                MCPGrepResponse::Match match;
                match.file = p;
                if (const auto hash = item.metadata.find("hash"); hash != item.metadata.end()) {
                    match.hash = hash->second;
                }
                match.lineText = item.snippet;
                match.matchType = "semantic";
                match.confidence = item.score;
                early.matches.push_back(std::move(match));
            }
            early.output = oss_.str();
            early.matchCount = 0;
            early.fileCount = sr.results.size();
            early.semanticMatches = early.matches.size();
            co_return early;
        }
        // If semantic burst failed, fall through to standard grep
    }

    MCPGrepResponse out;
    // Propagate session explicitly (avoid env var coupling)
    std::string sessionName;
    if (!req.sessionName.empty()) {
        sessionName = req.sessionName;
    } else if (req.useSession) {
        auto sessionSvc = app::services::makeSessionService(nullptr);
        sessionName = sessionSvc->current().value_or("");
    }
    if (!sessionName.empty()) {
        spdlog::debug("[MCP] grep: using session '{}'", sessionName);
        dreq.useSession = true;
        dreq.sessionName = std::move(sessionName);
    }
    // Use shared daemon client directly — avoids creating a new DaemonClient + sync bridge
    auto res = co_await daemon_client_->streamingGrep(dreq);
    if (!res)
        co_return res.error();
    const auto& r = res.value();
    out.matchCount = r.totalMatches;
    out.fileCount = r.filesSearched;
    out.regexMatches = r.regexMatches;
    out.semanticMatches = r.semanticMatches;
    out.executionTimeMs = r.executionTimeMs;
    out.queryInfo = r.queryInfo;
    out.searchStats = r.searchStats;
    std::unordered_map<std::string, size_t> fileMatchCounts;
    for (const auto& m : r.matches) {
        if (!m.file.empty()) {
            fileMatchCounts[m.file]++;
        }
    }

    std::ostringstream oss;
    size_t maxOutputBytes = size_t{16} * 1024;
    if (const auto env = yams::config::getenv_copy("YAMS_MCP_GREP_MAX_OUTPUT_BYTES");
        !env.empty()) {
        try {
            maxOutputBytes = std::max<size_t>(1024, static_cast<size_t>(std::stoul(env)));
        } catch (...) {
            spdlog::debug("Ignoring invalid YAMS_MCP_GREP_MAX_OUTPUT_BYTES value");
            maxOutputBytes = size_t{16} * 1024;
        }
    }
    out.outputMaxBytes = maxOutputBytes;
    auto estimateEscapedSize = [](const std::string& s) -> size_t {
        size_t outSize = 0;
        for (unsigned char ch : s) {
            outSize += 1;
            if (ch == '"' || ch == '\\' || ch < 0x20) {
                outSize += 1;
            }
        }
        return outSize;
    };
    size_t outputBytes = 0;
    std::unordered_set<std::string> seenFiles;
    size_t matchIdx = 0;
    for (const auto& m : r.matches) {
        ++matchIdx;
        if (!m.file.empty())
            seenFiles.insert(m.file);

        MCPGrepResponse::Match sm;
        sm.file = m.file;
        sm.hash = m.hash;
        sm.lineNumber = m.lineNumber;
        sm.lineText = m.line;
        sm.contextBefore = m.contextBefore;
        sm.contextAfter = m.contextAfter;
        sm.matchType = m.matchType;
        sm.confidence = m.confidence;
        sm.fileMatches = m.file.empty() ? 0 : fileMatchCounts[m.file];
        sm.matchId = (m.file.empty() ? std::string("unknown") : m.file) + ":" +
                     std::to_string(m.lineNumber) + ":" + std::to_string(matchIdx);
        out.matches.push_back(std::move(sm));

        std::string line;
        if (out.fileCount > 1 || req.withFilename) {
            if (!m.file.empty())
                line.append(m.file).append(":");
        }
        if (req.lineNumbers)
            line.append(std::to_string(m.lineNumber)).append(":");
        line.append(m.line).append("\n");

        const size_t escaped = estimateEscapedSize(line);
        if (outputBytes + escaped > maxOutputBytes) {
            out.outputTruncated = true;
            break;
        }
        oss << line;
        outputBytes += escaped;
    }
    if (out.fileCount == 0 && !seenFiles.empty()) {
        out.fileCount = seenFiles.size();
    }
    if (out.outputTruncated) {
        oss << "[truncated: output exceeded max bytes]\n";
    }
    out.output = oss.str();
    co_return out;
#endif
    }

    boost::asio::awaitable<Result<MCPRetrieveDocumentResponse>> MCPServer::handleRetrieveDocument(
        const MCPRetrieveDocumentRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "get is not supported on WASI build"};
#else
    if (req.version.has_value()) {
        if (*req.version < 1) {
            co_return Error{ErrorCode::InvalidArgument, "version must be >= 1"};
        }
        if (!req.hash.empty()) {
            co_return Error{ErrorCode::InvalidArgument,
                            "version cannot be combined with hash selector"};
        }
    }
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    // Convert MCP request to daemon request
    daemon::GetRequest daemon_req;
    daemon_req.hash = req.hash;
    daemon_req.name = req.name;
    daemon_req.byName = !req.name.empty();
    daemon_req.version = req.version.has_value() ? static_cast<uint64_t>(*req.version) : 0;
    daemon_req.outputPath = req.outputPath;
    daemon_req.showGraph = req.graph;
    daemon_req.graphDepth = req.depth;
    daemon_req.metadataOnly = !req.includeContent;
    daemon_req.acceptCompressed = true;

    // Resolve session-scoped document name when use_session or explicit session is requested
    if (!req.name.empty() && req.hash.empty() && !req.version.has_value() &&
        (req.useSession || !req.sessionName.empty())) {
        std::string sessionName;
        const bool explicitSession = !req.sessionName.empty();
        if (explicitSession) {
            sessionName = req.sessionName;
        } else if (req.useSession) {
            auto sessionSvc = app::services::makeSessionService(nullptr);
            sessionName = sessionSvc->current().value_or("");
        }

        if (!sessionName.empty()) {
            spdlog::debug("[MCP] get: resolving '{}' within session '{}'", req.name, sessionName);
            auto matchesTargetName = [&](const daemon::ListEntry& item) {
                if (item.hash.empty()) {
                    return false;
                }
                if (item.path == req.name || item.name == req.name) {
                    return true;
                }
                const std::string suffix = "/" + req.name;
                return item.path.size() > suffix.size() &&
                       item.path.compare(item.path.size() - suffix.size(), suffix.size(), suffix) ==
                           0;
            };

            daemon::ListRequest listReq;
            listReq.sessionId = sessionName;
            listReq.limit = 500;
            listReq.pathsOnly = false;
            auto listRes = co_await clientRes.value()->streamingList(listReq);
            std::string matchedHash;
            int64_t bestIndexed = -1;
            if (listRes) {
                for (const auto& item : listRes.value().items) {
                    if (matchesTargetName(item) && item.indexed >= bestIndexed) {
                        matchedHash = item.hash;
                        bestIndexed = item.indexed;
                    }
                }
            }

            // Fallback: check session include patterns if session_id metadata had no match
            if (matchedHash.empty()) {
                auto sessionSvc = app::services::makeSessionService(nullptr);
                auto pats = sessionSvc->activeIncludePatterns(sessionName);
                for (const auto& pat : pats) {
                    daemon::ListRequest patReq;
                    patReq.namePattern = pat;
                    patReq.limit = 500;
                    patReq.pathsOnly = false;
                    auto patRes = co_await clientRes.value()->streamingList(patReq);
                    if (patRes) {
                        for (const auto& item : patRes.value().items) {
                            if (matchesTargetName(item) && item.indexed >= bestIndexed) {
                                matchedHash = item.hash;
                                bestIndexed = item.indexed;
                            }
                        }
                    }
                }
            }

            if (!matchedHash.empty()) {
                daemon_req.hash = std::move(matchedHash);
                daemon_req.byName = false;
            } else if (explicitSession) {
                co_return Error{ErrorCode::NotFound, "Document '" + req.name +
                                                         "' not found in session '" + sessionName +
                                                         "'"};
            }
        }
    }

    // Use shared daemon client directly — avoids creating a new DaemonClient + sync bridge
    auto dres = co_await clientRes.value()->get(daemon_req);
    if (!dres)
        co_return dres.error();

    MCPRetrieveDocumentResponse mcp_response;
    const auto& resp = dres.value();
    mcp_response.hash = resp.hash;
    mcp_response.path = resp.path;
    mcp_response.name = resp.name;
    mcp_response.size = resp.size;
    mcp_response.mimeType = resp.mimeType;
    mcp_response.compressed = resp.compressed;
    mcp_response.compressionAlgorithm = resp.compressionAlgorithm;
    mcp_response.compressionLevel = resp.compressionLevel;
    mcp_response.uncompressedSize = resp.uncompressedSize;
    mcp_response.compressedCrc32 = resp.compressedCrc32;
    mcp_response.uncompressedCrc32 = resp.uncompressedCrc32;
    if (!resp.compressionHeader.empty()) {
        std::ostringstream oss;
        for (uint8_t byte : resp.compressionHeader) {
            oss << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(byte);
        }
        mcp_response.compressionHeader = oss.str();
    }
    if (resp.hasContent) {
        // DaemonClient decodes compressed transfers, so this is the document itself.
        mcp_response.content = resp.content;

        size_t maxContentBytes = size_t{32} * 1024;
        if (const auto env = yams::config::getenv_copy("YAMS_MCP_GET_MAX_CONTENT_BYTES");
            !env.empty()) {
            try {
                maxContentBytes = std::max<size_t>(1024, static_cast<size_t>(std::stoul(env)));
            } catch (...) {
                spdlog::debug("Ignoring invalid YAMS_MCP_GET_MAX_CONTENT_BYTES value");
                maxContentBytes = size_t{32} * 1024;
            }
        }
        mcp_response.contentMaxBytes = static_cast<uint64_t>(maxContentBytes);
        if (mcp_response.content.has_value()) {
            if (mcp_response.content->size() > maxContentBytes) {
                mcp_response.content->resize(maxContentBytes);
                mcp_response.contentTruncated = true;
            }
            mcp_response.contentBytes = static_cast<uint64_t>(mcp_response.content->size());
        }
    }
    mcp_response.metadata = resp.metadata;
    mcp_response.graphEnabled = resp.graphEnabled;
    for (const auto& rel : resp.related) {
        json relatedJson = {{"hash", rel.hash}, {"path", rel.path}, {"distance", rel.distance}};
        mcp_response.related.push_back(relatedJson);
    }
    co_return mcp_response;
#endif
    }

    boost::asio::awaitable<Result<MCPListDocumentsResponse>> MCPServer::handleListDocuments(
        const MCPListDocumentsRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "list is not supported on WASI build"};
#else
    if (auto ensure = ensureDaemonClient(); !ensure) {
        co_return ensure.error();
    }
    daemon::ListRequest daemon_req;
    // Map MCP filters to daemon ListRequest
    // Prioritize pattern, but fall back to name.
    if (!req.pattern.empty()) {
        auto normalized = yams::app::services::utils::normalizeLookupPath(req.pattern);
        if (normalized.changed && !normalized.hasWildcards) {
            daemon_req.namePattern = normalized.normalized;
        } else {
            daemon_req.namePattern = req.pattern;
        }
    } else if (!req.name.empty()) {
        auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(req.name);
        daemon_req.namePattern = resolved.pattern.empty() ? req.name : resolved.pattern;
    }
    if (req.useSession && daemon_req.namePattern.empty()) {
        auto sess = app::services::makeSessionService(nullptr);
        auto pats = sess->activeIncludePatterns(req.sessionName.empty()
                                                    ? std::optional<std::string>{}
                                                    : std::optional<std::string>{req.sessionName});
        if (!pats.empty()) {
            daemon_req.namePattern = pats.front();
        }
    }
    daemon_req.tags = req.tags;
    daemon_req.matchAllTags = req.matchAllTags;
    // Inject instance tag for session-scoped list
    if (req.useSession && !instanceId_.empty()) {
        daemon_req.tags.push_back("inst:" + instanceId_);
        daemon_req.matchAllTags = true;
    }
    daemon_req.fileType = req.type;
    daemon_req.mimeType = req.mime;
    daemon_req.extensions = req.extension;
    daemon_req.binaryOnly = req.binary;
    daemon_req.textOnly = req.text;
    daemon_req.pathsOnly = req.pathsOnly;
    daemon_req.showMetadata = req.includeMetadata;
    daemon_req.collection = req.collection;
    daemon_req.recentCount = req.recent > 0 ? req.recent : 0;
    daemon_req.limit = req.limit > 0 ? static_cast<size_t>(req.limit) : daemon_req.limit;
    daemon_req.offset = req.offset > 0 ? req.offset : 0;
    daemon_req.sortBy = req.sortBy.empty() ? daemon_req.sortBy : req.sortBy;
    daemon_req.reverse =
        (req.sortOrder == "asc") ? true : false; // ascending means reverse order in server
    daemon_req.showChanges = req.changes;
    if (!req.changeWindow.empty()) {
        daemon_req.changeWindow = req.changeWindow;
    }
    if (!req.since.empty()) {
        daemon_req.sinceTime = req.since;
    }
    if (!req.metadataFilters.empty()) {
        daemon_req.metadataFilters = req.metadataFilters;
    }

    // Propagate session to services/daemon via environment for this handler
    std::string sessionName;
    if (!req.sessionName.empty()) {
        sessionName = req.sessionName;
    } else if (req.useSession) {
        auto sessionSvc = app::services::makeSessionService(nullptr);
        sessionName = sessionSvc->current().value_or("");
    }
    if (!sessionName.empty()) {
        spdlog::debug("[MCP] list: using session '{}'", sessionName);
        daemon_req.sessionId = std::move(sessionName);
    }
    // Use shared daemon client directly — avoids creating a new DaemonClient + sync bridge
    // per request (was the primary cause of ~70x MCP list slowdown vs daemon IPC).
    auto dres = co_await daemon_client_->streamingList(daemon_req);
    if (!dres)
        co_return dres.error();
    MCPListDocumentsResponse out;
    const auto& lr = dres.value();
    out.total = lr.totalCount;
    out.queryInfo = lr.queryInfo;
    out.listStats = lr.listStats;
    for (const auto& item : lr.items) {
        json docJson;
        docJson["hash"] = item.hash;
        docJson["path"] = item.path;
        docJson["name"] = item.name;
        docJson["size"] = item.size;
        docJson["mime_type"] = item.mimeType;
        docJson["created"] = item.created;
        docJson["modified"] = item.modified;
        docJson["indexed"] = item.indexed;
        if (req.includeMetadata || !item.metadata.empty()) {
            json metadataObj = json::object();
            for (const auto& [k, v] : item.metadata) {
                if (k == "tag" || k.starts_with("tag:")) {
                    continue;
                }
                metadataObj[k] = v;
            }
            docJson["metadata"] = std::move(metadataObj);
        }
        // Synthetic tag when caller provided a concrete local file and it matches by suffix
        if (!req.name.empty()) {
            auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(req.name);
            if (resolved.isLocalFile && !item.path.empty()) {
                // If item.path ends with local abs path's filename, annotate
                try {
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    std::string base = std::filesystem::path(*resolved.absPath).filename().string();
                    if (std::filesystem::path(item.path).filename().string() == base) {
                        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                        docJson["local_input_file"] = *resolved.absPath;
                    }
                } catch (...) {
                    spdlog::debug("Unable to annotate local list input '{}'", req.name);
                }
            }
        }
        // Optional diff block when caller asked for it and provided a local file path
        if (req.includeDiff && !req.name.empty()) {
            auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(req.name);
            if (resolved.isLocalFile && resolved.absPath.has_value()) {
                try {
                    // Read local content (limit ~1MB)
                    std::ifstream ifs(*resolved.absPath);
                    if (ifs) {
                        std::string local((std::istreambuf_iterator<char>(ifs)),
                                          std::istreambuf_iterator<char>());
                        // Get indexed content via shared daemon client (not a throwaway service)
                        daemon::GetRequest greq;
                        greq.hash = item.hash;
                        greq.metadataOnly = false;
                        auto gr = co_await daemon_client_->get(greq);
                        if (gr) {
                            const auto& resp = gr.value();
                            yams::diff::UnifiedDiffOptions diffOpts;
                            diffOpts.labelA = "local";
                            diffOpts.labelB = "indexed";
                            auto diffRes =
                                yams::diff::computeUnifiedDiff(local, resp.content, diffOpts);
                            if (!diffRes.identical) {
                                std::vector<std::string> added;
                                std::vector<std::string> removed;
                                constexpr size_t maxShown = 200;
                                size_t shown = 0;
                                bool hitCap = false;
                                for (const auto& hunk : diffRes.hunks) {
                                    for (const auto& line : hunk.lines) {
                                        if (line.kind == yams::diff::DiffLine::Kind::Added) {
                                            if (shown < maxShown) {
                                                added.push_back(line.text);
                                                ++shown;
                                            } else {
                                                hitCap = true;
                                            }
                                        } else if (line.kind ==
                                                   yams::diff::DiffLine::Kind::Removed) {
                                            if (shown < maxShown) {
                                                removed.push_back(line.text);
                                                ++shown;
                                            } else {
                                                hitCap = true;
                                            }
                                        }
                                    }
                                }
                                constexpr size_t maxUnifiedBytes = 32768;
                                std::string unifiedText = diffRes.unifiedText;
                                if (unifiedText.size() > maxUnifiedBytes) {
                                    unifiedText.resize(maxUnifiedBytes);
                                    hitCap = true;
                                }
                                docJson["diff"] = json{{"added", added},
                                                       {"removed", removed},
                                                       {"binary", diffRes.binary},
                                                       {"truncated", diffRes.truncated || hitCap},
                                                       {"unified", std::move(unifiedText)}};
                            }
                        }
                    }
                } catch (...) {
                    spdlog::debug("Unable to build local list diff for '{}'", req.name);
                }
            }
        }
        out.documents.push_back(std::move(docJson));
    }
    co_return out;
#endif
    }

    boost::asio::awaitable<Result<MCPFileHistoryResponse>> MCPServer::handleFileHistory(
        const MCPFileHistoryRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "file_history is not supported on WASI build"};
#else
    const std::string filepath = yams::common::trimCopy(req.filepath);
    if (filepath.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Provide 'filepath' (or 'name') for file_history."};
    }

    if (auto ensure = ensureDaemonClient(); !ensure) {
        co_return ensure.error();
    }

    daemon::FileHistoryRequest dreq;
    dreq.filepath = filepath;

    auto dres = co_await daemon_client_->fileHistory(dreq);
    if (!dres) {
        co_return dres.error();
    }

    const auto& hist = dres.value();
    MCPFileHistoryResponse out;
    out.filepath = hist.filepath.empty() ? filepath : hist.filepath;
    out.found = hist.found;
    out.totalVersions = hist.totalVersions;
    out.message = hist.message;
    out.versions.reserve(hist.versions.size());
    for (const auto& v : hist.versions) {
        MCPFileHistoryResponse::VersionEntry entry;
        entry.version = v.version;
        entry.hash = v.hash;
        entry.snapshotId = v.snapshotId;
        entry.size = v.size;
        entry.indexed = v.indexedTimestamp;
        out.versions.push_back(std::move(entry));
    }
    co_return out;
#endif
    }

    boost::asio::awaitable<Result<MCPDiffResponse>> MCPServer::handleDiff(
        const MCPDiffRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "diff is not supported on WASI build"};
#else
    const std::string name = yams::common::trimCopy(req.name);
    const std::string hashA = yams::common::trimCopy(req.hashA);
    const std::string hashB = yams::common::trimCopy(req.hashB);

    const bool hasName = !name.empty();
    const bool hasHashA = !hashA.empty();
    const bool hasHashB = !hashB.empty();
    const bool hasAnyHash = hasHashA || hasHashB;

    if (!hasName && !hasAnyHash) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Provide either ('hash_a' and 'hash_b') or 'name' for diff."};
    }
    if (hasName && hasAnyHash) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Cannot mix 'name' with 'hash_a'/'hash_b' in diff."};
    }
    if (hasAnyHash && !(hasHashA && hasHashB)) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Both 'hash_a' and 'hash_b' are required for hash diff mode."};
    }
    if (hasAnyHash && (req.fromVersion.has_value() || req.toVersion.has_value())) {
        co_return Error{ErrorCode::InvalidArgument,
                        "'from_version' and 'to_version' cannot be used with 'hash_a'/'hash_b'."};
    }
    if (req.fromVersion.has_value() && *req.fromVersion < 1) {
        co_return Error{ErrorCode::InvalidArgument, "'from_version' must be >= 1."};
    }
    if (req.toVersion.has_value() && *req.toVersion < 1) {
        co_return Error{ErrorCode::InvalidArgument, "'to_version' must be >= 1."};
    }
    if (req.contextLines < 0 || req.contextLines > 10000) {
        co_return Error{ErrorCode::InvalidArgument, "'context_lines' must be between 0 and 10000."};
    }
    if (req.maxBytes < 1) {
        co_return Error{ErrorCode::InvalidArgument, "'max_bytes' must be >= 1."};
    }

    if (auto ensure = ensureDaemonClient(); !ensure) {
        co_return ensure.error();
    }

    auto fetchBlob =
        [this](const std::string& hash) -> boost::asio::awaitable<Result<std::string>> {
        daemon::GetRequest greq;
        greq.hash = hash;
        greq.raw = true;
        greq.extract = false;
        greq.metadataOnly = false;
        greq.includeContent = true;
        auto gres = co_await daemon_client_->get(greq);
        if (!gres) {
            co_return gres.error();
        }
        co_return gres.value().content;
    };

    std::string mode;
    std::string targetHashA;
    std::string targetHashB;
    std::string labelA;
    std::string labelB;
    json fromMeta;
    json toMeta;

    if (hasHashA && hasHashB) {
        mode = "hash";
        targetHashA = hashA;
        targetHashB = hashB;
        labelA = "a/" + hashA.substr(0, std::min<std::size_t>(hashA.size(), 12));
        labelB = "b/" + hashB.substr(0, std::min<std::size_t>(hashB.size(), 12));
        fromMeta = json{{"hash", hashA}};
        toMeta = json{{"hash", hashB}};
    } else {
        mode = "version";
        const bool isBareBasename =
            name.find('/') == std::string::npos && name.find('\\') == std::string::npos;
        if (isBareBasename) {
            daemon::ListRequest listReq;
            listReq.namePattern = name;
            listReq.pathsOnly = true;
            listReq.limit = 500;
            auto listRes = co_await daemon_client_->list(listReq);
            if (listRes) {
                std::set<std::string> distinctPaths;
                bool hasExactMatch = false;
                for (const auto& item : listRes.value().items) {
                    std::string normPath = !item.path.empty() ? item.path : item.name;
                    std::replace(normPath.begin(), normPath.end(), '\\', '/');
                    while (normPath.size() > 2 && normPath[0] == '.' && normPath[1] == '/') {
                        normPath.erase(0, 2);
                    }
                    if (normPath.empty()) {
                        continue;
                    }
                    if (normPath == name) {
                        hasExactMatch = true;
                        distinctPaths.insert(std::move(normPath));
                    } else if (normPath.size() > name.size() &&
                               normPath[normPath.size() - name.size() - 1] == '/' &&
                               normPath.compare(normPath.size() - name.size(), name.size(), name) ==
                                   0) {
                        distinctPaths.insert(std::move(normPath));
                    }
                }
                if (distinctPaths.size() > 1 && !hasExactMatch) {
                    std::string pathList;
                    for (const auto& p : distinctPaths) {
                        if (!pathList.empty()) {
                            pathList += ", ";
                        }
                        pathList += p;
                    }
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Ambiguous document name '" + name +
                                        "' matches multiple paths: " + pathList +
                                        ". Specify an exact path."};
                }
            }
        }

        daemon::FileHistoryRequest hreq;
        hreq.filepath = name;
        auto hres = co_await daemon_client_->fileHistory(hreq);
        if (!hres) {
            co_return hres.error();
        }
        const auto& history = hres.value();
        if (!history.found || history.versions.empty()) {
            co_return Error{ErrorCode::NotFound,
                            "No version history found for document '" + name + "'."};
        }

        auto versions = history.versions;
        const bool hasExplicitVersions = std::any_of(versions.begin(), versions.end(),
                                                     [](const auto& v) { return v.version > 0; });

        if (hasExplicitVersions) {
            std::stable_sort(versions.begin(), versions.end(),
                             [](const daemon::FileVersion& a, const daemon::FileVersion& b) {
                                 if (a.version != b.version) {
                                     return a.version < b.version;
                                 }
                                 if (a.indexedTimestamp != b.indexedTimestamp) {
                                     return a.indexedTimestamp < b.indexedTimestamp;
                                 }
                                 return a.hash < b.hash;
                             });
        } else {
            // Legacy responses without explicit version numbers: sort oldest-first by timestamp.
            bool anyDistinctTs = false;
            for (std::size_t i = 1; i < versions.size(); ++i) {
                if (versions[i].indexedTimestamp != versions[0].indexedTimestamp) {
                    anyDistinctTs = true;
                    break;
                }
            }
            if (anyDistinctTs) {
                std::stable_sort(versions.begin(), versions.end(),
                                 [](const daemon::FileVersion& a, const daemon::FileVersion& b) {
                                     return a.indexedTimestamp < b.indexedTimestamp;
                                 });
            }
        }

        // Deduplicate multi-snapshot rows that refer to the same (version, hash) so default
        // prev -> latest selection never diffs a version against itself.
        {
            std::vector<daemon::FileVersion> deduped;
            deduped.reserve(versions.size());
            if (hasExplicitVersions) {
                std::set<std::pair<int64_t, std::string>> seen;
                for (auto& v : versions) {
                    if (seen.emplace(v.version, v.hash).second) {
                        deduped.push_back(std::move(v));
                    }
                }
            } else {
                for (auto& v : versions) {
                    if (!deduped.empty() && deduped.back().hash == v.hash) {
                        continue;
                    }
                    deduped.push_back(std::move(v));
                }
            }
            versions = std::move(deduped);
        }

        auto effectiveVersion = [&](std::size_t idx) -> int64_t {
            if (hasExplicitVersions) {
                return versions[idx].version;
            }
            return static_cast<int64_t>(idx + 1);
        };

        auto findVersionIdx = [&](int64_t target) -> std::optional<std::size_t> {
            if (hasExplicitVersions) {
                // Strict explicit version match — never fall back to ordinal index on pruned gaps.
                for (std::size_t i = 0; i < versions.size(); ++i) {
                    if (versions[i].version == target) {
                        return i;
                    }
                }
                return std::nullopt;
            }
            if (target >= 1 && static_cast<std::size_t>(target) <= versions.size()) {
                return static_cast<std::size_t>(target - 1);
            }
            return std::nullopt;
        };

        auto formatAvailableVersions = [&]() -> std::string {
            std::string avail;
            for (std::size_t i = 0; i < versions.size(); ++i) {
                const int64_t ver = effectiveVersion(i);
                if (ver <= 0) {
                    continue;
                }
                if (!avail.empty()) {
                    avail += ", ";
                }
                avail += std::to_string(ver);
            }
            return avail;
        };

        std::size_t fromIdx = 0;
        std::size_t toIdx = 0;
        if (!req.fromVersion.has_value() && !req.toVersion.has_value()) {
            if (versions.size() < 2) {
                co_return Error{ErrorCode::InvalidArgument,
                                "Document '" + name + "' has only " +
                                    std::to_string(versions.size()) +
                                    " version(s); at least 2 versions are required to diff."};
            }
            fromIdx = versions.size() - 2;
            toIdx = versions.size() - 1;
        } else {
            if (req.toVersion.has_value()) {
                auto found = findVersionIdx(*req.toVersion);
                if (!found) {
                    co_return Error{ErrorCode::NotFound,
                                    "Version " + std::to_string(*req.toVersion) +
                                        " not found for document '" + name +
                                        "'; available versions: " + formatAvailableVersions()};
                }
                toIdx = *found;
            } else {
                toIdx = versions.size() - 1;
            }

            if (req.fromVersion.has_value()) {
                auto found = findVersionIdx(*req.fromVersion);
                if (!found) {
                    co_return Error{ErrorCode::NotFound,
                                    "Version " + std::to_string(*req.fromVersion) +
                                        " not found for document '" + name +
                                        "'; available versions: " + formatAvailableVersions()};
                }
                fromIdx = *found;
            } else {
                if (toIdx == 0) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "No previous version before version " +
                                        std::to_string(effectiveVersion(toIdx)) +
                                        " for document '" + name + "'."};
                }
                fromIdx = toIdx - 1;
            }
        }

        const auto& fromEntry = versions[fromIdx];
        const auto& toEntry = versions[toIdx];
        const int64_t fromVer = effectiveVersion(fromIdx);
        const int64_t toVer = effectiveVersion(toIdx);

        targetHashA = fromEntry.hash;
        targetHashB = toEntry.hash;
        labelA = "a/" + name + "@v" + std::to_string(fromVer);
        labelB = "b/" + name + "@v" + std::to_string(toVer);
        fromMeta = json{{"name", name},
                        {"hash", fromEntry.hash},
                        {"version", fromVer},
                        {"snapshot_id", fromEntry.snapshotId}};
        toMeta = json{{"name", name},
                      {"hash", toEntry.hash},
                      {"version", toVer},
                      {"snapshot_id", toEntry.snapshotId}};
    }

    auto contentARes = co_await fetchBlob(targetHashA);
    if (!contentARes) {
        co_return contentARes.error();
    }
    auto contentBRes = co_await fetchBlob(targetHashB);
    if (!contentBRes) {
        co_return contentBRes.error();
    }

    yams::diff::UnifiedDiffOptions diffOpts;
    diffOpts.contextLines = static_cast<std::size_t>(req.contextLines);
    diffOpts.labelA = std::move(labelA);
    diffOpts.labelB = std::move(labelB);

    auto diffRes =
        yams::diff::computeUnifiedDiff(contentARes.value(), contentBRes.value(), diffOpts);

    MCPDiffResponse out;
    out.mode = std::move(mode);
    out.from = std::move(fromMeta);
    out.to = std::move(toMeta);
    out.identical = diffRes.identical;
    out.binary = diffRes.binary;
    out.additions = diffRes.additions;
    out.deletions = diffRes.deletions;
    out.truncated = diffRes.truncated;
    out.unified = std::move(diffRes.unifiedText);

    const std::size_t maxBytes = static_cast<std::size_t>(req.maxBytes);
    if (out.unified.size() > maxBytes) {
        std::size_t cut = maxBytes;
        while (cut > 0 && (static_cast<unsigned char>(out.unified[cut]) & 0xC0u) == 0x80u) {
            --cut;
        }
        out.unified.resize(cut);
        out.truncated = true;
    }

    std::size_t hunkBytes = 0;
    bool hunksTruncated = false;
    out.hunks.reserve(diffRes.hunks.size());
    for (const auto& hunk : diffRes.hunks) {
        std::size_t hunkCost = 0;
        for (const auto& line : hunk.lines) {
            hunkCost += line.text.size() + 32;
        }
        if (hunkCost > maxBytes || hunkBytes > maxBytes - hunkCost) {
            hunksTruncated = true;
            break;
        }
        hunkBytes += hunkCost;
        json linesArr = json::array();
        for (const auto& line : hunk.lines) {
            const char* kindStr = "context";
            if (line.kind == yams::diff::DiffLine::Kind::Added) {
                kindStr = "added";
            } else if (line.kind == yams::diff::DiffLine::Kind::Removed) {
                kindStr = "removed";
            }
            linesArr.push_back(json{{"kind", kindStr},
                                    {"text", line.text},
                                    {"old_line", line.oldLine},
                                    {"new_line", line.newLine}});
        }
        if (!linesArr.empty()) {
            out.hunks.push_back(json{{"old_start", hunk.oldStart},
                                     {"old_count", hunk.oldCount},
                                     {"new_start", hunk.newStart},
                                     {"new_count", hunk.newCount},
                                     {"lines", std::move(linesArr)}});
        }
    }
    if (hunksTruncated) {
        out.truncated = true;
    }

    co_return out;
#endif
    }

} // namespace yams::mcp
