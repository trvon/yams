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
#include <sstream>
#include <unordered_map>
#include <unordered_set>

namespace yams::mcp {

namespace {
#if !defined(YAMS_WASI)
MCPDownloadJobResponse makeMcpDownloadJobResponse(const yams::daemon::DownloadResponse& resp) {
    MCPDownloadJobResponse out;
    out.jobId = resp.jobId;
    out.state = resp.state;
    out.success = resp.success;
    out.url = resp.url;
    out.hash = resp.hash;
    out.storedPath = resp.localPath;
    out.sizeBytes = resp.size;
    out.createdAtMs = resp.createdAtMs;
    out.updatedAtMs = resp.updatedAtMs;
    out.error = resp.error;
    return out;
}
#endif
} // namespace

boost::asio::awaitable<Result<MCPDownloadResponse>>
MCPServer::handleDownload(const MCPDownloadRequest& req) {
#if defined(YAMS_WASI)
    (void)req;
    co_return Error{ErrorCode::NotSupported, "download is not supported on WASI build"};
#else
    const auto verboseValue = yams::config::getenv_copy("YAMS_POOL_VERBOSE");
    const bool verbose = !verboseValue.empty() && verboseValue != "0" && verboseValue != "false";
    if (verbose) {
        spdlog::debug("[MCP] download: url='{}' post_index={} store_only={} export='{}'", req.url,
                      req.postIndex, req.storeOnly, req.exportPath);
    }
    // Perform download locally using downloader manager (store into CAS), then optionally
    // post-index.
    MCPDownloadResponse mcp_response;

    // Build downloader request from MCP request
    yams::downloader::DownloadRequest dreq;
    dreq.url = req.url;
    dreq.concurrency = std::max(1, req.concurrency);
    dreq.chunkSizeBytes = req.chunkSizeBytes;
    dreq.timeout = std::chrono::milliseconds{req.timeoutMs};
    dreq.resume = req.resume;
    dreq.followRedirects = req.followRedirects;
    dreq.storeOnly = req.storeOnly;

    // Optional proxy
    if (!req.proxy.empty()) {
        dreq.proxy = req.proxy;
    }

    // Optional export path (only honored when not storeOnly)
    if (!req.exportPath.empty()) {
        dreq.exportPath = std::filesystem::path(req.exportPath);
    }

    // Overwrite policy
    if (req.overwrite == "always") {
        dreq.overwrite = yams::downloader::OverwritePolicy::Always;
    } else if (req.overwrite == "if-different-etag") {
        dreq.overwrite = yams::downloader::OverwritePolicy::IfDifferentEtag;
    } else {
        dreq.overwrite = yams::downloader::OverwritePolicy::Never;
    }

    // Headers
    for (const auto& h : req.headers) {
        auto pos = h.find(':');
        if (pos != std::string::npos) {
            yams::downloader::Header hdr;
            hdr.name = std::string(h.begin(), h.begin() + static_cast<std::ptrdiff_t>(pos));
            // skip possible space after colon
            std::string val = h.substr(pos + 1);
            if (!val.empty() && val.front() == ' ')
                val.erase(0, 1);
            hdr.value = std::move(val);
            dreq.headers.push_back(std::move(hdr));
        }
    }

    // Expected checksum (format "algo:hex")
    if (!req.checksum.empty()) {
        auto colon = req.checksum.find(':');
        if (colon != std::string::npos) {
            std::string algo = req.checksum.substr(0, colon);
            std::string hex = req.checksum.substr(colon + 1);
            yams::downloader::Checksum sum;
            if (algo == "sha256") {
                sum.algo = yams::downloader::HashAlgo::Sha256;
            } else if (algo == "sha512") {
                sum.algo = yams::downloader::HashAlgo::Sha512;
            } else if (algo == "md5") {
                sum.algo = yams::downloader::HashAlgo::Md5;
            }
            sum.hex = std::move(hex);
            dreq.checksum = std::move(sum);
        }
    }

    // Construct manager with defaults from config (fallback to request values)
    yams::downloader::StorageConfig storage{};
    yams::downloader::DownloaderConfig cfg{};

    // Read config and storage paths from the same immutable runtime-path snapshot.
    auto runtimePaths = yams::config::resolve_runtime_paths();
    if (!runtimePaths) {
        co_return runtimePaths.error();
    }
    for (const auto& diagnostic : runtimePaths.value().diagnostics) {
        spdlog::warn("MCP runtime path policy: {}", diagnostic);
    }
    std::filesystem::path resolvedDataRoot = runtimePaths.value().dataDir.value;
    try {
        namespace fs = std::filesystem;
        const fs::path& configPath = runtimePaths.value().configFile.value;

        const auto toml = yams::config::parse_simple_toml(configPath);

        // Downloader defaults from config.
        if (auto value = toml.find("downloader.default_concurrency"); value != toml.end()) {
            try {
                cfg.defaultConcurrency = std::stoi(value->second);
            } catch (...) {
                spdlog::debug("Ignoring invalid downloader.default_concurrency");
            }
        }
        if (auto value = toml.find("downloader.default_chunk_size_bytes"); value != toml.end()) {
            try {
                cfg.defaultChunkSizeBytes = static_cast<std::size_t>(std::stoull(value->second));
            } catch (...) {
                spdlog::debug("Ignoring invalid downloader.default_chunk_size_bytes");
            }
        }
        if (auto value = toml.find("downloader.default_timeout_ms"); value != toml.end()) {
            try {
                cfg.defaultTimeout = std::chrono::milliseconds(std::stoll(value->second));
            } catch (...) {
                spdlog::debug("Ignoring invalid downloader.default_timeout_ms");
            }
        }
        if (auto value = toml.find("downloader.follow_redirects"); value != toml.end()) {
            cfg.followRedirects = (value->second == "true");
        }
        if (auto value = toml.find("downloader.resume"); value != toml.end()) {
            cfg.resume = (value->second == "true");
        }
        if (auto value = toml.find("downloader.store_only"); value != toml.end()) {
            cfg.storeOnly = (value->second == "true");
        }
        if (auto value = toml.find("downloader.max_file_bytes"); value != toml.end()) {
            try {
                cfg.maxFileBytes = static_cast<std::uint64_t>(std::stoull(value->second));
            } catch (...) {
                spdlog::debug("Ignoring invalid downloader.max_file_bytes");
            }
        }

        // Allow explicit overrides via [storage] objects_dir/staging_dir.
        fs::path objectsDir;
        fs::path stagingDir;
        if (auto value = toml.find("storage.objects_dir");
            value != toml.end() && !value->second.empty()) {
            objectsDir = fs::path(value->second);
        }
        if (auto value = toml.find("storage.staging_dir");
            value != toml.end() && !value->second.empty()) {
            stagingDir = fs::path(value->second);
        }
        if (objectsDir.empty())
            objectsDir = resolvedDataRoot / "storage" / "objects";
        if (stagingDir.empty())
            stagingDir = resolvedDataRoot / "storage" / "staging";

        // Relative storage paths in config are resolved against data root.
        if (!resolvedDataRoot.empty()) {
            if (!objectsDir.empty() && objectsDir.is_relative()) {
                objectsDir = resolvedDataRoot / objectsDir;
            }
            if (!stagingDir.empty() && stagingDir.is_relative()) {
                stagingDir = resolvedDataRoot / stagingDir;
            }
        }
        storage.objectsDir = std::move(objectsDir);
        storage.stagingDir = std::move(stagingDir);

    } catch (...) {
        spdlog::debug("Unable to parse downloader runtime configuration; using defaults");
    }

    // Apply request-level overrides (request has priority)
    if (dreq.concurrency > 0)
        cfg.defaultConcurrency = dreq.concurrency;
    if (dreq.chunkSizeBytes > 0)
        cfg.defaultChunkSizeBytes = dreq.chunkSizeBytes;
    if (dreq.timeout.count() > 0)
        cfg.defaultTimeout = dreq.timeout;
    cfg.followRedirects = dreq.followRedirects;
    cfg.resume = dreq.resume;
    cfg.storeOnly = dreq.storeOnly;

    // Align downloader CAS root with daemon content store root so returned hashes are
    // retrievable by daemon get/cat operations.
    try {
        auto sres = co_await fetchDaemonStatus(DaemonStatusFetchMode::BestEffort);
        if (sres && sres.value()) {
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            const auto& s = *sres.value();
            if (!s.contentStoreRoot.empty()) {
                namespace fs = std::filesystem;
                storage.objectsDir = fs::path(s.contentStoreRoot);
                if (storage.stagingDir.empty()) {
                    storage.stagingDir = fs::path(s.contentStoreRoot).parent_path() / "staging";
                }
                if (verbose) {
                    spdlog::debug("[MCP] download: using daemon content store root for CAS: '{}'",
                                  storage.objectsDir.string());
                }
            }
        }
    } catch (...) {
        spdlog::debug("Unable to align download storage with daemon status");
    }

    // Resolve and ensure staging directory exists to avoid regression
    try {
        namespace fs = std::filesystem;
        auto ensure_dir = [](const fs::path& p) -> bool {
            if (p.empty())
                return false;
            std::error_code ec;
            yams::common::ensureDirectories(p);
            return !ec && fs::exists(p);
        };

        if (storage.stagingDir.empty()) {
            storage.stagingDir = yams::config::get_state_dir() / "staging";
        }

        // Resolve late relative staging path against data root if available.
        if (storage.stagingDir.is_relative() && !resolvedDataRoot.empty()) {
            storage.stagingDir = resolvedDataRoot / storage.stagingDir;
        }

        if (!ensure_dir(storage.stagingDir)) {
            // Harden against invalid/unwritable config by falling back to a known writable root.
            fs::path fallbackStaging;
            if (!resolvedDataRoot.empty()) {
                fallbackStaging = resolvedDataRoot / "storage" / "staging";
            }
            if (fallbackStaging.empty()) {
                fallbackStaging = yams::config::get_state_dir() / "staging";
            }
            if (!ensure_dir(fallbackStaging)) {
                co_return Error{ErrorCode::InternalError,
                                std::string("Failed to create staging dir: ") +
                                    storage.stagingDir.string()};
            }
            if (verbose) {
                spdlog::warn("[MCP] download: configured staging dir '{}' is not writable; "
                             "falling back to '{}'",
                             storage.stagingDir.string(), fallbackStaging.string());
            }
            storage.stagingDir = std::move(fallbackStaging);
        }

        // Optionally ensure objectsDir if provided
        if (!storage.objectsDir.empty()) {
            (void)ensure_dir(storage.objectsDir);
        }
    } catch (const std::exception& e) {
        co_return Error{ErrorCode::InternalError,
                        std::string("Failed to prepare staging dir: ") + e.what()};
    }

    if (verbose) {
        spdlog::debug("[MCP] download: starting manager (conc={}, chunk={}, timeout_ms={}, "
                      "follow_redirects={}, resume={}, store_only={})",
                      cfg.defaultConcurrency, cfg.defaultChunkSizeBytes, cfg.defaultTimeout.count(),
                      cfg.followRedirects, cfg.resume, cfg.storeOnly);
        spdlog::debug("[MCP] download: staging_dir='{}' objects_dir='{}'",
                      storage.stagingDir.string(), storage.objectsDir.string());
    }
    auto manager = yams::downloader::makeDownloadManager(storage, cfg);
    auto dlRes = manager->download(dreq);
    if (!dlRes.ok()) {
        if (verbose) {
            spdlog::debug("[MCP] download: failed for url='{}' error='{}'", req.url,
                          dlRes.error().message);
        }
        co_return Error{ErrorCode::InternalError, dlRes.error().message};
    }

    const auto& final = dlRes.value();
    mcp_response.url = final.url;
    mcp_response.hash = final.hash;
    mcp_response.storedPath = final.storedPath.string();
    mcp_response.sizeBytes = final.sizeBytes;
    mcp_response.success = final.success;
    mcp_response.httpStatus = final.httpStatus;
    mcp_response.etag = final.etag;
    mcp_response.lastModified = final.lastModified;
    mcp_response.checksumOk = final.checksumOk;
    mcp_response.contentType = final.contentType;
    mcp_response.suggestedName = final.suggestedName;

    if (verbose) {
        spdlog::debug(
            "[MCP] download: success url='{}' hash='{}' stored='{}' size={} http={} etag='{}' "
            "lm='{}' checksum_ok={}",
            mcp_response.url, mcp_response.hash, mcp_response.storedPath, mcp_response.sizeBytes,
            (mcp_response.httpStatus ? *mcp_response.httpStatus : 0),
            (mcp_response.etag ? *mcp_response.etag : ""),
            (mcp_response.lastModified ? *mcp_response.lastModified : ""),
            (mcp_response.checksumOk ? (*mcp_response.checksumOk ? "true" : "false") : "n/a"));
    }
    // Optionally post-index the artifact via daemon
    // Optionally post-index the artifact via daemon
    if (mcp_response.success && req.postIndex) {
        if (verbose) {
            spdlog::debug("[MCP] post-index: starting for path='{}' collection='{}' "
                          "snapshot_id='{}' snapshot_label='{}'",
                          mcp_response.storedPath, req.collection, req.snapshotId,
                          req.snapshotLabel);
        }
        daemon::AddDocumentRequest addReq;
        // Resolve stored path to absolute under daemon-resolved content store root if relative
        std::filesystem::path absPath = std::filesystem::path(mcp_response.storedPath);
        if (absPath.is_relative()) {
            std::filesystem::path baseDir;
            try {
                auto sres = co_await fetchDaemonStatus(DaemonStatusFetchMode::BestEffort);
                if (sres && sres.value()) {
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    const auto& s = *sres.value();
                    if (!s.contentStoreRoot.empty()) {
                        baseDir = std::filesystem::path(s.contentStoreRoot).parent_path();
                    }
                }
            } catch (...) {
                spdlog::debug("Unable to resolve daemon content-store root for post-index");
            }
            if (baseDir.empty()) {
                baseDir = resolvedDataRoot;
            }
            absPath = baseDir / absPath;
        }
        std::error_code canonEc;
        auto canonPath = std::filesystem::weakly_canonical(absPath, canonEc);
        if (!canonEc && !canonPath.empty()) {
            absPath = std::move(canonPath);
        }
        if (verbose) {
            spdlog::debug("[MCP] post-index: resolved stored path: '{}' -> '{}'",
                          mcp_response.storedPath, absPath.string());
        }
        addReq.path = absPath.string(); // normalized absolute path

        // Preserve a human-friendly name for name-based retrieval
        // Prefer Content-Disposition filename when available; fallback to URL basename
        try {
            std::string fname;
            if (final.suggestedName && !final.suggestedName->empty()) {
                fname = *final.suggestedName;
            } else {
                auto lastSlash = req.url.find_last_of('/');
                fname = (lastSlash == std::string::npos) ? req.url : req.url.substr(lastSlash + 1);
                auto q = fname.find('?');
                if (q != std::string::npos) {
                    fname.resize(q);
                }
            }
            if (fname.empty())
                fname = "downloaded_file";
            addReq.name = std::move(fname);
        } catch (...) {
            addReq.name = "downloaded_file";
        }
        if (final.contentType && !final.contentType->empty()) {
            addReq.mimeType = *final.contentType;
        }
        addReq.collection = req.collection;
        addReq.snapshotId = req.snapshotId;
        addReq.snapshotLabel = req.snapshotLabel;

        // Tags and metadata enrichment
        // 1) Default tag
        addReq.tags.clear();
        addReq.tags.push_back("downloaded");

        // 2) Derived tags: host:..., scheme:..., status:2xx/4xx/5xx
        auto extract_host = [](const std::string& url) -> std::string {
            auto p = url.find("://");
            if (p == std::string::npos)
                return {};
            auto rest = url.substr(p + 3);
            auto slash = rest.find('/');
            return (slash == std::string::npos) ? rest : rest.substr(0, slash);
        };
        auto extract_scheme = [](const std::string& url) -> std::string {
            auto p = url.find("://");
            return (p == std::string::npos) ? std::string{} : url.substr(0, p);
        };
        auto host = extract_host(req.url);
        auto scheme = extract_scheme(req.url);
        if (!host.empty())
            addReq.tags.push_back("host:" + host);
        if (!scheme.empty())
            addReq.tags.push_back("scheme:" + scheme);
        if (mcp_response.httpStatus) {
            int code = *mcp_response.httpStatus;
            std::string bucket = (code >= 200 && code < 300)   ? "2xx"
                                 : (code >= 400 && code < 500) ? "4xx"
                                                               : "5xx";
            addReq.tags.push_back("status:" + bucket);
        }

        // Include user tags at the end
        for (const auto& t : req.tags)
            addReq.tags.push_back(t);

        // 3) Provenance metadata
        addReq.metadata["extract_text"] = "true";
        addReq.metadata["raw_content"] = "false";
        addReq.metadata["source_url"] = req.url;
        if (mcp_response.httpStatus)
            addReq.metadata["http_status"] = std::to_string(*mcp_response.httpStatus);
        if (mcp_response.etag)
            addReq.metadata["etag"] = *mcp_response.etag;
        if (mcp_response.lastModified)
            addReq.metadata["last_modified"] = *mcp_response.lastModified;
        if (mcp_response.checksumOk)
            addReq.metadata["checksum_ok"] = *mcp_response.checksumOk ? "true" : "false";
        // RFC3339-like timestamp (best-effort)
        {
            auto now = std::chrono::system_clock::now();
            auto t = std::chrono::system_clock::to_time_t(now);
            std::tm localTime{};
#ifdef _WIN32
            const bool converted = localtime_s(&localTime, &t) == 0;
#else
            const bool converted = localtime_r(&t, &localTime) != nullptr;
#endif
            if (converted) {
                std::stringstream ss;
                ss << std::put_time(&localTime, "%FT%T%z");
                addReq.metadata["downloaded_at"] = ss.str();
            }
        }
        // Merge user metadata
        for (const auto& [k, v] : req.metadata)
            addReq.metadata[k] = v;

        // Call daemon to add/index the downloaded document via ingestion service
        app::services::AddOptions postOpts;
        postOpts.path = std::move(addReq.path);
        postOpts.name = std::move(addReq.name);
        postOpts.tags = std::move(addReq.tags);
        postOpts.metadata = std::move(addReq.metadata);
        postOpts.collection = std::move(addReq.collection);
        postOpts.snapshotId = std::move(addReq.snapshotId);
        postOpts.snapshotLabel = std::move(addReq.snapshotLabel);
        postOpts.noEmbeddings = addReq.noEmbeddings;
        postOpts.retries = 2;
        postOpts.timeoutMs = 30000;
        postOpts.backoffMs = 250;
        auto addres = co_await ingestion_svc_->addViaDaemonAsync(postOpts);
        if (!addres) {
            if (addres.error().code == ErrorCode::NotInitialized ||
                addres.error().code == ErrorCode::InvalidState) {
                spdlog::warn("[MCP] post-index: daemon not ready for path='{}' error='{}'",
                             addReq.path, addres.error().message);
            } else {
                spdlog::error("[MCP] post-index: daemon add failed for path='{}' error='{}'",
                              addReq.path, addres.error().message);
            }
            mcp_response.indexed = false;
            // Do not expose downloader-local hash as retrievable when indexing failed.
            // Agents commonly follow download -> get(hash); returning a non-indexed hash causes
            // repeated "File not found" lookups in daemon CAS.
            mcp_response.hash.clear();
        } else {
            mcp_response.indexed = true;
            const auto& addok = addres.value();
            spdlog::info("[MCP] post-index: indexed path='{}' hash='{}'", addReq.path, addok.hash);
            mcp_response.hash = addok.hash;
        }
    }

    co_return mcp_response;
}

#endif

    boost::asio::awaitable<Result<MCPDownloadJobsResponse>> MCPServer::handleDownloadJobs(
        const MCPDownloadJobsRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "download_jobs is not supported on WASI build"};
#else
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto* client = clientRes.value();

    MCPDownloadJobsResponse out;
    out.action = req.action;

    if ((req.action == "status" || req.action == "cancel") && req.jobId.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "job_id is required for action '" + req.action + "'"};
    }

    if (req.action == "status") {
        auto dres = co_await client->downloadStatus(yams::daemon::DownloadStatusRequest{req.jobId});
        if (!dres)
            co_return dres.error();
        out.job = makeMcpDownloadJobResponse(dres.value());
    } else if (req.action == "list") {
        auto dres = co_await client->listDownloadJobs(yams::daemon::ListDownloadJobsRequest{});
        if (!dres)
            co_return dres.error();
        out.jobs.reserve(dres.value().jobs.size());
        for (const auto& job : dres.value().jobs) {
            out.jobs.push_back(makeMcpDownloadJobResponse(job));
        }
    } else if (req.action == "cancel") {
        auto dres =
            co_await client->cancelDownloadJob(yams::daemon::CancelDownloadJobRequest{req.jobId});
        if (!dres)
            co_return dres.error();
        out.job = makeMcpDownloadJobResponse(dres.value());
    } else {
        co_return Error{ErrorCode::InvalidArgument, "Unknown action: " + req.action};
    }

    co_return out;
#endif
    }

    boost::asio::awaitable<Result<MCPStatsResponse>> MCPServer::handleGetStats(
        const MCPStatsRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        co_return Error{ErrorCode::NotSupported, "stats is not supported on WASI build"};
#else
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto* client = clientRes.value();
    daemon::GetStatsRequest daemon_req;
    daemon_req.showFileTypes = req.fileTypes;
    daemon_req.detailed = req.verbose;
    auto dres = co_await client->getStats(daemon_req);
    if (!dres)
        co_return dres.error();
    MCPStatsResponse out;
    const auto& resp = dres.value();
    out.totalObjects = resp.totalDocuments;
    out.totalBytes = resp.totalSize;
    out.uniqueHashes = resp.additionalStats.count("unique_hashes")
                           ? std::stoull(resp.additionalStats.at("unique_hashes"))
                           : 0;
    out.deduplicationSavings = resp.additionalStats.count("deduplicated_bytes")
                                   ? std::stoull(resp.additionalStats.at("deduplicated_bytes"))
                                   : 0;
    for (const auto& [key, value] : resp.documentsByType) {
        json ftJson;
        ftJson["extension"] = key;
        ftJson["count"] = value;
        out.fileTypes.push_back(ftJson);
    }
    out.additionalStats = resp.additionalStats;
    co_return out;
#endif
    }

    boost::asio::awaitable<Result<MCPStatusResponse>> MCPServer::handleGetStatus(
        const MCPStatusRequest& req) {
#if defined(YAMS_WASI)
        (void)req;
        MCPStatusResponse out;
        out.running = true;
        out.ready = true;
        out.overallStatus = "wasi";
        out.lifecycleState = "in_process";
        out.lastError = "";
        out.version = "";
        out.uptimeSeconds = 0;
        out.requestsProcessed = 0;
        out.activeConnections = 0;
        out.memoryUsageMb = 0;
        out.cpuUsagePercent = 0.0;
        out.counters = json::object();
        out.readinessStates = json::object();
        out.initProgress = json::object();
        co_return out;
#else
    (void)req;
    auto sres = co_await fetchDaemonStatus(DaemonStatusFetchMode::Required);
    if (!sres)
        co_return sres.error();
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    const auto& s = *sres.value();
    MCPStatusResponse out;
    out.running = s.running;
    out.ready = s.ready;
    out.overallStatus = s.overallStatus;
    out.lifecycleState = s.lifecycleState;
    out.lastError = s.lastError;
    out.version = s.version;
    out.uptimeSeconds = s.uptimeSeconds;
    out.requestsProcessed = s.requestsProcessed;
    out.activeConnections = s.activeConnections;
    out.memoryUsageMb = s.memoryUsageMb;
    out.cpuUsagePercent = s.cpuUsagePercent;
    out.counters = s.requestCounts;
    out.readinessStates = s.readinessStates;
    out.initProgress = s.initProgress;
    co_return out;
#endif
    }

#if !defined(YAMS_WASI)

    boost::asio::awaitable<Result<MCPDoctorResponse>> MCPServer::handleDoctor(
        const MCPDoctorRequest& req) {
        (void)req;
        // Resolve socket and probe connectivity first so we can return structured info even if
        // daemon is unreachable.
        const auto& sock = daemon_client_config_.socketPath;
        if (sock.empty()) {
            try {
                daemon_client_config_.socketPath =
                    yams::daemon::socket_utils::resolve_socket_path_config_first();
            } catch (...) {
                spdlog::debug("Unable to resolve daemon socket for doctor response");
            }
        }
        bool socketExists = false;
        bool connectable = false;
        try {
            std::error_code ec;
            socketExists = !sock.empty() && std::filesystem::exists(sock, ec) && !ec;
            auto exec = co_await boost::asio::this_coro::executor;
            boost::asio::local::stream_protocol::socket probe(exec);
            if (!sock.empty()) {
                boost::system::error_code bec;
                // NOLINTNEXTLINE(bugprone-unused-return-value): result is in ec
                (void)probe.connect(boost::asio::local::stream_protocol::endpoint(sock.string()),
                                    bec);
                connectable = !bec;
                boost::system::error_code closeError;
                // NOLINTNEXTLINE(bugprone-unused-return-value): result is in ec
                (void)probe.close(closeError);
            }
        } catch (...) {
            spdlog::debug("Unable to probe daemon socket for doctor response");
        }

        // Try daemon status; tolerate failure and still return a response with diagnostics
        yams::daemon::StatusResponse s{};
        bool haveStatus = false;
        if (auto sres = co_await fetchDaemonStatus(DaemonStatusFetchMode::BestEffort);
            sres && sres.value()) {
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            s = std::move(*sres.value());
            haveStatus = true;
        }

        MCPDoctorResponse out;
        std::vector<std::string> issues;
        json details;
        details["overallStatus"] = haveStatus ? std::move(s.overallStatus) : std::string("unknown");
        details["lifecycleState"] =
            haveStatus ? std::move(s.lifecycleState) : std::string("unknown");
        details["lastError"] = haveStatus ? std::move(s.lastError) : std::string("unreachable");
        if (haveStatus)
            details["readiness"] = s.readinessStates;
        if (haveStatus)
            details["counters"] = s.requestCounts;
        details["socketPath"] = sock.empty() ? std::string("") : sock.string();
        details["socketExists"] = socketExists;
        details["connectable"] = connectable;

        if (!haveStatus || !s.running) {
            issues.push_back("daemon_not_running");
        }
        if (haveStatus && !s.ready) {
            issues.push_back("daemon_not_ready");
            for (const auto& [k, v] : s.readinessStates) {
                if (!v)
                    issues.push_back(std::string("subsystem_not_ready:") + k);
            }
        }
        if (haveStatus && s.requestCounts.count("post_ingest_queued") &&
            s.requestCounts.at("post_ingest_queued") > 1000) {
            issues.push_back("post_ingest_backlog_high");
        }
        if (haveStatus && s.requestCounts.count("worker_queued") &&
            s.requestCounts.at("worker_queued") > 1000) {
            issues.push_back("worker_queue_high");
        }
        if (haveStatus && s.readinessStates.count("vector_embeddings_available") &&
            !s.readinessStates.at("vector_embeddings_available")) {
            issues.push_back("vector_embeddings_unavailable");
        }

        // Suggestions
        std::vector<std::string> suggestions;
        for (const auto& iss : issues) {
            if (iss == "vector_embeddings_unavailable") {
                suggestions.push_back("Load or initialize an embedding model; check plugins and "
                                      "model provider logs.");
            } else if (iss.rfind("subsystem_not_ready:", 0) == 0) {
                suggestions.push_back("Review logs for the listed subsystem and ensure "
                                      "dependencies are initialized.");
            } else if (iss == "post_ingest_backlog_high") {
                suggestions.push_back("Increase post-ingest threads via TuneAdvisor or pause adds "
                                      "until the queue drains.");
            } else if (iss == "worker_queue_high") {
                suggestions.push_back(
                    "Reduce parallel requests or increase worker threads via TuneAdvisor.");
            } else if (iss == "daemon_not_ready") {
                suggestions.push_back(
                    "Wait for initialization to complete or investigate lifecycle lastError.");
            } else if (iss == "daemon_not_running") {
                suggestions.push_back("Start or restart the daemon.");
            }
        }

        // Build summary
        std::string summary;
        if (issues.empty()) {
            summary = "All systems nominal.";
        } else {
            summary = std::to_string(issues.size()) + " issue(s) detected.";
        }
        details["suggestions"] = suggestions;
        out.summary = std::move(summary);
        out.issues = std::move(issues);
        out.details = std::move(details);
        co_return out;
    }

#endif

} // namespace yams::mcp
