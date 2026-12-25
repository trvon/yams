#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/core/uuid.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#if !defined(YAMS_WASI)
#include "mcp_retrieval_options.h"

#include <yams/api/content_store.h>
#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/metadata/metadata_repository.h>
#endif

#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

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
MCPUpdateMetadataResponse
makeUpdateMetadataResponse(const yams::daemon::UpdateDocumentResponse& ur) {
    MCPUpdateMetadataResponse out;
    out.success = ur.metadataUpdated || ur.tagsUpdated || ur.contentUpdated;
    out.updated = out.success ? 1 : 0;
    out.matched = 1;
    if (!ur.hash.empty()) {
        out.updatedHashes.push_back(ur.hash);
    }
    out.message = out.success ? "Update successful" : "No changes applied";
    return out;
}

MCPUpdateMetadataResponse makeDryRunUpdateMetadataResponse(std::size_t matched) {
    MCPUpdateMetadataResponse out;
    out.success = true;
    out.matched = matched;
    out.updated = 0;
    out.message = "Dry-run: would update " + std::to_string(matched) + " document(s)";
    return out;
}

json makeSnapshotJson(const yams::daemon::SnapshotInfo& snap) {
    return json{{"id", snap.id},
                {"label", snap.label},
                {"created_at", snap.createdAt},
                {"document_count", snap.documentCount}};
}
#endif
} // namespace

boost::asio::awaitable<Result<MCPStoreDocumentResponse>>
MCPServer::handleStoreDocument(const MCPStoreDocumentRequest& req) {
#if defined(YAMS_WASI)
    (void)req;
    co_return Error{ErrorCode::NotSupported, "add is not supported on WASI build"};
#else
    if (!req.inputError.empty()) {
        co_return Error{ErrorCode::InvalidArgument, req.inputError};
    }

    // Fast path: reject completely empty inputs before contacting the daemon
    if ((req.path.empty() || req.path == "") && (req.name.empty() || req.name == "") &&
        (req.content.empty() || req.content == "")) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Provide 'path' (a single file or directory) or inline 'content' with "
                        "'name'. For code-mode execute/add, use one add operation per path "
                        "instead of a 'paths' array."};
    }

    const std::string trimmedExpectHash =
        req.expectHash.has_value() ? yams::common::trimCopy(*req.expectHash) : std::string{};
    if (req.ifNotExists && !trimmedExpectHash.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Cannot specify both 'expect_hash' and 'if_not_exists'."};
    }

    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();

    // Event-driven admission throttle: cap concurrent add/store ops without 10ms polling.
    {
        using namespace std::chrono_literals;
        auto exec = co_await boost::asio::this_coro::executor;
        constexpr int kMaxConcurrent = 2;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        for (;;) {
            std::shared_ptr<boost::asio::steady_timer> waiterTimer;
            {
                std::lock_guard<std::mutex> lk(addThrottleMutex_);
                if (addInFlight_.load(std::memory_order_relaxed) < kMaxConcurrent) {
                    addInFlight_.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                const auto now = std::chrono::steady_clock::now();
                if (now >= deadline) {
                    co_return Error{ErrorCode::Timeout,
                                    "Add busy: too many concurrent operations. Please retry."};
                }
                waiterTimer = std::make_shared<boost::asio::steady_timer>(exec, deadline);
                addWaiters_.push_back([waiterTimer]() { waiterTimer->cancel(); });
            }
            boost::system::error_code ec;
            co_await waiterTimer->async_wait(
                boost::asio::redirect_error(boost::asio::use_awaitable, ec));
        }
    }
    struct ScopeExit {
        MCPServer* server;
        ~ScopeExit() {
            std::function<void()> wake;
            {
                std::lock_guard<std::mutex> lk(server->addThrottleMutex_);
                server->addInFlight_.fetch_sub(1, std::memory_order_relaxed);
                if (!server->addWaiters_.empty()) {
                    wake = std::move(server->addWaiters_.front());
                    server->addWaiters_.pop_front();
                }
            }
            if (wake) {
                wake();
            }
        }
    } _decr{this};
    bool modelReadyFlag = true;
    // Convert MCP request → AddOptions, then route through ingestion service
    app::services::AddOptions aopts;

    // Resolve path: prefer explicit path; else treat name as path if it points to a file
    std::string candidatePath = req.path;
    bool nameResolvedAsPath = false;
    if (candidatePath.empty() && !req.name.empty()) {
        std::string tmp = req.name;
        if (!tmp.empty()) {
            tmp.erase(std::remove_if(tmp.begin(), tmp.end(),
                                     [](unsigned char c) { return c == '\n' || c == '\r'; }),
                      tmp.end());
            auto ltrim = [](std::string& s) {
                s.erase(s.begin(),
                        std::find_if(s.begin(), s.end(), [](int ch) { return !std::isspace(ch); }));
            };
            auto rtrim = [](std::string& s) {
                s.erase(std::find_if(s.rbegin(), s.rend(), [](int ch) { return !std::isspace(ch); })
                            .base(),
                        s.end());
            };
            ltrim(tmp);
            rtrim(tmp);
        }
        if (!tmp.empty()) {
            namespace fs = std::filesystem;
            std::error_code ec;
            fs::path p(tmp);
            if (!p.is_absolute()) {
                if (const auto pwd = yams::config::getenv_copy("PWD"); !pwd.empty()) {
                    fs::path cand = fs::path(pwd) / p;
                    if (fs::exists(cand, ec))
                        p = cand;
                }
            }
            if (fs::exists(p, ec) && fs::is_regular_file(p, ec)) {
                candidatePath = p.string();
                nameResolvedAsPath = true;
            }
        }
    }

    // Normalize path
    {
        std::string _p = candidatePath;
        if (!_p.empty()) {
            std::string cleaned;
            cleaned.reserve(_p.size());
            for (char c : _p) {
                if (c == '\0')
                    break;
                if (c == '\r' || c == '\n')
                    continue;
                cleaned.push_back(c);
            }
            auto start = cleaned.find_first_not_of(" \t");
            if (start == std::string::npos) {
                cleaned.clear();
            } else {
                auto end = cleaned.find_last_not_of(" \t");
                cleaned = cleaned.substr(start, end - start + 1);
            }
            if (cleaned.size() > 1 && cleaned.back() == '/') {
                cleaned.pop_back();
            }
            _p = std::move(cleaned);
        }
        if (_p.rfind("file://", 0) == 0) {
            _p = _p.substr(7);
        }
        if (!_p.empty() && _p.front() == '~') {
            _p = yams::config::expand_tilde(_p).string();
        }
        if (!_p.empty() && _p.front() != '/') {
            std::vector<std::filesystem::path> bases;
            if (const auto pwd = yams::config::getenv_copy("PWD"); !pwd.empty()) {
                bases.emplace_back(pwd);
            }
            bases.emplace_back(std::filesystem::current_path());
            std::filesystem::path chosen = _p;
            bool resolved = false;
            for (const auto& base : bases) {
                std::filesystem::path cand = base / (_p.rfind("./", 0) == 0 ? _p.substr(2) : _p);
                std::error_code ec;
                if (std::filesystem::exists(cand, ec)) {
                    chosen = std::move(cand);
                    resolved = true;
                    break;
                }
            }
            _p = resolved ? chosen.string() : (_p.rfind("./", 0) == 0 ? _p.substr(2) : _p);
        }
        if (!_p.empty()) {
            std::error_code canonEc;
            auto canonPath = std::filesystem::weakly_canonical(_p, canonEc);
            if (!canonEc && !canonPath.empty()) {
                _p = canonPath.string();
            }
        }
        aopts.path = std::move(_p);
    }
    aopts.content = req.content;
    // When req.name was resolved to an existing filesystem path, leave aopts.name empty so
    // buildDocumentInfo preserves the full canonical filePath and derives fileName from it.
    aopts.name = nameResolvedAsPath ? std::string{} : req.name;
    aopts.mimeType = req.mimeType;
    aopts.disableAutoMime = req.disableAutoMime;
    aopts.noEmbeddings = req.noEmbeddings || !modelReadyFlag;
    aopts.collection = req.collection;
    aopts.snapshotId = req.snapshotId;
    aopts.snapshotLabel = req.snapshotLabel;
    if (req.ifNotExists) {
        aopts.expectHash = std::string("none");
    } else if (!trimmedExpectHash.empty()) {
        aopts.expectHash = trimmedExpectHash;
    }
    aopts.recursive = req.recursive;
    aopts.includePatterns = req.includePatterns;
    aopts.excludePatterns = req.excludePatterns;
    aopts.tags = req.tags;
    // Inject instance and session tags for isolation
    if (!instanceId_.empty()) {
        aopts.tags.push_back("inst:" + instanceId_);
    }
    {
        auto sessionSvc = app::services::makeSessionService(nullptr);
        auto curSession = sessionSvc->current().value_or("");
        if (!curSession.empty()) {
            aopts.tags.push_back("session:" + curSession);
            aopts.metadata["session_uuid"] = "";
            if (auto sessInfo = sessionSvc->getSessionInfo(curSession);
                sessInfo && !sessInfo->uuid.empty()) {
                aopts.metadata["session_uuid"] = sessInfo->uuid;
            }
            aopts.metadata["instance_id"] = instanceId_;
        }
    }
    for (const auto& [key, value] : req.metadata.items()) {
        if (value.is_string()) {
            aopts.metadata[key] = value.get<std::string>();
        } else {
            aopts.metadata[key] = value.dump();
        }
    }
    aopts.retries = 2; // 3 attempts total
    aopts.timeoutMs = 30000;
    aopts.backoffMs = 250;

    // Validate before contacting daemon
    if (aopts.path.empty()) {
        if (aopts.content.empty()) {
            co_return Error{ErrorCode::InvalidArgument,
                            "Provide 'path' (a single file or directory) or inline 'content' + "
                            "'name'. For code-mode execute/add, use one add operation per path "
                            "instead of a 'paths' array."};
        }
        if (aopts.name.empty()) {
            co_return Error{ErrorCode::InvalidArgument,
                            "Provide 'name' when sending inline 'content' to add."};
        }
    }

    // Route through the shared ingestion service
    auto addRes = co_await ingestion_svc_->addViaDaemonAsync(aopts);
    if (!addRes) {
        co_return addRes.error();
    }

    if (!aopts.recursive) {
        yams::daemon::GetRequest probe;
        if (!aopts.name.empty()) {
            probe.name = std::move(aopts.name);
            probe.byName = true;
        } else {
            probe.hash = addRes.value().hash;
        }
        probe.metadataOnly = true;

        auto exec = co_await boost::asio::this_coro::executor;
        boost::asio::steady_timer timer{exec};
        constexpr int kProbeAttempts = 200;
        constexpr auto kProbeDelay = std::chrono::milliseconds(25);
        for (int i = 0; i < kProbeAttempts; ++i) {
            auto probeRes = co_await daemon_client_->get(probe);
            if (probeRes) {
                break;
            }
            timer.expires_after(kProbeDelay);
            co_await timer.async_wait(boost::asio::use_awaitable);
        }
    }

    MCPStoreDocumentResponse out;
    // For directory adds, return empty hash to signal multi-file op
    bool hasContent = !aopts.content.empty();
    std::error_code ec;
    if (!hasContent && !aopts.path.empty() && aopts.recursive &&
        std::filesystem::is_directory(aopts.path, ec)) {
        co_return out;
    }
    out.hash = std::move(addRes.value().hash);
    out.bytesStored = 0;
    out.bytesDeduped = 0;
    co_return out;
#endif
}

#if !defined(YAMS_WASI)

boost::asio::awaitable<Result<MCPAddDirectoryResponse>>
MCPServer::handleAddDirectory(const MCPAddDirectoryRequest& req) {
    // Daemon-first: prefer dispatcher AddDocument(path=dir, recursive=true)
    // Remove dependency on local appContext_.store to avoid "Content store not available" race.

    // Normalize and validate the directory path
    std::filesystem::path dir_path;
    try {
        std::string path_str = req.directoryPath;
        // Sanitize accidental newlines/CRs from JSON inputs and trim whitespace
        if (!path_str.empty()) {
            path_str.erase(std::remove_if(path_str.begin(), path_str.end(),
                                          [](unsigned char c) { return c == '\n' || c == '\r'; }),
                           path_str.end());
            auto ltrim = [](std::string& s) {
                s.erase(s.begin(),
                        std::find_if(s.begin(), s.end(), [](int ch) { return !std::isspace(ch); }));
            };
            auto rtrim = [](std::string& s) {
                s.erase(std::find_if(s.rbegin(), s.rend(), [](int ch) { return !std::isspace(ch); })
                            .base(),
                        s.end());
            };
            ltrim(path_str);
            rtrim(path_str);
        }
        if (path_str.rfind("file://", 0) == 0) {
            path_str = path_str.substr(7);
        }
        if (!path_str.empty() && path_str.front() == '~') {
            path_str = yams::config::expand_tilde(path_str).string();
        }
        dir_path = std::filesystem::path(path_str);
        if (dir_path.is_relative()) {
            dir_path = std::filesystem::current_path() / dir_path;
        }
        dir_path = std::filesystem::weakly_canonical(dir_path);
    } catch (const std::exception& e) {
        co_return Error{ErrorCode::InvalidArgument,
                        std::string("Invalid directory path: ") + e.what()};
    }

    std::error_code ec;
    if (!std::filesystem::is_directory(dir_path, ec) || ec) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Path is not a directory: " + dir_path.string()};
    }

    if (auto ensure = ensureDaemonClient(); !ensure) {
        co_return ensure.error();
    }

    // Build AddOptions and route through ingestion service
    app::services::AddOptions aopts;
    aopts.path = dir_path.string();
    aopts.recursive = true;
    aopts.tags = req.tags;
    for (const auto& [k, v] : req.metadata.items()) {
        if (v.is_string())
            aopts.metadata[k] = v.get<std::string>();
        else
            aopts.metadata[k] = v.dump();
    }
    aopts.includePatterns = req.includePatterns;
    aopts.excludePatterns = req.excludePatterns;
    aopts.collection = req.collection;
    aopts.retries = 2;
    aopts.timeoutMs = 30000;
    aopts.backoffMs = 250;

    auto addRes = co_await ingestion_svc_->addViaDaemonAsync(aopts);
    if (!addRes) {
        if (addRes.error().code == ErrorCode::NotInitialized) {
            co_return Error{ErrorCode::NotInitialized,
                            "Daemon: content store initializing; please retry shortly"};
        }
        co_return addRes.error();
    }

    MCPAddDirectoryResponse out;
    out.directoryPath = req.directoryPath;
    out.collection = req.collection;
    out.filesProcessed = 0;
    out.filesIndexed = 0;
    out.filesSkipped = 0;
    out.filesFailed = 0;
    out.results.clear();
    co_return out;
}

boost::asio::awaitable<Result<MCPUpdateMetadataResponse>>
MCPServer::handleUpdateMetadata(const MCPUpdateMetadataRequest& req) {
    auto waitForTagVisibility =
        [this, &req](const std::string& expectedHash) -> boost::asio::awaitable<void> {
        if (expectedHash.empty() || req.tags.empty()) {
            co_return;
        }
        daemon::ListRequest probe;
        probe.tags = req.tags;
        probe.matchAllTags = true;
        probe.limit = 16;
        if (!req.name.empty()) {
            probe.namePattern = req.name;
        }
        auto exec = co_await boost::asio::this_coro::executor;
        boost::asio::steady_timer timer{exec};
        constexpr int kProbeAttempts = 80;
        constexpr auto kProbeDelay = std::chrono::milliseconds(25);
        for (int i = 0; i < kProbeAttempts; ++i) {
            auto probeRes = co_await daemon_client_->list(probe);
            if (probeRes) {
                const auto& lr = probeRes.value();
                auto it = std::find_if(lr.items.begin(), lr.items.end(),
                                       [&](const auto& item) { return item.hash == expectedHash; });
                if (it != lr.items.end()) {
                    break;
                }
            }
            timer.expires_after(kProbeDelay);
            co_await timer.async_wait(boost::asio::use_awaitable);
        }
        co_return;
    };

    // Fast path: explicit single-hash update goes through daemon (if available)
    if (!req.hash.empty() && req.name.empty() && req.path.empty() && req.pattern.empty() &&
        req.names.empty()) {
        auto updateClientRes = requireDaemonClient();
        if (!updateClientRes)
            co_return updateClientRes.error();
        if (req.dryRun) {
            daemon::GetRequest probe;
            probe.hash = req.hash;
            probe.byName = false;
            probe.metadataOnly = true;
            probe.includeContent = false;
            auto gres = co_await updateClientRes.value()->get(probe);
            if (!gres)
                co_return gres.error();
            co_return makeDryRunUpdateMetadataResponse(1);
        }
        daemon::UpdateDocumentRequest daemon_req;
        daemon_req.hash = req.hash;
        daemon_req.name = req.name;
        daemon_req.addTags = req.tags;
        daemon_req.removeTags = req.removeTags;
        for (const auto& [key, value] : req.metadata.items()) {
            if (value.is_string())
                daemon_req.metadata[key] = value.get<std::string>();
            else
                daemon_req.metadata[key] = value.dump();
        }
        auto dres = co_await updateClientRes.value()->updateDocument(daemon_req);
        if (!dres)
            co_return dres.error();
        auto out = makeUpdateMetadataResponse(dres.value());
        if (out.success) {
            co_await waitForTagVisibility(dres.value().hash);
        }
        co_return out;
    }

    // Name-first single-target path: reuse robust name resolution from get (name path).
    // When a single name is provided (without other selectors), resolve to a single document
    // using RetrievalService::getByNameSmart and then perform a hash-based update via daemon.
    if (req.hash.empty() && !req.name.empty() && req.path.empty() && req.pattern.empty() &&
        req.names.empty()) {
        // Resolve name -> hash using the same strategy as handleGet (smart + fallback).
        // Normalize: expand leading '~' to HOME to allow user-friendly paths.
        std::string normName = req.name;
        try {
            if (!normName.empty() && normName.front() == '~') {
                normName = yams::config::expand_tilde(normName).string();
            }
        } catch (...) {
            spdlog::debug("Unable to expand update target path '{}'", req.name);
        }
        // Reuse shared daemon client to avoid per-request connection overhead
        auto clientRes = requireDaemonClient();
        if (!clientRes)
            co_return clientRes.error();
        auto& rsvc = *retrieval_svc_;
        auto ropts = detail::makeMcpRetrievalOptions(daemon_client_config_);
        auto docService = ensureLocalDocumentService();
        auto resolver = [docService](const std::string& nm) -> Result<std::string> {
            if (docService)
                return docService->resolveNameToHash(nm);
            return Error{ErrorCode::NotInitialized, "Document service not available"};
        };

        // Prefer latest when disambiguating unless caller explicitly asked for oldest.
        const bool pickOldest = req.oldest;
        bool useSession = req.useSession; // allow client to bypass session filters
        auto grr = rsvc.getByNameSmart(normName, pickOldest, /*allowFuzzy*/ true,
                                       /*useSession*/ useSession, req.sessionName, ropts, resolver);
        // Rescue pass: if session-scoped lookup failed and caller allowed sessions, retry without
        // session to avoid false negatives when the active session excludes the target.
        if (!grr && useSession) {
            grr = rsvc.getByNameSmart(normName, pickOldest, /*allowFuzzy*/ true,
                                      /*useSession*/ false, std::string{}, ropts, resolver);
        }
        // getByNameSmart is the only resolver: an unknown or ambiguous name
        // must not update the closest-looking document.
        if (!grr) {
            co_return grr.error();
        }
        if (req.dryRun) {
            co_return makeDryRunUpdateMetadataResponse(1);
        }

        const auto& gr = grr.value();
        daemon::UpdateDocumentRequest daemon_req;
        daemon_req.hash = gr.hash;
        daemon_req.addTags = req.tags;
        daemon_req.removeTags = req.removeTags;
        for (const auto& [key, value] : req.metadata.items()) {
            if (value.is_string())
                daemon_req.metadata[key] = value.get<std::string>();
            else
                daemon_req.metadata[key] = value.dump();
        }
        auto updateClientRes = requireDaemonClient();
        if (!updateClientRes)
            co_return updateClientRes.error();
        auto dres = co_await updateClientRes.value()->updateDocument(daemon_req);
        if (!dres)
            co_return dres.error();
        auto out = makeUpdateMetadataResponse(dres.value());
        if (out.success) {
            co_await waitForTagVisibility(dres.value().hash);
        }
        co_return out;
    }

    // General path: resolve selectors via document service and apply updates (batch-safe)
    auto docService = ensureLocalDocumentService();
    if (!docService) {
        co_return Error{ErrorCode::NotInitialized, "Document service not available"};
    }

    std::vector<app::services::DocumentEntry> targets;

    auto append_list = [&](const std::string& pat) {
        app::services::ListDocumentsRequest lreq;
        lreq.pattern = pat;
        lreq.limit = 10000;
        lreq.pathsOnly = false;
        auto lr = docService->list(lreq);
        if (lr && !lr.value().documents.empty()) {
            for (const auto& d : lr.value().documents)
                targets.push_back(d);
        }
    };

    // pattern selector
    if (!req.pattern.empty())
        append_list(req.pattern);
    // path selector (treat as exact first, then suffix match)
    if (!req.path.empty()) {
        append_list(req.path);
        append_list("%/" + req.path);
    }
    // explicit name selector
    if (!req.name.empty()) {
        append_list("%/" + req.name);
        append_list(req.name);
    }
    // multiple names
    for (const auto& n : req.names) {
        append_list("%/" + n);
        append_list(n);
    }

    // De-duplicate by hash
    std::sort(targets.begin(), targets.end(),
              [](const auto& a, const auto& b) { return a.hash < b.hash; });
    targets.erase(std::unique(targets.begin(), targets.end(),
                              [](const auto& a, const auto& b) { return a.hash == b.hash; }),
                  targets.end());

    // Disambiguation for single-name with multiple matches
    if ((req.latest || req.oldest) && !targets.empty()) {
        std::sort(targets.begin(), targets.end(), [](const auto& a, const auto& b) {
            return a.modified < b.modified; // ascending
        });
        app::services::DocumentEntry pick = req.latest ? targets.back() : targets.front();
        targets.clear();
        targets.push_back(std::move(pick));
    }

    MCPUpdateMetadataResponse out;
    out.matched = targets.size();
    if (targets.empty()) {
        out.success = false;
        out.message = "No matching documents";
        co_return out;
    }

    if (req.dryRun) {
        co_return makeDryRunUpdateMetadataResponse(out.matched);
    }

    std::size_t updated = 0;
    for (const auto& d : targets) {
        app::services::UpdateMetadataRequest u;
        u.name = d.name; // prefer stable name path
        // metadata
        if (req.metadata.is_object()) {
            for (auto it = req.metadata.begin(); it != req.metadata.end(); ++it) {
                if (it->is_string()) {
                    u.keyValues[it.key()] = it->get<std::string>();
                } else {
                    u.keyValues[it.key()] = it->dump();
                }
            }
        }
        // tags
        u.addTags = req.tags;
        u.removeTags = req.removeTags;
        u.atomic = true;
        auto ur = docService->updateMetadata(u);
        if (ur && ur.value().success) {
            ++updated;
            if (!ur.value().hash.empty())
                out.updatedHashes.push_back(ur.value().hash);
        }
    }
    out.updated = updated;
    out.success = updated > 0;
    out.message = (updated > 0) ? ("Updated " + std::to_string(updated) + " of " +
                                   std::to_string(out.matched) + " document(s)")
                                : "No changes applied";
    co_return out;
}

boost::asio::awaitable<Result<MCPDeleteByNameResponse>>
MCPServer::handleDeleteByName(const MCPDeleteByNameRequest& req) {
    daemon::DeleteRequest daemon_req;
    daemon_req.name = req.name;
    daemon_req.names = req.names;
    daemon_req.pattern = req.pattern;
    daemon_req.dryRun = req.dryRun;
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto dres = co_await clientRes.value()->remove(daemon_req);
    if (!dres)
        co_return dres.error();
    MCPDeleteByNameResponse out;
    out.count = dres.value().successCount;
    out.dryRun = req.dryRun;
    for (const auto& result : dres.value().results) {
        if (result.success) {
            out.deleted.push_back(result.name.empty() ? result.hash : result.name);
        }
    }
    co_return out;
}

namespace {

// Iterative glob matcher supporting '*' (0+ chars) and '?' (1 char). Treats regex metacharacters
// ('.', '[', '(', '+', '\\', etc.) literally to avoid std::regex_error and over-matching.
bool wildcardMatch(std::string_view text, std::string_view pattern) noexcept {
    std::size_t ti = 0;
    std::size_t pi = 0;
    std::size_t starIdx = std::string_view::npos;
    std::size_t matchIdx = 0;
    while (ti < text.size()) {
        if (pi < pattern.size() && (pattern[pi] == '?' || pattern[pi] == text[ti])) {
            ++ti;
            ++pi;
        } else if (pi < pattern.size() && pattern[pi] == '*') {
            starIdx = pi++;
            matchIdx = ti;
        } else if (starIdx != std::string_view::npos) {
            pi = starIdx + 1;
            ti = ++matchIdx;
        } else {
            return false;
        }
    }
    while (pi < pattern.size() && pattern[pi] == '*') {
        ++pi;
    }
    return pi == pattern.size();
}

std::filesystem::path stripTrailingEmptyAndDots(std::filesystem::path p) {
    p = p.lexically_normal();
    while (p.has_relative_path() && (p.filename().empty() || p.filename() == ".")) {
        auto parent = p.parent_path();
        if (parent.empty() || parent == p) {
            break;
        }
        p = std::move(parent);
    }
    return p;
}

// Resolve a restore target path strictly inside outputDir. Rejects empty outputDir, parent
// traversal ('..'), absolute paths, paths resolving to outputDir itself ('.', './', ''), and
// pre-existing symlinks (including dangling symlinks) whose target escapes outputDir.
yams::Result<std::filesystem::path> resolveSafeRestorePath(const std::filesystem::path& outputDir,
                                                           const std::string& rawRelative) {
    if (outputDir.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument, "Output directory is required"};
    }
    std::filesystem::path rel(rawRelative);
    if (rel.is_absolute()) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Restore path must be relative to output directory: " + rawRelative};
    }
    for (const auto& part : rel) {
        if (part == "..") {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Restore path escapes output directory: " + rawRelative};
        }
    }

    std::error_code ec;
    auto baseNorm = std::filesystem::weakly_canonical(outputDir, ec);
    if (ec || baseNorm.empty()) {
        baseNorm = outputDir;
    }
    baseNorm = stripTrailingEmptyAndDots(std::move(baseNorm));
    if (baseNorm.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument, "Output directory is required"};
    }

    // Walk components and resolve symlinks (including dangling symlinks that weakly_canonical
    // leaves unresolved when their target does not exist yet).
    std::vector<std::filesystem::path> remaining;
    for (const auto& part : rel) {
        if (!part.empty() && part != ".") {
            remaining.push_back(part);
        }
    }
    std::filesystem::path resolved = baseNorm;
    constexpr std::size_t kMaxSymlinkHops = 16;
    std::size_t symlinkHops = 0;
    for (std::size_t i = 0; i < remaining.size(); ++i) {
        resolved /= remaining[i];
        std::error_code symEc;
        const auto st = std::filesystem::symlink_status(resolved, symEc);
        if (!symEc && st.type() == std::filesystem::file_type::symlink) {
            if (++symlinkHops > kMaxSymlinkHops) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Restore path symlink depth exceeded: " + rawRelative};
            }
            const auto target = std::filesystem::read_symlink(resolved, symEc);
            if (symEc) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Failed to resolve symlink in restore path: " + rawRelative};
            }
            resolved = target.is_absolute() ? target : (resolved.parent_path() / target);
            std::error_code hopEc;
            auto canonHop = std::filesystem::weakly_canonical(resolved, hopEc);
            if (!hopEc && !canonHop.empty()) {
                resolved = std::move(canonHop);
            }
            // Re-check resolved target in case it is itself a dangling symlink.
            const auto targetStatus = std::filesystem::symlink_status(resolved, symEc);
            if (!symEc && targetStatus.type() == std::filesystem::file_type::symlink) {
                // Re-process this final component on the next iteration via a loop.
                std::filesystem::path leaf = resolved.filename();
                resolved = resolved.parent_path();
                remaining[i] = std::move(leaf);
                --i;
            }
        }
    }

    std::error_code candEc;
    auto candidate = std::filesystem::weakly_canonical(resolved, candEc);
    if (candEc || candidate.empty()) {
        candidate = resolved;
    }
    candidate = stripTrailingEmptyAndDots(std::move(candidate));

    auto baseIt = baseNorm.begin();
    auto candIt = candidate.begin();
    for (; baseIt != baseNorm.end(); ++baseIt, ++candIt) {
        if (candIt == candidate.end() || *baseIt != *candIt) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Restore path escapes output directory: " + rawRelative};
        }
    }
    if (candIt == candidate.end()) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Restore path resolves to output directory itself: " + rawRelative};
    }
    return candidate;
}

std::string stripLeadingPathSeparators(std::string_view p) {
    while (!p.empty() && (p.front() == '/' || p.front() == '\\')) {
        p.remove_prefix(1);
    }
    return std::string(p);
}

} // namespace

// Implementation of collection restore
boost::asio::awaitable<yams::Result<yams::mcp::MCPRestoreCollectionResponse>>
yams::mcp::MCPServer::handleRestoreCollection(const yams::mcp::MCPRestoreCollectionRequest& req) {
    try {
        if (req.collection.empty()) {
            co_return Error{ErrorCode::InvalidArgument, "Collection name is required"};
        }
        if (req.outputDirectory.empty()) {
            co_return Error{ErrorCode::InvalidArgument, "Output directory is required"};
        }

        auto local = ensureLocalServicesInitialized();
        if (!local.metadataRepo) {
            co_return Error{ErrorCode::NotInitialized, "Metadata repository not initialized"};
        }

        if (!local.store) {
            co_return Error{ErrorCode::NotInitialized, "Content store not initialized"};
        }

        spdlog::debug("MCP handleRestoreCollection: restoring collection '{}'", req.collection);

        // Get documents from collection using generic metadata query
        metadata::DocumentQueryOptions queryOpts;
        queryOpts.metadataFilters.emplace_back("collection", req.collection);
        queryOpts.orderByIndexedDesc = true;
        auto docsResult = local.metadataRepo->queryDocuments(queryOpts);
        if (!docsResult) {
            co_return Error{ErrorCode::InternalError,
                            "Failed to find collection documents: " + docsResult.error().message};
        }

        const auto& documents = docsResult.value();
        if (documents.empty()) {
            MCPRestoreCollectionResponse response;
            response.filesRestored = 0;
            response.dryRun = req.dryRun;
            spdlog::info("MCP handleRestoreCollection: no documents found in collection '{}'",
                         req.collection);
            co_return response;
        }

        MCPRestoreCollectionResponse response;
        response.dryRun = req.dryRun;

        // Create or validate output directory
        std::filesystem::path outputDir(req.outputDirectory);
        if (!req.dryRun) {
            if (req.createDirs) {
                std::error_code ec;
                std::filesystem::create_directories(outputDir, ec);
                if (ec) {
                    co_return Error{ErrorCode::IOError,
                                    "Failed to create output directory: " + ec.message()};
                }
            } else if (!std::filesystem::exists(outputDir)) {
                co_return Error{ErrorCode::NotFound,
                                "Output directory does not exist: " + outputDir.string()};
            }
        }

        // Process each document
        for (const auto& doc : documents) {
            // Apply include/exclude filters
            bool shouldInclude = true;

            // Check include patterns
            if (!req.includePatterns.empty()) {
                shouldInclude = false;
                for (const auto& pattern : req.includePatterns) {
                    if (wildcardMatch(doc.fileName, pattern)) {
                        shouldInclude = true;
                        break;
                    }
                }
            }

            // Check exclude patterns
            if (shouldInclude && !req.excludePatterns.empty()) {
                for (const auto& pattern : req.excludePatterns) {
                    if (wildcardMatch(doc.fileName, pattern)) {
                        shouldInclude = false;
                        break;
                    }
                }
            }

            if (!shouldInclude) {
                continue;
            }

            // Expand layout template (strip leading '/' from {path} so absolute document paths
            // map beneath outputDir instead of discarding outputDir).
            std::string outputPath = req.layoutTemplate;

            size_t pos = outputPath.find("{path}");
            if (pos != std::string::npos) {
                outputPath.replace(pos, 6, stripLeadingPathSeparators(doc.filePath));
            }

            pos = outputPath.find("{name}");
            if (pos != std::string::npos) {
                outputPath.replace(pos, 6, doc.fileName);
            }

            pos = outputPath.find("{hash}");
            if (pos != std::string::npos) {
                outputPath.replace(pos, 6, doc.sha256Hash);
            }

            pos = outputPath.find("{collection}");
            if (pos != std::string::npos) {
                outputPath.replace(pos, 12, req.collection);
            }

            auto safePathRes = resolveSafeRestorePath(outputDir, outputPath);
            if (!safePathRes) {
                co_return safePathRes.error();
            }
            const std::filesystem::path fullOutputPath = std::move(safePathRes.value());

            // Check if file exists and handle overwrite
            if (!req.dryRun && !req.overwrite && std::filesystem::exists(fullOutputPath)) {
                spdlog::debug("MCP handleRestoreCollection: skipping existing file '{}'",
                              fullOutputPath.string());
                continue;
            }

            if (req.dryRun) {
                response.restoredPaths.push_back(fullOutputPath.string());
                response.filesRestored++;
                spdlog::info("MCP handleRestoreCollection: [DRY-RUN] would restore '{}' to '{}'",
                             doc.fileName, fullOutputPath.string());
            } else {
                // Retrieve content
                auto contentResult = local.store->retrieveBytes(doc.sha256Hash);
                if (!contentResult) {
                    spdlog::error("MCP handleRestoreCollection: failed to retrieve content "
                                  "for '{}': {}",
                                  doc.fileName, contentResult.error().message);
                    continue;
                }

                // Create or validate parent directories
                const auto parentDir = fullOutputPath.parent_path();
                if (!parentDir.empty() && !std::filesystem::exists(parentDir)) {
                    if (!req.createDirs) {
                        co_return Error{ErrorCode::NotFound,
                                        "Parent directory does not exist (create_dirs=false): " +
                                            parentDir.string()};
                    }
                    std::error_code ec;
                    std::filesystem::create_directories(parentDir, ec);
                    if (ec) {
                        spdlog::error("MCP handleRestoreCollection: failed to create directory "
                                      "for '{}': {}",
                                      fullOutputPath.string(), ec.message());
                        continue;
                    }
                }

                // Write file
                std::ofstream outFile(fullOutputPath, std::ios::binary);
                if (!outFile) {
                    spdlog::error("MCP handleRestoreCollection: failed to open output file '{}'",
                                  fullOutputPath.string());
                    continue;
                }

                const auto& data = contentResult.value();
                outFile.write(reinterpret_cast<const char*>(data.data()),
                              static_cast<std::streamsize>(data.size()));
                outFile.close();
                if (!outFile) {
                    spdlog::error("MCP handleRestoreCollection: failed to write output file '{}'",
                                  fullOutputPath.string());
                    co_return Error{ErrorCode::IOError,
                                    "Failed to write output file: " + fullOutputPath.string()};
                }

                response.restoredPaths.push_back(fullOutputPath.string());
                response.filesRestored++;
                spdlog::info("MCP handleRestoreCollection: restored '{}' to '{}'", doc.fileName,
                             fullOutputPath.string());
            }
        }

        spdlog::info("MCP handleRestoreCollection: restored {} files from collection '{}'{}",
                     response.filesRestored, req.collection, req.dryRun ? " [DRY-RUN]" : "");

        co_return response;
    } catch (const std::exception& e) {
        spdlog::error("MCP handleRestoreCollection exception: {}", e.what());
        co_return Error{ErrorCode::InternalError,
                        std::string("Restore collection failed: ") + e.what()};
    }
}

boost::asio::awaitable<yams::Result<yams::mcp::MCPRestoreSnapshotResponse>>
yams::mcp::MCPServer::handleRestoreSnapshot(const yams::mcp::MCPRestoreSnapshotRequest& req) {
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto* client = clientRes.value();

    std::string snapshotId = req.snapshotId;

    // Resolve label to ID if needed
    if (snapshotId.empty() && !req.snapshotLabel.empty()) {
        yams::daemon::ListSnapshotsRequest listReq;
        auto listResult = co_await client->listSnapshots(listReq);
        if (!listResult) {
            co_return listResult.error();
        }
        for (const auto& snap : listResult.value().snapshots) {
            if (snap.label == req.snapshotLabel) {
                snapshotId = snap.id;
                break;
            }
        }
        if (snapshotId.empty()) {
            co_return Error{ErrorCode::NotFound,
                            "Snapshot with label '" + req.snapshotLabel + "' not found"};
        }
    }

    if (snapshotId.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Either snapshotId or snapshotLabel must be provided"};
    }

    yams::daemon::RestoreSnapshotRequest daemonReq;
    daemonReq.snapshotId = std::move(snapshotId);
    daemonReq.outputDirectory = req.outputDirectory;
    daemonReq.layoutTemplate = req.layoutTemplate;
    daemonReq.includePatterns = req.includePatterns;
    daemonReq.excludePatterns = req.excludePatterns;
    daemonReq.overwrite = req.overwrite;
    daemonReq.createDirs = req.createDirs;
    daemonReq.dryRun = req.dryRun;

    auto result = co_await client->restoreSnapshot(daemonReq);
    if (!result) {
        co_return result.error();
    }

    MCPRestoreSnapshotResponse response;
    response.filesRestored = result.value().filesRestored;
    response.dryRun = result.value().dryRun;
    for (const auto& file : result.value().files) {
        response.restoredPaths.push_back(file.path);
    }
    co_return response;
}

boost::asio::awaitable<yams::Result<yams::mcp::MCPRestoreResponse>>
yams::mcp::MCPServer::handleRestore(const yams::mcp::MCPRestoreRequest& req) {
    // Delegate to collection or snapshot restore based on which fields are populated
    if (!req.snapshotId.empty() || !req.snapshotLabel.empty()) {
        MCPRestoreSnapshotRequest snapReq;
        snapReq.snapshotId = req.snapshotId;
        snapReq.snapshotLabel = req.snapshotLabel;
        snapReq.outputDirectory = req.outputDirectory;
        snapReq.overwrite = req.overwrite;
        snapReq.createDirs = req.createDirs;
        snapReq.dryRun = req.dryRun;
        auto result = co_await handleRestoreSnapshot(snapReq);
        if (!result) {
            co_return Error{result.error().code, result.error().message};
        }
        MCPRestoreResponse response;
        response.filesRestored = result.value().filesRestored;
        response.restoredPaths = result.value().restoredPaths;
        response.dryRun = result.value().dryRun;
        co_return response;
    } else if (!req.collection.empty()) {
        MCPRestoreCollectionRequest colReq;
        colReq.collection = req.collection;
        colReq.outputDirectory = req.outputDirectory;
        colReq.layoutTemplate = req.layoutTemplate;
        colReq.includePatterns = req.includePatterns;
        colReq.excludePatterns = req.excludePatterns;
        colReq.overwrite = req.overwrite;
        colReq.createDirs = req.createDirs;
        colReq.dryRun = req.dryRun;
        auto result = co_await handleRestoreCollection(colReq);
        if (!result) {
            co_return Error{result.error().code, result.error().message};
        }
        MCPRestoreResponse response;
        response.filesRestored = result.value().filesRestored;
        response.restoredPaths = result.value().restoredPaths;
        response.dryRun = result.value().dryRun;
        co_return response;
    }
    co_return Error{ErrorCode::InvalidArgument,
                    "Either collection or snapshotId/snapshotLabel must be provided"};
}

boost::asio::awaitable<Result<MCPListCollectionsResponse>>
MCPServer::handleListCollections(const MCPListCollectionsRequest& req) {
    (void)req; // Currently no parameters

    // Always route through the daemon client (matching handleListSnapshots/handleListDocuments)
    // so lazy local-service initialization for restore/resources cannot silently flip routing mode.
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto* client = clientRes.value();

    daemon::MetadataValueCountsRequest dreq;
    dreq.keys = {"collection"};

    auto result = co_await client->call<daemon::MetadataValueCountsRequest>(dreq);
    if (!result) {
        co_return result.error();
    }

    MCPListCollectionsResponse response;
    auto it = result.value().valueCounts.find("collection");
    if (it != result.value().valueCounts.end()) {
        for (const auto& [value, count] : it->second) {
            response.collections.push_back(value);
        }
    }
    co_return response;
}

boost::asio::awaitable<Result<MCPListSnapshotsResponse>>
MCPServer::handleListSnapshots(const MCPListSnapshotsRequest& req) {
    (void)req; // Daemon request has no filter fields yet

    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();
    auto* client = clientRes.value();

    daemon::ListSnapshotsRequest daemonReq;
    auto result = co_await client->listSnapshots(daemonReq);

    if (!result) {
        co_return result.error();
    }

    MCPListSnapshotsResponse response;
    for (const auto& snap : result.value().snapshots) {
        response.snapshots.push_back(makeSnapshotJson(snap));
    }
    co_return response;
}

#endif

} // namespace yams::mcp
