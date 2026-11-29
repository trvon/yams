#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <cctype>
#include <iostream>
#include <sstream>
#include <tuple>
#include <yams/cli/commands/update_command.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/metadata/query_helpers.h>
// Daemon client API for daemon-first update
#include <future>
#include <thread>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <yams/cli/daemon_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/response_of.hpp>
// Smart name resolution
#include <filesystem>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>

namespace yams::cli {

using json = nlohmann::json;

namespace {

bool isValidMetadataKeyChar(char ch) {
    const bool isAlpha = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
    const bool isDigit = (ch >= '0' && ch <= '9');
    return isAlpha || isDigit || ch == '_' || ch == '.' || ch == ':' || ch == '/' || ch == '-';
}

// If `raw` starting at `pos` (after skipping optional leading ASCII spaces/tabs) begins with a
// valid non-empty metadata key (`[A-Za-z0-9_.:/-]+`) immediately followed by `=`, writes the key
// bounds `[keyStart, eqPos)` and returns true.
bool matchMetadataKeyPrefix(std::string_view raw, size_t pos, size_t& keyStart, size_t& eqPos) {
    while (pos < raw.size() && (raw[pos] == ' ' || raw[pos] == '\t')) {
        ++pos;
    }
    const size_t start = pos;
    while (pos < raw.size() && isValidMetadataKeyChar(raw[pos])) {
        ++pos;
    }
    if (pos == start || pos >= raw.size() || raw[pos] != '=') {
        return false;
    }
    keyStart = start;
    eqPos = pos;
    return true;
}

} // namespace

Result<std::vector<std::pair<std::string, std::string>>>
parseUpdateMetadataArgs(const std::vector<std::string>& rawArgs, std::string_view flagName) {
    std::vector<std::pair<std::string, std::string>> parsed;
    parsed.reserve(rawArgs.size());

    for (const auto& raw : rawArgs) {
        std::string_view view(raw);
        size_t keyStart = 0;
        size_t eqPos = 0;
        if (!matchMetadataKeyPrefix(view, 0, keyStart, eqPos)) {
            return Error{ErrorCode::InvalidArgument,
                         std::string(flagName) + " entries must be formatted as key=value: " + raw};
        }

        while (true) {
            const std::string key(view.substr(keyStart, eqPos - keyStart));
            const size_t valueStart = eqPos + 1;

            size_t scan = valueStart;
            size_t nextKeyStart = 0;
            size_t nextEqPos = 0;
            size_t valueEnd = view.size();
            bool hasNext = false;

            while (scan < view.size()) {
                const size_t commaPos = view.find(',', scan);
                if (commaPos == std::string_view::npos) {
                    break;
                }
                if (matchMetadataKeyPrefix(view, commaPos + 1, nextKeyStart, nextEqPos)) {
                    valueEnd = commaPos;
                    hasNext = true;
                    break;
                }
                scan = commaPos + 1;
            }

            parsed.emplace_back(key, std::string(view.substr(valueStart, valueEnd - valueStart)));
            if (!hasNext) {
                break;
            }
            keyStart = nextKeyStart;
            eqPos = nextEqPos;
        }
    }

    return parsed;
}

std::string UpdateCommand::getName() const {
    return "update";
}

std::string UpdateCommand::getDescription() const {
    return "Update metadata for an existing document";
}

void UpdateCommand::registerCommand(CLI::App& app, YamsCLI* cli) {
    cli_ = cli;

    auto* cmd = app.add_subcommand("update", getDescription());

    // Add option group for document selection (hash or name)
    auto* group = cmd->add_option_group("document_selection");
    group->add_option("--hash", hash_, "Hash of the document to update");
    group->add_option("--name", name_, "Name (path) of the document to update");
    // Exactly one of --hash or --name must be provided
    group->require_option(1);

    // Metadata options
    cmd->add_option("-m,--metadata", metadata_,
                    "Metadata key=value pairs (comma-separated or repeatable)");
    cmd->add_option(
        "--expect-meta", expect_metadata_,
        "CAS precondition: require metadata key=value to match (comma-separated or repeatable)");
    // Tag operations
    cmd->add_option("--tags", add_tags_, "Comma-separated tags to add (or repeatable)");
    cmd->add_option("--remove-tags", remove_tags_,
                    "Comma-separated tags to remove (or repeatable)");

    // Flags
    cmd->add_flag("-v,--verbose", verbose_, "Enable verbose output");
    cmd->add_flag("--latest", latest_, "When multiple matches, pick the latest");
    cmd->add_flag("--oldest", oldest_, "When multiple matches, pick the oldest");
    cmd->add_flag("--no-session", noSession_, "Bypass session scoping for name resolution");

    // Basic conflict: latest vs oldest
    cmd->callback([this]() {
        if (latest_ && oldest_) {
            throw CLI::ValidationError("update", "--latest and --oldest are mutually exclusive");
        }
        cli_->setPendingCommand(this);
    });
}

Result<void> UpdateCommand::execute() {
    try {
        // Resolve --name here with the strict resolver and send only the hash:
        // the daemon's by-name lookup picks the newest of several matches.
        if (hash_.empty() && !name_.empty()) {
            auto hr = resolveNameToHashSmart(name_);
            if (!hr)
                return hr.error();
            hash_ = hr.value();
        }
        if (cli_) {
            yams::daemon::UpdateDocumentRequest dreq;
            dreq.hash = hash_;

            // Parse metadata key=value pairs (supports comma-separated and repeatable flags)
            for (const auto& kv : metadata_) {
                auto parsed = parseUpdateMetadataArgs({kv}, "--metadata");
                if (!parsed) {
                    spdlog::warn("Invalid metadata format: {} (expected key=value)", kv);
                    continue;
                }
                for (auto& [key, value] : parsed.value()) {
                    dreq.metadata[std::move(key)] = std::move(value);
                }
            }
            if (!expect_metadata_.empty()) {
                auto parsedExpect = parseUpdateMetadataArgs(expect_metadata_, "--expect-meta");
                if (!parsedExpect) {
                    return parsedExpect.error();
                }
                dreq.expectMetadata = std::move(parsedExpect.value());
            }

            auto split_csv = [](const std::string& s) {
                std::vector<std::string> out;
                std::stringstream ss(s);
                std::string item;
                while (std::getline(ss, item, ',')) {
                    if (!item.empty())
                        out.push_back(item);
                }
                return out;
            };
            // Collect tags to add/remove (support both comma lists and repeatable usage)
            for (const auto& t : add_tags_) {
                auto parts = split_csv(t);
                dreq.addTags.insert(dreq.addTags.end(), parts.begin(), parts.end());
            }
            for (const auto& t : remove_tags_) {
                auto parts = split_csv(t);
                dreq.removeTags.insert(dreq.removeTags.end(), parts.begin(), parts.end());
            }

            auto render = [&](const yams::daemon::UpdateDocumentResponse& resp) -> Result<void> {
                // Output results based on format
                if (cli_ && (cli_->getJsonOutput() || cli_->getVerbose())) {
                    json output;
                    output["document_hash"] = resp.hash;
                    output["metadata_updated"] = resp.metadataUpdated;
                    std::cout << output.dump(2) << std::endl;
                } else {
                    std::cout << "Document metadata updated successfully!" << std::endl;
                    std::cout << "Hash: " << resp.hash.substr(0, 12) << "..." << std::endl;
                    std::cout << "Metadata updated: " << resp.metadataUpdated << std::endl;
                }
                return Result<void>();
            };

            try {
                yams::daemon::ClientConfig cfg;
                if (cli_ && cli_->hasExplicitDataDir())
                    cfg.dataDir = cli_->getDataPath();
                cfg.enableChunkedResponses = false;
                cfg.requestTimeout = std::chrono::milliseconds(30000);
                auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
                    cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
                if (!leaseRes) {
                    if (yams::cli::is_transport_failure(leaseRes.error())) {
                        return leaseRes.error();
                    }
                    spdlog::warn("Update: unable to acquire daemon client: {}",
                                 leaseRes.error().message);
                    throw std::runtime_error("daemon unavailable");
                }
                auto leaseHandle = std::move(leaseRes.value());
                auto is_transient = [](const Error& e) {
                    if (e.code == ErrorCode::NetworkError)
                        return true;
                    if (e.code == ErrorCode::InvalidState || e.code == ErrorCode::NotInitialized) {
                        const std::string& m = e.message;
                        return m.find("not ready") != std::string::npos ||
                               m.find("not available") != std::string::npos ||
                               m.find("initializ") != std::string::npos;
                    }
                    if (e.code == ErrorCode::RateLimited || e.code == ErrorCode::ResourceExhausted)
                        return true;
                    return false;
                };

                const int kMaxAttempts = 3;
                std::chrono::milliseconds backoff{100};
                Error last_err{ErrorCode::Unknown, "unknown"};
                for (int attempt = 1; attempt <= kMaxAttempts; ++attempt) {
                    auto prom = std::make_shared<
                        std::promise<Result<yams::daemon::UpdateDocumentResponse>>>();
                    auto fut = prom->get_future();
                    boost::asio::co_spawn(
                        getExecutor(),
                        [leaseHandle, dreq, prom]() mutable -> boost::asio::awaitable<void> {
                            try {
                                auto& client = **leaseHandle;
                                auto r = co_await client.call(dreq);
                                prom->set_value(std::move(r));
                            } catch (const std::exception& e) {
                                prom->set_value(
                                    Error{ErrorCode::InternalError,
                                          std::string("Update daemon call threw: ") + e.what()});
                            } catch (...) {
                                prom->set_value(
                                    Error{ErrorCode::InternalError, "Update daemon call threw"});
                            }
                            co_return;
                        },
                        boost::asio::detached);

                    if (fut.wait_for(std::chrono::seconds(30)) == std::future_status::ready) {
                        auto result = fut.get();
                        if (result) {
                            auto r = render(result.value());
                            if (!r)
                                return r.error();
                            return Result<void>();
                        }
                        last_err = result.error();
                        spdlog::warn("Update: daemon call attempt {} failed: {}", attempt,
                                     last_err.message);
                        if (attempt < kMaxAttempts && is_transient(last_err)) {
                            std::this_thread::sleep_for(backoff);
                            backoff = std::min(backoff * 2, std::chrono::milliseconds{500});
                            continue;
                        }
                    } else {
                        last_err = Error{ErrorCode::Timeout, "Update daemon call timed out"};
                    }
                    break; // timeout or non-transient
                }
                if (last_err.code == ErrorCode::Conflict ||
                    yams::cli::is_transport_failure(last_err)) {
                    return last_err;
                }
            } catch (const std::exception& e) {
                spdlog::warn("Update: daemon path threw ({}); using local path.", e.what());
            }
        }

        if (hash_.empty() && !name_.empty()) {
            auto hr = resolveNameToHashSmart(name_);
            if (!hr)
                return hr.error();
            hash_ = hr.value();
        }
        return executeLocal();

    } catch (const std::exception& e) {
        return Error{ErrorCode::Unknown, std::string("Unexpected error: ") + e.what()};
    }
}

// New: non-blocking async implementation leveraging DaemonClient coroutines
boost::asio::awaitable<Result<void>> UpdateCommand::executeAsync() {
    try {
        // See execute(): never let the daemon resolve --name.
        if (hash_.empty() && !name_.empty()) {
            auto hr = resolveNameToHashSmart(name_);
            if (!hr)
                co_return hr.error();
            hash_ = hr.value();
        }
        if (cli_) {
            yams::daemon::UpdateDocumentRequest dreq;
            dreq.hash = hash_;

            for (const auto& kv : metadata_) {
                auto parsed = parseUpdateMetadataArgs({kv}, "--metadata");
                if (!parsed) {
                    spdlog::warn("Invalid metadata format: {} (expected key=value)", kv);
                    continue;
                }
                for (auto& [key, value] : parsed.value()) {
                    dreq.metadata[std::move(key)] = std::move(value);
                }
            }
            if (!expect_metadata_.empty()) {
                auto parsedExpect = parseUpdateMetadataArgs(expect_metadata_, "--expect-meta");
                if (!parsedExpect) {
                    co_return parsedExpect.error();
                }
                dreq.expectMetadata = std::move(parsedExpect.value());
            }

            auto render = [&](const yams::daemon::UpdateDocumentResponse& resp) -> Result<void> {
                if (cli_ && (cli_->getJsonOutput() || cli_->getVerbose())) {
                    json output;
                    output["document_hash"] = resp.hash;
                    output["metadata_updated"] = resp.metadataUpdated;
                    std::cout << output.dump(2) << std::endl;
                } else {
                    std::cout << "Document metadata updated successfully!" << std::endl;
                    std::cout << "Hash: " << resp.hash.substr(0, 12) << "..." << std::endl;
                    std::cout << "Metadata updated: " << resp.metadataUpdated << std::endl;
                }
                return Result<void>();
            };

            // Daemon-first using a short, safe header timeout; fallback to local if unavailable
            yams::daemon::ClientConfig cfg;
            if (cli_)
                cfg.dataDir = cli_->getDataPath();
            cfg.enableChunkedResponses = false;
            cfg.requestTimeout = std::chrono::milliseconds(30000);
            cfg.headerTimeout = std::chrono::milliseconds(3000);
            cfg.bodyTimeout = std::chrono::milliseconds(20000);
            auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
                cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
            if (!leaseRes) {
                if (yams::cli::is_transport_failure(leaseRes.error())) {
                    co_return leaseRes.error();
                }
                spdlog::warn("Update: unable to acquire daemon client: {}",
                             leaseRes.error().message);
                co_return executeLocal();
            }
            auto leaseHandle = std::move(leaseRes.value());
            auto& client = **leaseHandle;

            auto result = co_await client.call(dreq);
            if (result) {
                auto r = render(result.value());
                if (!r)
                    co_return r.error();
                co_return Result<void>();
            }
            if (result.error().code == ErrorCode::Conflict ||
                yams::cli::is_transport_failure(result.error())) {
                co_return result.error();
            }
            spdlog::warn("Update: daemon unavailable or failed ({}); using local path.",
                         result.error().message);
        }

        co_return executeLocal();

    } catch (const std::exception& e) {
        co_return Error{ErrorCode::Unknown, std::string("Unexpected error: ") + e.what()};
    }
}

Result<void> UpdateCommand::executeLocal() {
    // Use injected repository if available (for testing)
    auto metadataRepo = metadataRepo_;

    // Otherwise get from CLI
    if (!metadataRepo && cli_) {
        // Ensure storage is initialized
        auto ensured = cli_->ensureStorageInitialized();
        if (!ensured) {
            return ensured;
        }

        metadataRepo = cli_->getMetadataRepository();
    }

    if (!metadataRepo) {
        return Error{ErrorCode::NotInitialized, "Metadata repository not initialized"};
    }

    // Determine document to update
    std::string docHash;
    int64_t docId = -1;

    if (!hash_.empty()) {
        docHash = hash_;
        // Get document by hash to get its ID
        auto docResult = metadataRepo->getDocumentByHash(docHash);
        if (!docResult) {
            return Error{docResult.error().code, docResult.error().message};
        }
        if (!docResult.value().has_value()) {
            return Error{ErrorCode::NotFound, "Document not found with hash: " + docHash};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        docId = docResult.value()->id;
    } else if (!name_.empty()) {
        // Resolve name using smart resolver
        auto hr = resolveNameToHashSmart(name_);
        if (!hr)
            return hr.error();
        docHash = hr.value();
        auto docResult = metadataRepo->getDocumentByHash(docHash);
        if (!docResult)
            return Error{docResult.error()};
        if (!docResult.value().has_value()) {
            return Error{ErrorCode::NotFound, "Document not found with resolved hash: " + docHash};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        docId = docResult.value()->id;
    } else {
        return Error{ErrorCode::InvalidArgument, "No document identifier specified"};
    }

    // Apply metadata updates
    size_t successCount = 0;
    size_t failureCount = 0;

    struct ParsedMetadataUpdate {
        std::string key;
        std::string value;
        bool verboseEcho{false};
    };
    std::vector<ParsedMetadataUpdate> parsedUpdates;
    parsedUpdates.reserve(metadata_.size() + 1);

    for (const auto& kv : metadata_) {
        auto parsed = parseUpdateMetadataArgs({kv}, "--metadata");
        if (parsed) {
            for (auto& [key, value] : parsed.value()) {
                parsedUpdates.push_back(
                    ParsedMetadataUpdate{std::move(key), std::move(value), true});
            }
        } else {
            spdlog::warn("Invalid metadata format: {} (expected key=value)", kv);
            failureCount++;
        }
    }

    // Note: Tag updates are routed via daemon where possible. In local mode, we treat
    // --tags/--remove-tags as metadata updates under the conventional key "tags" when present.
    if (!add_tags_.empty() || !remove_tags_.empty()) {
        std::vector<std::string> all;
        auto append_csv = [&](const std::vector<std::string>& vec) {
            for (const auto& s : vec) {
                std::stringstream ss(s);
                std::string item;
                while (std::getline(ss, item, ',')) {
                    if (!item.empty()) {
                        all.push_back(item);
                    }
                }
            }
        };
        append_csv(add_tags_);
        // For remove, we simply include a prefix '-' to indicate removal in the serialized form;
        // actual tag tables are updated via daemon path. This maintains parity for local tests.
        for (const auto& s : remove_tags_) {
            std::stringstream ss(s);
            std::string item;
            while (std::getline(ss, item, ',')) {
                if (!item.empty()) {
                    all.push_back(std::string("-") + item);
                }
            }
        }
        if (!all.empty()) {
            std::string joined;
            for (size_t i = 0; i < all.size(); ++i) {
                if (i) {
                    joined += ",";
                }
                joined += all[i];
            }
            parsedUpdates.push_back(ParsedMetadataUpdate{"tags", std::move(joined), false});
        }
    }

    auto recordSuccess = [&](const ParsedMetadataUpdate& update) {
        successCount++;
        if (update.verboseEcho && (verbose_ || (cli_ && cli_->getVerbose()))) {
            std::cout << "Set " << update.key << " = " << update.value << std::endl;
        }
    };
    auto applyIndividually = [&]() {
        for (const auto& update : parsedUpdates) {
            auto setResult =
                metadataRepo->setMetadata(docId, update.key, metadata::MetadataValue(update.value));
            if (setResult) {
                recordSuccess(update);
            } else {
                failureCount++;
                spdlog::warn("Failed to set metadata {}: {}", update.key,
                             setResult.error().message);
            }
        }
    };

    if (!expect_metadata_.empty()) {
        auto parsedExpectRes = parseUpdateMetadataArgs(expect_metadata_, "--expect-meta");
        if (!parsedExpectRes) {
            return parsedExpectRes.error();
        }
        auto parsedExpect = std::move(parsedExpectRes.value());
        std::vector<std::pair<std::string, metadata::MetadataValue>> casUpdates;
        casUpdates.reserve(parsedUpdates.size());
        for (const auto& update : parsedUpdates) {
            casUpdates.emplace_back(update.key, metadata::MetadataValue(update.value));
        }
        auto casResult = metadataRepo->setMetadataBatchCas(docId, casUpdates, parsedExpect);
        if (!casResult) {
            return casResult.error();
        }
        for (const auto& update : parsedUpdates) {
            recordSuccess(update);
        }
    } else if (parsedUpdates.size() > 1) {
        std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> entries;
        entries.reserve(parsedUpdates.size());
        for (const auto& update : parsedUpdates) {
            entries.emplace_back(docId, update.key, metadata::MetadataValue(update.value));
        }
        auto batchResult = metadataRepo->setMetadataBatch(entries);
        if (batchResult) {
            for (const auto& update : parsedUpdates) {
                recordSuccess(update);
            }
        } else {
            spdlog::debug("UpdateCommand: local metadata batch failed for doc {}: {}; falling back "
                          "to per-entry writes",
                          docId, batchResult.error().message);
            applyIndividually();
        }
    } else {
        applyIndividually();
    }

    // Output results
    if (cli_ && (cli_->getJsonOutput() || cli_->getVerbose())) {
        json output;
        output["document_hash"] = docHash;
        output["document_id"] = docId;
        output["metadata_updated"] = successCount;
        output["metadata_failed"] = failureCount;
        std::cout << output.dump(2) << std::endl;
    } else {
        std::cout << "Document metadata updated successfully!" << std::endl;
        std::cout << "Hash: " << docHash.substr(0, 12) << "..." << std::endl;
        std::cout << "Metadata updated: " << successCount << std::endl;
        if (failureCount > 0) {
            std::cout << "Metadata failed: " << failureCount << std::endl;
        }
    }

    return Result<void>();
}

void UpdateCommand::parseArguments(const std::vector<std::string>& args) {
    // Simple argument parsing for testing
    for (size_t i = 0; i < args.size(); i++) {
        if (args[i] == "--hash" && i + 1 < args.size()) {
            hash_ = args[++i];
        } else if (args[i] == "--name" && i + 1 < args.size()) {
            name_ = args[++i];
        } else if ((args[i] == "--metadata" || args[i] == "-m") && i + 1 < args.size()) {
            metadata_.push_back(args[++i]);
        } else if (args[i] == "--expect-meta" && i + 1 < args.size()) {
            expect_metadata_.push_back(args[++i]);
        } else if (args[i] == "--tags" && i + 1 < args.size()) {
            add_tags_.push_back(args[++i]);
        } else if (args[i] == "--remove-tags" && i + 1 < args.size()) {
            remove_tags_.push_back(args[++i]);
        } else if (args[i] == "--key" && i + 1 < args.size()) {
            if (i + 3 < args.size() && args[i + 2] == "--value") {
                metadata_.push_back(args[i + 1] + "=" + args[i + 3]);
                i += 3;
            }
        }
    }
}

// Smart resolution mirroring get_by_name behavior used in MCP server
Result<std::string> UpdateCommand::resolveNameToHashSmart(const std::string& name) {
    // Normalize: expand leading '~'
    std::string nm = name;
    try {
        if (!nm.empty() && nm.front() == '~') {
            if (const char* home = std::getenv("HOME")) { // NOLINT(concurrency-mt-unsafe)
                nm = std::string(home) + nm.substr(1);
            }
        }
    } catch (const std::exception& ex) {
        // Intentional best-effort path; keep the primary operation unaffected.
        spdlog::debug("Update: failed to expand home in '{}': {}", name, ex.what());
    } catch (...) {
        // Intentional best-effort path; keep the primary operation unaffected.
        spdlog::debug("Update: failed to expand home in '{}'", name);
    }

    // Glob shortcut: resolve via glob-to-SQL conversion directly
    if (nm.find('*') != std::string::npos || nm.find('?') != std::string::npos) {
        auto metadataRepo = metadataRepo_;
        if (!metadataRepo && cli_) {
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured)
                return ensured.error();
            metadataRepo = cli_->getMetadataRepository();
        }
        if (metadataRepo) {
            std::vector<std::string> globPatterns = {nm};
            if (!nm.empty() && nm[0] != '/') {
                globPatterns.push_back("**/" + nm);
            }
            auto res = metadata::queryDocumentsByGlobPatterns(*metadataRepo, globPatterns);
            if (res && !res.value().empty()) {
                const auto& docs = res.value();
                if (docs.size() == 1)
                    return docs[0].sha256Hash;
                if (!latest_ && !oldest_) {
                    return Error{ErrorCode::InvalidArgument,
                                 "glob '" + nm + "' matches " + std::to_string(docs.size()) +
                                     " documents; pass --latest, --oldest or --hash"};
                }
                const metadata::DocumentInfo* chosen = &docs[0];
                if (latest_ || oldest_) {
                    for (const auto& d : docs) {
                        const bool betterMatch = oldest_ ? d.indexedTime < chosen->indexedTime
                                                         : d.indexedTime > chosen->indexedTime;
                        if (betterMatch) {
                            chosen = &d;
                        }
                    }
                }
                return chosen->sha256Hash;
            }
            return Error{ErrorCode::NotFound, "No documents matching glob: " + nm};
        }
    }

    // Use RetrievalService to resolve by name via helper-resolved daemon transport.
    yams::daemon::ClientConfig daemonCfg;
    daemonCfg.executor = getExecutor();
    if (cli_ && cli_->hasExplicitDataDir()) {
        daemonCfg.dataDir = cli_->getDataPath();
    }
    auto daemonPlanRes = yams::cli::prepare_cli_daemon_client_plan(
        daemonCfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
    if (!daemonPlanRes) {
        return daemonPlanRes.error();
    }
    auto daemonPlan = std::move(daemonPlanRes.value());
    if (daemonPlan.usedInProcessFallback) {
        spdlog::info("update: socket transport unavailable; using in-process transport: {}",
                     daemonPlan.fallbackReason);
    }

    // Use RetrievalService to resolve by name via daemon when available; fall back to service
    yams::app::services::RetrievalService rsvc;
    yams::app::services::RetrievalOptions ropts;
    yams::cli::apply_cli_daemon_plan_to_retrieval_options(daemonPlan, ropts);

    bool pickOldest = oldest_;
    bool includeContent = false;
    bool useSession = !noSession_;
    std::string sessionName{};

    // Provide resolver via DocumentService for parity
    std::function<Result<std::string>(const std::string&)> resolver;
    if (cli_) {
        if (auto appContext = cli_->getAppContext()) {
            auto documentService = yams::app::services::makeDocumentService(*appContext);
            if (documentService) {
                resolver = [documentService](const std::string& nm2) {
                    return documentService->resolveNameToHash(nm2);
                };
            }
        }
    }

    auto grr = rsvc.getByNameSmart(nm, pickOldest, includeContent, useSession, sessionName, ropts,
                                   resolver);
    if (!grr) {
        return grr.error();
    }
    return grr.value().hash;
}

// Factory function
std::unique_ptr<ICommand> createUpdateCommand() {
    return std::make_unique<UpdateCommand>();
}

} // namespace yams::cli
