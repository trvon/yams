#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <climits>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <thread>
#include <utility>
#include <yams/cli/command.h>
#include <yams/cli/error_hints.h>
#include <yams/cli/metadata_arg_parser.h>
#include <yams/cli/progress_indicator.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/detection/file_type_detector.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>
// App services for service-based architecture
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
// Service façade for daemon-first document ingestion
#include <yams/app/services/document_ingestion_service.h>
// Daemon client API for daemon-first add
#include <yams/cli/daemon_helpers.h>
#include <yams/common/string_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/config_migration.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/response_of.hpp>
// Async helpers for interim non-blocking daemon operations
#include <boost/asio/awaitable.hpp>
#ifndef _WIN32
#include <unistd.h>
#else
#include <io.h>
#define STDOUT_FILENO 1
#endif

namespace yams::cli {

using json = nlohmann::json;

namespace {

// The add limit is chosen in this process, so it needs the same tuning settings as the daemon.
void loadTuningSettings(const std::filesystem::path& configPath) {
    yams::daemon::TuneAdvisor::refreshCompatibilityEnvironmentSnapshot();
    std::error_code ec;
    if (!std::filesystem::exists(configPath, ec)) {
        return;
    }
    if (auto parsed = yams::config::ConfigMigrator{}.parseTomlConfig(configPath)) {
        yams::daemon::ConfigResolver::applyRuntimeTuning(parsed.value(), {});
    }
}

std::string scrubDaemonLoadMessage(std::string_view message) {
    std::string cleaned(message);
    const std::string needle(kDaemonLoadMessage);
    auto pos = cleaned.find(needle);
    if (pos != std::string::npos) {
        cleaned.erase(pos, needle.size());
    }
    cleaned = yams::common::trimCopy(cleaned);
    if (cleaned.empty()) {
        cleaned = "Daemon rejected request";
    }
    return cleaned;
}

bool hasUnsupportedControlChars(std::string_view sv) {
    return std::any_of(sv.begin(), sv.end(), [](unsigned char ch) {
        return std::iscntrl(ch) && ch != '\n' && ch != '\r' && ch != '\t';
    });
}

bool indicatesAsyncAcceptance(std::string_view message) {
    if (message.empty()) {
        return false;
    }
    std::string lowered(message);
    std::transform(lowered.begin(), lowered.end(), lowered.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return lowered.find("asynchronous processing") != std::string::npos ||
           lowered.find("accepted for asynchronous") != std::string::npos;
}

bool isStdoutTty() {
#ifdef _WIN32
    return _isatty(STDOUT_FILENO) != 0;
#else
    return isatty(STDOUT_FILENO) != 0;
#endif
}

class SpinnerThread {
public:
    SpinnerThread() = default;
    ~SpinnerThread() { shutdown(); }
    SpinnerThread(const SpinnerThread&) = delete;
    SpinnerThread& operator=(const SpinnerThread&) = delete;

    void start(const std::string& message, bool showCount, size_t current = 0, size_t total = 0) {
        std::lock_guard<std::mutex> lock(mutex_);
        message_ = message;
        showCount_ = showCount;
        current_ = current;
        total_ = total;
        if (!spinner_) {
            spinner_.emplace(ProgressIndicator::Style::Spinner, true);
        }
        spinner_->setShowCount(showCount_);
        spinner_->start(message_);
        spinner_->update(current_, total_);
        ensureThread();
    }

    void setMessage(const std::string& message) {
        std::lock_guard<std::mutex> lock(mutex_);
        message_ = message;
        if (spinner_) {
            spinner_->setMessage(message_);
        }
    }

    void setShowCount(bool showCount) {
        std::lock_guard<std::mutex> lock(mutex_);
        showCount_ = showCount;
        if (spinner_) {
            spinner_->setShowCount(showCount_);
        }
    }

    void setCounts(size_t current, size_t total) {
        std::lock_guard<std::mutex> lock(mutex_);
        current_ = current;
        total_ = total;
        if (spinner_) {
            spinner_->update(current_, total_);
        }
    }

    void pause() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (spinner_) {
            spinner_->stop();
        }
    }

    void resume() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!spinner_) {
            return;
        }
        spinner_->setShowCount(showCount_);
        spinner_->start(message_);
        spinner_->update(current_, total_);
        ensureThread();
    }

    bool enabled() const { return spinner_.has_value(); }

private:
    void ensureThread() {
        if (running_) {
            return;
        }
        running_ = true;
        worker_ = std::thread([this]() {
            while (running_) {
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (spinner_ && spinner_->isActive()) {
                        spinner_->update(current_, total_);
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        });
    }

    void shutdown() {
        running_ = false;
        if (worker_.joinable()) {
            worker_.join();
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (spinner_) {
            spinner_->stop();
        }
    }

    mutable std::mutex mutex_;
    std::optional<ProgressIndicator> spinner_;
    std::thread worker_;
    std::atomic<bool> running_{false};
    std::string message_;
    bool showCount_ = false;
    size_t current_ = 0;
    size_t total_ = 0;
};

constexpr std::size_t kMaxPatternLength = 512;
constexpr std::size_t kMaxTagLength = 128;
constexpr std::size_t kMaxMetadataKeyLength = 256;
constexpr std::size_t kMaxMetadataValueLength = 4096;
constexpr std::size_t kMaxCollectionLength = 256;
constexpr std::size_t kMaxSnapshotLength = 512;
constexpr std::size_t kMaxMimeTypeLength = 256;
constexpr std::size_t kMaxNameLength = 256;

Result<std::vector<std::string>> sanitizeStringList(const std::vector<std::string>& raw,
                                                    const char* label, std::size_t maxLen) {
    std::vector<std::string> cleaned;
    cleaned.reserve(raw.size());
    for (const auto& entry : raw) {
        std::string trimmed = yams::common::trimCopy(entry);
        if (trimmed.empty())
            continue;
        if (trimmed.size() > maxLen) {
            std::ostringstream oss;
            oss << label << " exceeds maximum length of " << maxLen << " characters";
            return Error{ErrorCode::InvalidArgument, oss.str()};
        }
        if (hasUnsupportedControlChars(trimmed)) {
            std::ostringstream oss;
            oss << label << " contains unsupported control characters";
            return Error{ErrorCode::InvalidArgument, oss.str()};
        }
        cleaned.push_back(std::move(trimmed));
    }
    return cleaned;
}

Result<std::map<std::string, std::string>>
sanitizeMetadata(const std::vector<std::string>& metadataRaw) {
    auto parsedRes = parseMetadataArgs(metadataRaw, "--metadata");
    if (!parsedRes) {
        return parsedRes.error();
    }
    std::map<std::string, std::string> out;
    for (const auto& [rawKey, rawValue] : parsedRes.value()) {
        std::string key = yams::common::trimCopy(rawKey);
        std::string value = yams::common::trimCopy(rawValue);
        if (key.empty()) {
            return Error{ErrorCode::InvalidArgument, "Metadata key cannot be empty"};
        }
        if (key.size() > kMaxMetadataKeyLength) {
            return Error{ErrorCode::InvalidArgument, "Metadata key exceeds maximum length"};
        }
        if (value.size() > kMaxMetadataValueLength) {
            return Error{ErrorCode::InvalidArgument, "Metadata value exceeds maximum length"};
        }
        if (hasUnsupportedControlChars(key) || hasUnsupportedControlChars(value)) {
            return Error{ErrorCode::InvalidArgument,
                         "Metadata entries cannot contain control characters"};
        }
        out[key] = value;
    }
    return out;
}

void emitAddJsonOutput(json jsonResults, json summary) {
    json output;
    if (jsonResults.size() == 1 && jsonResults[0].is_object()) {
        if (jsonResults[0].value("success", false) && jsonResults[0].contains("hash") &&
            jsonResults[0]["hash"].is_string()) {
            const auto hash = jsonResults[0]["hash"].get<std::string>();
            if (!hash.empty()) {
                output["hash"] = hash;
            }
        } else if (jsonResults[0].contains("current_hash")) {
            output["current_hash"] = jsonResults[0]["current_hash"];
            if (jsonResults[0].contains("current_version")) {
                output["current_version"] = jsonResults[0]["current_version"];
            }
            if (jsonResults[0].contains("current_metadata")) {
                output["current_metadata"] = jsonResults[0]["current_metadata"];
            }
        }
    }
    output["results"] = std::move(jsonResults);
    output["summary"] = std::move(summary);
    std::cout << output.dump(2) << std::endl;
}

Result<int64_t> parseTtlDurationSeconds(std::string_view raw) {
    std::string s = yams::common::trimCopy(raw);
    if (s.empty()) {
        return Error{ErrorCode::InvalidArgument, "TTL duration cannot be empty"};
    }
    int64_t multiplier = 1;
    const char tail = s.back();
    if (!std::isdigit(static_cast<unsigned char>(tail))) {
        switch (std::tolower(static_cast<unsigned char>(tail))) {
            case 's':
                multiplier = 1;
                break;
            case 'm':
                multiplier = 60;
                break;
            case 'h':
                multiplier = 3600;
                break;
            case 'd':
                multiplier = 86400;
                break;
            default:
                return Error{ErrorCode::InvalidArgument,
                             "Invalid TTL unit in '" + s + "' (use s, m, h, d, or raw seconds)"};
        }
        s.pop_back();
    }
    if (s.empty()) {
        return Error{ErrorCode::InvalidArgument, "Missing numeric value in TTL duration"};
    }
    for (unsigned char ch : s) {
        if (!std::isdigit(ch)) {
            return Error{ErrorCode::InvalidArgument,
                         "Invalid TTL duration '" + std::string(raw) + "'"};
        }
    }
    int64_t value = 0;
    try {
        value = std::stoll(s);
    } catch (const std::exception&) {
        return Error{ErrorCode::InvalidArgument,
                     "TTL duration out of range: '" + std::string(raw) + "'"};
    }
    if (value <= 0 || value > std::numeric_limits<int64_t>::max() / multiplier) {
        return Error{ErrorCode::InvalidArgument,
                     "TTL duration must be a positive duration: '" + std::string(raw) + "'"};
    }
    return value * multiplier;
}

// Helper to get active session ID (returns empty string if no active session or bypassed)
// Note: initContext=false avoids triggering expensive storage initialization in daemon path
std::string getActiveSessionId(YamsCLI* cli, bool bypass, bool initContext = true) {
    if (bypass)
        return {};
    // Check environment variable first (fast path, no storage init needed)
    if (const char* envSession =
            std::getenv("YAMS_SESSION_CURRENT")) { // NOLINT(concurrency-mt-unsafe)
        if (*envSession) {
            return std::string(envSession);
        }
    }
    // Only initialize context if explicitly requested (avoids 40+ second delay in daemon path)
    if (!initContext) {
        return {};
    }
    auto appContext = cli->getAppContext();
    if (!appContext)
        return {};
    auto sessionSvc = app::services::makeSessionService(appContext.get());
    if (!sessionSvc)
        return {};
    auto currentSession = sessionSvc->current();
    if (!currentSession)
        return {};
    auto state = sessionSvc->getState(*currentSession);
    if (state != app::services::SessionState::Active)
        return {};
    return *currentSession;
}

} // namespace

class AddCommand : public ICommand {
public:
    std::string getName() const override { return "add"; }

    std::string getDescription() const override {
        return "Add document(s) or directory to the content store";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("add", getDescription());
        changedOption_ =
            cmd->add_option("--changed", changedDirectory_,
                            "Incrementally index changed Git worktree files (optional directory, "
                            "default: CWD); "
                            "remove missing indexed paths; attach worktree/branch metadata")
                ->expected(0, 1);
        // Accept multiple paths; keep legacy single-path for backward compatibility
        cmd->add_option("paths", targetPaths_,
                        "File or directory paths to add (use '-' for stdin). Accepts multiple.");
        cmd->add_option("path", legacyTargetPath_,
                        "[Deprecated] Single path to file/directory (use '-' for stdin)");

        cmd->add_option("-n,--name", documentName_,
                        "Name for the document (especially useful for stdin)");
        cmd->add_option("-t,--tags", tags_, "Tags for the document (comma-separated)")
            ->delimiter(',');
        cmd->add_option(
               "--dir-tag,--directory-tags", dirTags_,
               "Tags attached once to each added directory's path-tree node (comma-separated, "
               "inherited by descendants during search and tag filtering)")
            ->delimiter(',');
        cmd->add_option("-m,--metadata", metadata_,
                        "Metadata key=value pairs (comma-separated or repeatable)");
        cmd->add_option("--mime-type", mimeType_, "MIME type of the document");
        cmd->add_flag("--no-auto-mime", disableAutoMime_, "Disable automatic MIME type detection");
        cmd->add_flag("--no-embeddings", noEmbeddings_,
                      "Disable automatic embedding generation for added documents");

        // Sync extraction wait options
        cmd->add_flag(
            "--sync", waitForProcessing_,
            "Wait for text extraction to complete before returning (default timeout: 30s)");
        cmd->add_option("--sync-timeout", waitTimeoutSeconds_,
                        "Timeout for --sync mode (seconds, 0 = no timeout)")
            ->default_val(30)
            ->check(CLI::Range(0, 300));

        // Daemon interaction robustness controls (always use daemon for file/dir)
        cmd->add_option("--daemon-timeout-ms", daemonTimeoutMs_,
                        "Per-request timeout when talking to the daemon (ms)")
            ->default_val(5000);
        cmd->add_option("--daemon-retries", daemonRetries_,
                        "Retry attempts for transient daemon failures")
            ->default_val(3)
            ->check(CLI::Range(0, 10));
        cmd->add_option("--daemon-backoff-ms", daemonBackoffMs_,
                        "Initial backoff between retries (ms); doubles each attempt")
            ->default_val(250);
        cmd->add_option("--max-concurrent", maxConcurrent_,
                        "Maximum concurrent daemon add requests (0 = auto)")
            ->default_val(0)
            ->check(CLI::Range(0, 256));
        cmd->add_option("--daemon-ready-timeout-ms", daemonReadyTimeoutMs_,
                        "Max time to wait for daemon readiness (ms, 0 to skip)")
            ->default_val(10000);

        // Collection and snapshot options
        cmd->add_option("-c,--collection", collection_, "Collection name for organizing documents");
        cmd->add_option("--snapshot-id", snapshotId_, "Unique snapshot identifier");
        cmd->add_option("--snapshot-label", snapshotLabel_, "User-friendly snapshot label");

        // Directory options
        cmd->add_flag("-r,--recursive", recursive_, "Recursively add files from directories");
        cmd->add_option("--include", includePatterns_,
                        "File patterns to include (e.g., '*.txt,*.md')")
            ->delimiter(',');
        cmd->add_option("--exclude", excludePatterns_,
                        "File patterns to exclude (e.g., '*.tmp,*.log')")
            ->delimiter(',');
        cmd->add_flag("--verify", verify_,
                      "Verify stored content (hash + existence) after add; slower but safer");
        cmd->add_flag("--no-gitignore", noGitignore_,
                      "Ignore .gitignore patterns when adding files recursively");

        // Session isolation options (PBI-082)
        cmd->add_flag("--global,--no-session", bypassSession_,
                      "Add to global memory (bypass active session)");

        // Scratchpad / TTL / CAS options
        cmd->add_option("--ttl", ttlRaw_,
                        "Time-to-live duration (seconds or suffix s/m/h/d, e.g., 600, 10m, 1h)");
        cmd->add_option("--expect-hash", expectHash_,
                        "CAS precondition: require current path head to match hash (or 'none')");
        cmd->add_flag("--if-not-exists", ifNotExists_,
                      "CAS precondition: fail with conflict if live document already exists at "
                      "path (alias for --expect-hash none)");
        cmd->add_flag("--immutable", immutable_,
                      "Mark path head as write-once immutable while active (cannot be "
                      "overwritten, updated, or deleted until TTL expiry)");
        cmd->add_option("--lock-meta", lockMetaKeys_,
                        "Lock metadata key(s) against modification on update or overwrite "
                        "(repeatable, e.g., --lock-meta owner)");
        cmd->add_option("--max-active", maxActiveLeases_,
                        "Atomically enforce maximum live active documents matching "
                        "--lease-prefix/--lease-meta (0 = disabled)")
            ->check(CLI::NonNegativeNumber);
        cmd->add_option("--lease-prefix", leasePrefix_,
                        "Path prefix scope for --max-active (e.g., lease/)");
        cmd->add_option("--lease-meta", leaseMetaRaw_,
                        "Metadata filter scope for --max-active as key=value (repeatable, "
                        "e.g., --lease-meta owner=swarm-2)");

        cmd->add_option("--format", format_, "Output format: text, json")
            ->default_val("text")
            ->check(CLI::IsMember({"text", "json"}));
        cmd->add_flag("--hash-only,-q,--quiet", hashOnly_,
                      "Print only stored document SHA-256 hash(es), one per line");

        cmd->callback([this]() {
            if (format_ == "json" && cli_) {
                cli_->setJsonOutput(true);
            }
            cli_->setPendingCommand(this);
        });
    }

    Result<void> execute() override {
        return yams::cli::run_result<void>(this->executeAsync(), std::chrono::minutes{10},
                                           getExecutor());
    }

    boost::asio::awaitable<Result<void>> executeAsync() override {
        try {
            if (changedOption_ && changedOption_->count() > 0)
                co_return co_await executeChanged();

            if (ifNotExists_ && !expectHash_.empty()) {
                co_return Error{ErrorCode::InvalidArgument,
                                "--if-not-exists and --expect-hash are mutually exclusive"};
            }
            std::optional<int64_t> parsedTtlSeconds;
            if (!ttlRaw_.empty()) {
                auto ttlRes = parseTtlDurationSeconds(ttlRaw_);
                if (!ttlRes) {
                    co_return ttlRes.error();
                }
                parsedTtlSeconds = ttlRes.value();
            }
            const std::string effectiveExpectHash =
                ifNotExists_ ? std::string("none") : yams::common::trimCopy(expectHash_);
            for (const auto& lockKey : lockMetaKeys_) {
                if (!metadata::isValidLockMetaKey(lockKey)) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Invalid --lock-meta key '" + lockKey +
                                        "': must be non-empty, non-reserved, and free of "
                                        "commas/spaces"};
                }
            }
            std::map<std::string, std::string> parsedLeaseMeta;
            if (!leaseMetaRaw_.empty()) {
                auto lmRes = sanitizeMetadata(leaseMetaRaw_);
                if (!lmRes) {
                    co_return lmRes.error();
                }
                for (const auto& [k, v] : lmRes.value()) {
                    parsedLeaseMeta[k] = v;
                }
            }
            // Attempt daemon-first add; fall back to service-based local execution
            {
                // Determine effective paths list (prefer multi-path if provided)
                std::vector<std::filesystem::path> paths;
                if (!targetPaths_.empty()) {
                    paths = targetPaths_;
                } else if (!legacyTargetPath_.empty()) {
                    paths.push_back(legacyTargetPath_);
                } else {
                    // Default to stdin when nothing provided
                    paths.push_back(std::filesystem::path("-"));
                }

                // If multiple paths include stdin, require it to be the only entry
                if (paths.size() > 1) {
                    for (const auto& p : paths) {
                        if (p.string() == "-") {
                            co_return Error{ErrorCode::InvalidArgument,
                                            "Stdin '-' cannot be combined with other paths"};
                        }
                    }
                    if (!yams::common::trimCopy(documentName_).empty()) {
                        co_return Error{ErrorCode::InvalidArgument,
                                        "--name cannot be used when adding multiple files"};
                    }
                }

                SpinnerThread daemonSpinner;
                if (!cli_->getJsonOutput() && !hashOnly_ && isStdoutTty()) {
                    daemonSpinner.start("Preparing add", false);
                }

                // Get active session for session-isolated memory (PBI-082)
                // Use initContext=false to avoid expensive storage initialization in daemon path
                // Session ID is read from YAMS_SESSION_CURRENT env var (set by `yams session use`)
                std::string activeSessionId = getActiveSessionId(cli_, bypassSession_, false);

                const auto explicitDataDir = (cli_ && cli_->hasExplicitDataDir())
                                                 ? cli_->getDataPath()
                                                 : std::filesystem::path{};
                const int effectiveDaemonTimeoutMs = [&]() {
                    int timeoutMs = std::max(1, daemonTimeoutMs_);
                    if (!waitForProcessing_) {
                        return timeoutMs;
                    }
                    if (waitTimeoutSeconds_ <= 0) {
                        return std::max(timeoutMs, 300000);
                    }
                    constexpr int kSyncCompletionSlackMs = 5000;
                    const long long requested =
                        static_cast<long long>(waitTimeoutSeconds_) * 1000LL +
                        kSyncCompletionSlackMs;
                    return std::max(timeoutMs,
                                    static_cast<int>(std::min<long long>(requested, INT_MAX)));
                }();

                if (maxConcurrent_ == 0) {
                    loadTuningSettings(yams::config::get_config_path());
                }

                yams::cli::CliDaemonRequestOptions daemonOpts;
                daemonOpts.accessPolicy = yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
                daemonOpts.readyTimeout =
                    std::chrono::milliseconds(std::max(0, daemonReadyTimeoutMs_));
                daemonOpts.requestTimeout = std::chrono::milliseconds(effectiveDaemonTimeoutMs);

                auto daemonClientCfg = yams::cli::build_cli_daemon_client_config(
                    getExecutor(), explicitDataDir, daemonOpts);

                auto planRes = yams::cli::prepare_cli_daemon_client_plan(
                    daemonClientCfg, daemonOpts.accessPolicy, daemonOpts.readyTimeout);
                if (!planRes) {
                    co_return planRes.error();
                }
                auto daemonPlan = std::move(planRes.value());

                if (daemonPlan.usedInProcessFallback) {
                    const auto reason = scrubDaemonLoadMessage(daemonPlan.fallbackReason);
                    spdlog::info(
                        "add: socket transport unavailable; using in-process transport: {}",
                        reason);
                    if (!cli_->getJsonOutput() && !hashOnly_ && cli_->getVerbose()) {
                        daemonSpinner.pause();
                        std::cout << "Using in-process transport (socket daemon not ready)"
                                  << std::endl;
                        if (!reason.empty()) {
                            std::cout << "  Reason: " << reason << std::endl;
                        }
                        daemonSpinner.resume();
                    }
                }

                auto sanitizedTagsRes = sanitizeStringList(tags_, "Tag", kMaxTagLength);
                if (!sanitizedTagsRes)
                    co_return sanitizedTagsRes.error();
                const auto& sanitizedTags = sanitizedTagsRes.value();

                auto sanitizedDirTagsRes =
                    sanitizeStringList(dirTags_, "Directory tag", kMaxTagLength);
                if (!sanitizedDirTagsRes)
                    co_return sanitizedDirTagsRes.error();
                const auto& sanitizedDirTags = sanitizedDirTagsRes.value();

                auto sanitizedIncludeRes =
                    sanitizeStringList(includePatterns_, "Include pattern", kMaxPatternLength);
                if (!sanitizedIncludeRes)
                    co_return sanitizedIncludeRes.error();
                const auto& sanitizedInclude = sanitizedIncludeRes.value();

                auto sanitizedExcludeRes =
                    sanitizeStringList(excludePatterns_, "Exclude pattern", kMaxPatternLength);
                if (!sanitizedExcludeRes)
                    co_return sanitizedExcludeRes.error();
                const auto& sanitizedExclude = sanitizedExcludeRes.value();

                auto sanitizedMetadataRes = sanitizeMetadata(metadata_);
                if (!sanitizedMetadataRes)
                    co_return sanitizedMetadataRes.error();
                const auto& sanitizedMetadata = sanitizedMetadataRes.value();
                for (const auto& [mk, mv] : sanitizedMetadata) {
                    (void)mv;
                    if (metadata::isReservedMetadataKey(mk)) {
                        co_return Error{ErrorCode::PermissionDenied,
                                        "Metadata key '" + mk + "' uses reserved '" +
                                            std::string(metadata::kReservedMetadataPrefix) +
                                            "' namespace"};
                    }
                }
                const bool hasSingleDocIntegrityFlags =
                    immutable_ || !lockMetaKeys_.empty() || maxActiveLeases_ > 0;
                if (hasSingleDocIntegrityFlags) {
                    bool hasDirTarget = recursive_;
                    for (const auto& p : paths) {
                        std::error_code dirEc;
                        if (p.string() != "-" && std::filesystem::is_directory(p, dirEc)) {
                            hasDirTarget = true;
                            break;
                        }
                    }
                    if (hasDirTarget) {
                        co_return Error{
                            ErrorCode::InvalidArgument,
                            "--immutable, --lock-meta, and --max-active are only supported for "
                            "single-document adds, not directory or recursive adds"};
                    }
                }

                std::string sanitizedCollection = yams::common::trimCopy(collection_);
                if (hasUnsupportedControlChars(sanitizedCollection)) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Collection contains unsupported control characters"};
                }
                if (sanitizedCollection.size() > kMaxCollectionLength) {
                    co_return Error{ErrorCode::InvalidArgument, "Collection name exceeds limit"};
                }
                std::string sanitizedSnapshotId = yams::common::trimCopy(snapshotId_);
                std::string sanitizedSnapshotLabel = yams::common::trimCopy(snapshotLabel_);
                if (hasUnsupportedControlChars(sanitizedSnapshotId) ||
                    hasUnsupportedControlChars(sanitizedSnapshotLabel)) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Snapshot identifiers cannot contain control characters"};
                }
                if (sanitizedSnapshotId.size() > kMaxSnapshotLength ||
                    sanitizedSnapshotLabel.size() > kMaxSnapshotLength) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Snapshot identifiers exceed maximum length"};
                }
                std::string sanitizedMimeType = yams::common::trimCopy(mimeType_);
                if (sanitizedMimeType.size() > kMaxMimeTypeLength) {
                    co_return Error{ErrorCode::InvalidArgument, "MIME type exceeds maximum length"};
                }

                // Separate single files from directories for proper handling
                // Single files should be added directly (to respect --name),
                // directories use include patterns
                std::vector<std::filesystem::path> singleFiles;
                std::map<std::filesystem::path, std::vector<std::string>> groupedPaths;
                for (const auto& p : paths) {
                    if (p.string() == "-") {
                        groupedPaths[p].push_back("-");
                    } else if (std::filesystem::is_directory(p)) {
                        groupedPaths[p];
                    } else {
                        // Single file - add directly to preserve --name behavior
                        singleFiles.push_back(p);
                    }
                }

                // Process each group
                size_t successfulRequests = 0;
                std::vector<std::pair<std::filesystem::path, Error>> daemonFailures;
                size_t totalAdded = 0, totalUpdated = 0, totalSkipped = 0, totalQueued = 0;
                const size_t totalDaemonRequests = singleFiles.size() + groupedPaths.size();
                size_t completedRequests = 0;
                if (daemonSpinner.enabled() && totalDaemonRequests > 0) {
                    daemonSpinner.setShowCount(true);
                    daemonSpinner.setMessage("Adding via daemon");
                    daemonSpinner.setCounts(0, totalDaemonRequests);
                }
                auto pauseProgress = [&]() { daemonSpinner.pause(); };
                auto resumeProgress = [&]() {
                    if (daemonSpinner.enabled() && completedRequests < totalDaemonRequests) {
                        daemonSpinner.resume();
                    }
                };

                json jsonResults = json::array();
                auto recordJsonSuccess = [&](const yams::daemon::AddDocumentResponse& resp,
                                             const std::filesystem::path& path) {
                    const bool queued = resp.documentsAdded == 0 && resp.documentsUpdated == 0 &&
                                        resp.documentsSkipped == 0 &&
                                        indicatesAsyncAcceptance(resp.message);
                    jsonResults.push_back(json{{"path", path.string()},
                                               {"success", true},
                                               {"documentsAdded", resp.documentsAdded},
                                               {"documentsUpdated", resp.documentsUpdated},
                                               {"documentsSkipped", resp.documentsSkipped},
                                               {"queued", queued},
                                               {"extractionStatus", resp.extractionStatus},
                                               {"hash", resp.hash},
                                               {"message", resp.message}});
                };
                auto recordJsonFailure = [&](const std::filesystem::path& path,
                                             const yams::Error& err) {
                    jsonResults.push_back(makeAddFailureJson(path.string(), err));
                };

                auto render = [&](const yams::daemon::AddDocumentResponse& resp,
                                  const std::filesystem::path& path) -> void {
                    const bool queued = resp.documentsAdded == 0 && resp.documentsUpdated == 0 &&
                                        resp.documentsSkipped == 0 &&
                                        indicatesAsyncAcceptance(resp.message);
                    if (queued) {
                        totalQueued++;
                    }
                    if (cli_->getJsonOutput()) {
                        recordJsonSuccess(resp, path);
                        return;
                    }
                    if (hashOnly_) {
                        if (!resp.hash.empty()) {
                            std::cout << resp.hash << '\n';
                        }
                        return;
                    }
                    pauseProgress();
                    if (resp.documentsAdded > 0 || resp.documentsUpdated > 0) {
                        std::cout << "From " << path.string() << ": added=" << resp.documentsAdded
                                  << ", updated=" << resp.documentsUpdated
                                  << ", skipped=" << resp.documentsSkipped << std::endl;
                        if (!resp.hash.empty()) {
                            std::cout << "  Hash: " << resp.hash << std::endl;
                        }
                        if (!resp.message.empty()) {
                            std::cout << "  Note: " << resp.message << std::endl;
                        }
                    } else if (!resp.message.empty() &&
                               (resp.message.find("asynchronous") != std::string::npos ||
                                resp.message.find("deferred") != std::string::npos)) {
                        // Directory adds / deferred adds are processed asynchronously - show
                        // acknowledgment
                        std::cout << "From " << path.string() << ": " << resp.message << std::endl;
                        if (!resp.hash.empty()) {
                            std::cout << "  Hash: " << resp.hash << std::endl;
                        }
                    } else {
                        // Document already exists (skipped) - still show the hash if available
                        std::cout << "No new or updated documents from " << path.string()
                                  << std::endl;
                        if (!resp.hash.empty()) {
                            std::cout << "  Hash: " << resp.hash << std::endl;
                        }
                    }
                    resumeProgress();
                    // Note: Daemon handles FTS5/embedding indexing via PostIngestQueue.
                    // No local lightIndexForHash needed - it would trigger expensive
                    // local storage initialization (40+ seconds) for no benefit.
                };

                const bool forceSyncForInProcess =
                    daemonPlan.resolvedMode == yams::daemon::ClientTransportMode::InProcess;

                // Create a shared client and ingestion service for all adds
                auto sharedClientCfg = yams::daemon::ClientConfig{};
                sharedClientCfg = daemonPlan.config;
                auto sharedClient = std::make_shared<yams::daemon::DaemonClient>(sharedClientCfg);
                yams::app::services::DocumentIngestionService ing(sharedClient);

                // Helper to populate common AddOptions fields
                auto makeBaseOpts = [&]() -> yams::app::services::AddOptions {
                    yams::app::services::AddOptions aopts;
                    aopts.tags = sanitizedTags;
                    aopts.metadata = sanitizedMetadata;
                    aopts.excludePatterns = sanitizedExclude;
                    aopts.collection = sanitizedCollection;
                    aopts.snapshotId = sanitizedSnapshotId;
                    aopts.snapshotLabel = sanitizedSnapshotLabel;
                    aopts.sessionId = activeSessionId;
                    if (!sanitizedMimeType.empty())
                        aopts.mimeType = sanitizedMimeType;
                    aopts.disableAutoMime = disableAutoMime_;
                    aopts.noEmbeddings = noEmbeddings_;
                    // In-process fallback is a one-shot daemon hosted by this CLI process.  If
                    // single-file adds are merely accepted into the async ingest queue, process
                    // teardown can clear PostIngestQueue before the queued task reaches indexing.
                    // Force the dispatcher's synchronous single-file path so the command returns
                    // only after the document is stored.
                    aopts.waitForProcessing =
                        waitForProcessing_ || forceSyncForInProcess || verify_;
                    aopts.waitTimeoutSeconds = waitTimeoutSeconds_;
                    if (cli_->hasExplicitDataDir())
                        aopts.explicitDataDir = cli_->getDataPath();
                    aopts.timeoutMs = effectiveDaemonTimeoutMs;
                    aopts.retries = daemonRetries_;
                    aopts.backoffMs = daemonBackoffMs_;
                    aopts.verify = verify_;
                    aopts.noGitignore = noGitignore_;
                    aopts.ttlSeconds = parsedTtlSeconds;
                    if (!effectiveExpectHash.empty()) {
                        aopts.expectHash = effectiveExpectHash;
                    }
                    aopts.immutable = immutable_;
                    aopts.lockMetaKeys = lockMetaKeys_;
                    aopts.maxActiveLeases = static_cast<uint32_t>(maxActiveLeases_);
                    aopts.leasePrefix = leasePrefix_;
                    aopts.leaseMetadataFilters = parsedLeaseMeta;
                    return aopts;
                };

                // Validate document name once
                std::string sanitizedName = yams::common::trimCopy(documentName_);
                if (sanitizedName.size() > kMaxNameLength) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Document name exceeds maximum length"};
                }
                if (hasUnsupportedControlChars(sanitizedName)) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "Document name contains unsupported control characters"};
                }
                if (!sanitizedName.empty() && singleFiles.size() > 1) {
                    co_return Error{ErrorCode::InvalidArgument,
                                    "--name cannot be used when adding multiple files"};
                }

                // Build batch of AddOptions for single files
                std::vector<yams::app::services::AddOptions> fileBatch;
                fileBatch.reserve(singleFiles.size());
                for (const auto& filePath : singleFiles) {
                    auto aopts = makeBaseOpts();
                    aopts.path = filePath.string();
                    aopts.recursive = false;
                    aopts.name = sanitizedName;
                    fileBatch.push_back(std::move(aopts));
                }

                // Process single files in parallel batch
                if (!fileBatch.empty()) {
                    CliPerfTraceScope addBatchScope("add.daemon_batch", "ok");
                    auto batchResult = co_await ing.addBatchAsync(fileBatch, maxConcurrent_);
                    for (size_t i = 0; i < batchResult.results.size(); ++i) {
                        completedRequests++;
                        const auto& result = batchResult.results[i];
                        if (result) {
                            totalAdded += result.value().documentsAdded;
                            totalUpdated += result.value().documentsUpdated;
                            totalSkipped += result.value().documentsSkipped;
                            render(result.value(), singleFiles[i]);
                            successfulRequests++;
                        } else {
                            pauseProgress();
                            const auto err = result.error();
                            const auto msg = scrubDaemonLoadMessage(err.message);
                            spdlog::warn("Daemon add failed for file '{}': {}",
                                         singleFiles[i].string(), msg);
                            resumeProgress();
                            auto renderedErr = Error{err.code, msg};
                            renderedErr.detailsJson = err.detailsJson;
                            daemonFailures.emplace_back(singleFiles[i], renderedErr);
                            if (cli_->getJsonOutput()) {
                                recordJsonFailure(singleFiles[i], renderedErr);
                            }
                        }
                        if (daemonSpinner.enabled()) {
                            daemonSpinner.setCounts(completedRequests, totalDaemonRequests);
                        }
                    }
                }

                // Build batch of AddOptions for directories
                std::vector<yams::app::services::AddOptions> dirBatch;
                std::vector<std::filesystem::path> dirPaths;
                for (const auto& [dir, files] : groupedPaths) {
                    if (dir.string() == "-") {
                        // Route stdin through daemon instead of falling back to
                        // expensive local service initialization (~40s).
                        std::string stdinContent((std::istreambuf_iterator<char>(std::cin)),
                                                 std::istreambuf_iterator<char>());
                        if (stdinContent.empty()) {
                            co_return Error{ErrorCode::InvalidArgument,
                                            "No content received from stdin"};
                        }
                        auto aopts = makeBaseOpts();
                        aopts.content = std::move(stdinContent);
                        aopts.name = sanitizedName.empty() ? "stdin" : sanitizedName;
                        auto result = co_await ing.addViaDaemonAsync(aopts);
                        if (result) {
                            totalAdded += result.value().documentsAdded;
                            totalUpdated += result.value().documentsUpdated;
                            totalSkipped += result.value().documentsSkipped;
                            render(result.value(), std::filesystem::path("-"));
                            successfulRequests++;
                        } else if (result.error().code != ErrorCode::Conflict &&
                                   result.error().code != ErrorCode::InvalidArgument &&
                                   result.error().code != ErrorCode::PermissionDenied &&
                                   result.error().code != ErrorCode::ResourceExhausted &&
                                   cli_->getAppContext()) {
                            // Socket-only client builds cannot fall back to embedded daemon mode.
                            // Stdin is already buffered here, so preserve `yams add -` usability by
                            // storing through local services when daemon IPC is unavailable.
                            auto appContext = cli_->getAppContext();
                            app::services::StoreDocumentRequest req;
                            req.content = aopts.content;
                            req.name = aopts.name.empty() ? "stdin" : aopts.name;
                            req.tags = tags_;
                            req.noEmbeddings = noEmbeddings_;
                            req.collection = collection_;
                            req.snapshotId = snapshotId_;
                            req.snapshotLabel = snapshotLabel_;
                            req.sessionId = getActiveSessionId(cli_, bypassSession_);
                            req.mimeType = mimeType_;
                            req.disableAutoMime = disableAutoMime_;
                            req.ttlSeconds = parsedTtlSeconds;
                            if (!effectiveExpectHash.empty()) {
                                req.expectHash = effectiveExpectHash;
                            }
                            req.immutable = immutable_;
                            req.lockMetaKeys = lockMetaKeys_;
                            req.maxActiveLeases = static_cast<uint32_t>(maxActiveLeases_);
                            req.leasePrefix = leasePrefix_;
                            req.leaseMetadataFilters = parsedLeaseMeta;
                            for (const auto& [key, value] : aopts.metadata) {
                                req.metadata[key] = value;
                            }

                            auto documentService = app::services::makeDocumentService(*appContext);
                            auto local = documentService
                                             ? documentService->store(req)
                                             : Result<app::services::StoreDocumentResponse>(
                                                   Error{ErrorCode::NotInitialized,
                                                         "Failed to create document service"});
                            if (local) {
                                totalAdded++;
                                if (cli_->getJsonOutput()) {
                                    jsonResults.push_back(json{{"path", "-"},
                                                               {"hash", local.value().hash},
                                                               {"success", true}});
                                } else if (hashOnly_) {
                                    if (!local.value().hash.empty()) {
                                        std::cout << local.value().hash << '\n';
                                    }
                                } else {
                                    std::cout
                                        << "Added document: " << local.value().hash.substr(0, 16)
                                        << "..." << std::endl;
                                }
                                successfulRequests++;
                            } else {
                                const auto err = local.error();
                                daemonFailures.emplace_back(std::filesystem::path("-"), err);
                                if (cli_->getJsonOutput()) {
                                    recordJsonFailure(std::filesystem::path("-"), err);
                                }
                            }
                        } else {
                            const auto err = result.error();
                            const auto msg = scrubDaemonLoadMessage(err.message);
                            auto renderedErr = Error{err.code, msg};
                            renderedErr.detailsJson = err.detailsJson;
                            daemonFailures.emplace_back(std::filesystem::path("-"), renderedErr);
                            if (cli_->getJsonOutput()) {
                                recordJsonFailure(std::filesystem::path("-"), renderedErr);
                            }
                        }
                        continue;
                    }
                    auto aopts = makeBaseOpts();
                    aopts.path = dir.string();
                    aopts.recursive = true;
                    aopts.includePatterns = sanitizedInclude;
                    aopts.directoryTags = sanitizedDirTags;
                    aopts.name = sanitizedName;
                    dirBatch.push_back(std::move(aopts));
                    dirPaths.push_back(dir);
                }

                // Process directories in parallel batch
                if (!dirBatch.empty()) {
                    auto batchResult = co_await ing.addBatchAsync(dirBatch, maxConcurrent_);
                    for (size_t i = 0; i < batchResult.results.size(); ++i) {
                        completedRequests++;
                        const auto& result = batchResult.results[i];
                        if (result) {
                            totalAdded += result.value().documentsAdded;
                            totalUpdated += result.value().documentsUpdated;
                            totalSkipped += result.value().documentsSkipped;
                            render(result.value(), dirPaths[i]);
                            successfulRequests++;
                        } else {
                            pauseProgress();
                            const auto err = result.error();
                            const auto msg = scrubDaemonLoadMessage(err.message);
                            spdlog::warn("Daemon add failed for directory '{}': {}",
                                         dirPaths[i].string(), msg);
                            resumeProgress();
                            auto renderedErr = Error{err.code, msg};
                            renderedErr.detailsJson = err.detailsJson;
                            daemonFailures.emplace_back(dirPaths[i], renderedErr);
                            if (cli_->getJsonOutput()) {
                                recordJsonFailure(dirPaths[i], renderedErr);
                            }
                        }
                        if (daemonSpinner.enabled()) {
                            daemonSpinner.setCounts(completedRequests, totalDaemonRequests);
                        }
                    }
                }
                daemonSpinner.pause();

                const size_t daemonRequestsAttempted = successfulRequests + daemonFailures.size();
                if (daemonRequestsAttempted > 0) {
                    if (cli_->getJsonOutput()) {
                        emitAddJsonOutput(std::move(jsonResults),
                                          json{{"added", totalAdded},
                                               {"updated", totalUpdated},
                                               {"skipped", totalSkipped},
                                               {"queued", totalQueued},
                                               {"failed", daemonFailures.size()}});
                    } else if (!hashOnly_) {
                        if (totalAdded == 0 && totalUpdated == 0 && totalSkipped == 0 &&
                            totalQueued > 0) {
                            std::cout << "Summary: queued=" << totalQueued
                                      << " for asynchronous processing";
                        } else {
                            std::cout << "Summary: added=" << totalAdded
                                      << ", updated=" << totalUpdated
                                      << ", skipped=" << totalSkipped;
                            if (totalQueued > 0) {
                                std::cout << ", queued=" << totalQueued;
                            }
                        }
                        if (!daemonFailures.empty()) {
                            std::cout << ", failed=" << daemonFailures.size();
                        }
                        std::cout << std::endl;
                    }
                }
                if (!daemonFailures.empty()) {
                    const auto& [failedPath, failure] = daemonFailures.front();
                    std::ostringstream oss;
                    oss << "Failed to add '" << failedPath.string() << "': " << failure.message;
                    Error outErr{failure.code, oss.str()};
                    outErr.detailsJson = failure.detailsJson;
                    co_return outErr;
                }

                if (daemonRequestsAttempted > 0) {
                    co_return Result<void>();
                }
            }

            // Fall back to service-based execution (no stdin — that's handled via daemon above)
            co_return executeWithServices();

        } catch (const std::exception& e) {
            co_return Error{ErrorCode::Unknown, std::string("Unexpected error: ") + e.what()};
        }
    }

private:
    static json makeAddFailureJson(const std::string& pathStr, const yams::Error& err) {
        json item{{"path", pathStr},
                  {"success", false},
                  {"error", err.message},
                  {"code", static_cast<int>(err.code)}};
        if ((err.code == ErrorCode::Conflict || err.code == ErrorCode::ResourceExhausted) &&
            err.detailsJson.has_value() && !err.detailsJson->empty()) {
            const auto parsed = json::parse(*err.detailsJson, nullptr, false);
            if (parsed.is_object()) {
                for (const char* field :
                     {"current_hash", "current_version", "current_metadata", "active_count",
                      "max_active", "path_prefix", "lease_metadata"}) {
                    if (parsed.contains(field)) {
                        item[field] = parsed[field];
                    }
                }
            }
        }
        return item;
    }

    boost::asio::awaitable<Result<void>> executeChanged() {
        if (!targetPaths_.empty() || !legacyTargetPath_.empty() || !documentName_.empty())
            co_return Error{
                ErrorCode::InvalidArgument,
                "--changed takes its own optional directory; do not combine paths/--name"};
        const auto files =
            readRepoFiles(changedDirectory_.empty() ? std::filesystem::current_path()
                                                    : std::filesystem::path(changedDirectory_),
                          true);
        auto difference = cli_->repoFreshness(files);
        if (!difference)
            co_return difference.error();
        auto metadataResult = sanitizeMetadata(metadata_);
        if (!metadataResult)
            co_return metadataResult.error();
        auto metadata = std::move(metadataResult.value());
        metadata["worktree"] = files.worktree;
        metadata["branch"] = files.branch;
        metadata["repo_root"] = files.root.generic_string();
        const auto matchesFilters = [&](const std::filesystem::path& path) {
            const auto relative = path.lexically_relative(files.root).generic_string();
            const auto matches = [&](const auto& pattern) {
                return yams::app::services::utils::matchGlob(relative, pattern) ||
                       yams::app::services::utils::matchGlob(path.filename().string(), pattern);
            };
            return (includePatterns_.empty() ||
                    std::any_of(includePatterns_.begin(), includePatterns_.end(), matches)) &&
                   !std::any_of(excludePatterns_.begin(), excludePatterns_.end(), matches);
        };
        yams::cli::CliDaemonRequestOptions daemonOptions;
        daemonOptions.accessPolicy = yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
        daemonOptions.requestTimeout = std::chrono::milliseconds(std::max(30000, daemonTimeoutMs_));
        const auto config = yams::cli::build_cli_daemon_client_config(
            getExecutor(),
            cli_->hasExplicitDataDir() ? cli_->getDataPath() : std::filesystem::path{},
            daemonOptions);
        auto plan = yams::cli::prepare_cli_daemon_client_plan(config, daemonOptions.accessPolicy);
        if (!plan)
            co_return plan.error();
        auto client = std::make_shared<yams::daemon::DaemonClient>(plan.value().config);
        auto capabilities = co_await client->status();
        if (!capabilities)
            co_return capabilities.error();
        if (!capabilities.value().supportsPathUnlink)
            co_return Error{ErrorCode::InvalidState,
                            "Incremental worktree ingestion requires path-location support; "
                            "upgrade or restart the daemon before retrying"};
        yams::app::services::DocumentIngestionService ingestion(client);
        std::size_t added = 0;
        std::size_t removed = 0;
        for (const auto& path : difference.value().changed) {
            if (!matchesFilters(path))
                continue;
            yams::app::services::AddOptions options;
            options.path = path.string();
            options.metadata = metadata;
            options.tags = tags_;
            options.noEmbeddings = noEmbeddings_;
            options.collection = collection_;
            options.verify = verify_;
            options.waitForProcessing = true;
            options.waitTimeoutSeconds = waitTimeoutSeconds_;
            options.timeoutMs = std::max(30000, daemonTimeoutMs_);
            auto result = co_await ingestion.addViaDaemonAsync(options);
            if (!result)
                co_return result.error();
            if (result.value().hash.empty() || indicatesAsyncAcceptance(result.value().message))
                co_return Error{ErrorCode::InvalidState,
                                "Changed-file ingestion was queued, not committed; check status "
                                "--repo before retrying"};
            if (hashOnly_ && !cli_->getJsonOutput()) {
                std::cout << result.value().hash << '\n';
            }
            ++added;
        }
        // Retire only missing snapshot locations. The distinct operation fails closed on
        // older/reconnected daemons; never convert unsupported unlink into legacy hash delete.
        for (const auto& path : difference.value().missing) {
            if (!matchesFilters(path) || std::filesystem::exists(path))
                continue;
            yams::daemon::UnlinkPathRequest request;
            request.path = path.generic_string();
            auto deleted = co_await client->unlinkPath(request);
            if (!deleted) {
                if (deleted.error().code == ErrorCode::NotFound)
                    continue; // Already retired by another reconciliation.
                co_return deleted.error();
            }
            if (deleted.value().failureCount != 0)
                co_return Error{ErrorCode::IOError, "Failed to retire missing indexed path"};
            removed += deleted.value().successCount;
        }
        if (cli_->getJsonOutput()) {
            std::cout << json{{"repo", files.root.string()},
                              {"worktree", files.worktree},
                              {"branch", files.branch},
                              {"added", added},
                              {"removed", removed}}
                             .dump()
                      << '\n';
        } else if (!hashOnly_) {
            std::cout << "Changed index: " << added << " added/updated, " << removed
                      << " removed (worktree=" << files.worktree << ", branch=" << files.branch
                      << ")\n";
        }
        co_return Result<void>();
    }

    Result<void> executeWithServices() {
        // Get app context and services
        auto appContext = cli_->getAppContext();
        if (!appContext) {
            // Surface storage init hint (e.g., FTS5 repair guidance)
            auto initHint = cli_->ensureStorageInitialized();
            if (!initHint) {
                return Error{initHint.error().code,
                             std::string("Failed to initialize app context: ") +
                                 initHint.error().message};
            }
            return Error{ErrorCode::NotInitialized, "Failed to initialize app context"};
        }

        // Build effective path list
        std::vector<std::filesystem::path> paths;
        if (!targetPaths_.empty()) {
            paths = targetPaths_;
        } else if (!legacyTargetPath_.empty()) {
            paths.push_back(legacyTargetPath_);
        } else {
            paths.push_back(std::filesystem::path("-"));
        }
        if (!yams::common::trimCopy(documentName_).empty() && paths.size() > 1) {
            return Error{ErrorCode::InvalidArgument,
                         "--name cannot be used when adding multiple files"};
        }

        if (cli_->getJsonOutput()) {
            json jsonResults = json::array();
            std::size_t added = 0;
            std::size_t skipped = 0;
            std::size_t failed = 0;

            for (const auto& p : paths) {
                if (p.string() == "-") {
                    auto r = storeFromStdinWithServicesRaw(*appContext);
                    if (r) {
                        auto indexResult = lightIndexForLocalSearch(*appContext, r.value().hash);
                        if (!indexResult) {
                            ++failed;
                            jsonResults.push_back(
                                json{{"path", "-"},
                                     {"success", false},
                                     {"error", indexResult.error().message},
                                     {"code", static_cast<int>(indexResult.error().code)}});
                            continue;
                        }
                        ++added;
                        jsonResults.push_back(json{{"path", "-"},
                                                   {"success", true},
                                                   {"documentsAdded", 1},
                                                   {"documentsUpdated", 0},
                                                   {"documentsSkipped", 0},
                                                   {"hash", r.value().hash}});
                    } else {
                        ++failed;
                        jsonResults.push_back(makeAddFailureJson("-", r.error()));
                    }
                    continue;
                }

                if (!std::filesystem::exists(p)) {
                    ++failed;
                    jsonResults.push_back(json{{"path", p.string()},
                                               {"success", false},
                                               {"error", "Path not found"},
                                               {"code", static_cast<int>(ErrorCode::NotFound)}});
                    continue;
                }

                if (std::filesystem::is_directory(p)) {
                    auto r = storeDirectoryWithServicesRaw(*appContext, p);
                    if (r) {
                        std::size_t indexFailures = 0;
                        for (const auto& file : r.value().results) {
                            if (file.success && !file.hash.empty()) {
                                auto indexResult = lightIndexForLocalSearch(*appContext, file.hash);
                                if (!indexResult) {
                                    ++indexFailures;
                                    spdlog::warn("local light index failed for {}: {}", file.path,
                                                 indexResult.error().message);
                                }
                            }
                        }
                        added += r.value().filesIndexed;
                        skipped += r.value().filesSkipped;
                        failed += r.value().filesFailed + indexFailures;
                        jsonResults.push_back(
                            json{{"path", p.string()},
                                 {"success", r.value().filesFailed == 0 && indexFailures == 0},
                                 {"documentsAdded", r.value().filesIndexed},
                                 {"documentsUpdated", 0},
                                 {"documentsSkipped", r.value().filesSkipped},
                                 {"filesProcessed", r.value().filesProcessed},
                                 {"filesFailed", r.value().filesFailed + indexFailures}});
                    } else {
                        ++failed;
                        jsonResults.push_back(makeAddFailureJson(p.string(), r.error()));
                    }
                    continue;
                }

                auto r = storeFileWithServicesRaw(*appContext, p);
                if (r) {
                    auto indexResult = lightIndexForLocalSearch(*appContext, r.value().hash);
                    if (!indexResult) {
                        ++failed;
                        jsonResults.push_back(makeAddFailureJson(p.string(), indexResult.error()));
                        continue;
                    }
                    ++added;
                    jsonResults.push_back(json{{"path", p.string()},
                                               {"success", true},
                                               {"documentsAdded", 1},
                                               {"documentsUpdated", 0},
                                               {"documentsSkipped", 0},
                                               {"hash", r.value().hash}});
                } else {
                    ++failed;
                    jsonResults.push_back(makeAddFailureJson(p.string(), r.error()));
                }
            }

            emitAddJsonOutput(std::move(jsonResults), json{{"added", added},
                                                           {"updated", 0},
                                                           {"skipped", skipped},
                                                           {"queued", 0},
                                                           {"failed", failed}});
            return Result<void>();
        }

        if (hashOnly_) {
            std::size_t failed = 0;
            std::string firstError;
            for (const auto& p : paths) {
                if (p.string() == "-") {
                    auto r = storeFromStdinWithServicesRaw(*appContext);
                    if (!r) {
                        ++failed;
                        if (firstError.empty()) {
                            firstError = r.error().message;
                        }
                        continue;
                    }
                    auto indexResult = lightIndexForLocalSearch(*appContext, r.value().hash);
                    if (!indexResult) {
                        ++failed;
                        if (firstError.empty()) {
                            firstError = indexResult.error().message;
                        }
                        continue;
                    }
                    if (!r.value().hash.empty()) {
                        std::cout << r.value().hash << '\n';
                    }
                    continue;
                }
                if (!std::filesystem::exists(p)) {
                    ++failed;
                    if (firstError.empty()) {
                        firstError = "Path not found: " + p.string();
                    }
                    continue;
                }
                if (std::filesystem::is_directory(p)) {
                    auto r = storeDirectoryWithServicesRaw(*appContext, p);
                    if (!r) {
                        ++failed;
                        if (firstError.empty()) {
                            firstError = r.error().message;
                        }
                        continue;
                    }
                    failed += r.value().filesFailed;
                    for (const auto& file : r.value().results) {
                        if (file.success && !file.hash.empty()) {
                            auto indexResult = lightIndexForLocalSearch(*appContext, file.hash);
                            if (!indexResult) {
                                ++failed;
                                if (firstError.empty()) {
                                    firstError = indexResult.error().message;
                                }
                                continue;
                            }
                            std::cout << file.hash << '\n';
                        }
                    }
                    continue;
                }
                auto r = storeFileWithServicesRaw(*appContext, p);
                if (!r) {
                    ++failed;
                    if (firstError.empty()) {
                        firstError = r.error().message;
                    }
                    continue;
                }
                auto indexResult = lightIndexForLocalSearch(*appContext, r.value().hash);
                if (!indexResult) {
                    ++failed;
                    if (firstError.empty()) {
                        firstError = indexResult.error().message;
                    }
                    continue;
                }
                if (!r.value().hash.empty()) {
                    std::cout << r.value().hash << '\n';
                }
            }
            if (failed > 0) {
                return Error{ErrorCode::IOError, firstError.empty()
                                                     ? "Failed to add one or more documents"
                                                     : firstError};
            }
            return Result<void>();
        }

        // Iterate and process each path
        size_t ok = 0, failed = 0;
        for (const auto& p : paths) {
            if (p.string() == "-") {
                auto r = storeFromStdinWithServices(*appContext);
                if (r) {
                    ok++;
                } else {
                    failed++;
                }
                continue;
            }
            if (!std::filesystem::exists(p)) {
                spdlog::warn("Path not found: {}", p.string());
                failed++;
                continue;
            }
            if (std::filesystem::is_directory(p)) {
                auto r = storeDirectoryWithServices(*appContext, p);
                if (r) {
                    ok++;
                } else {
                    failed++;
                }
            } else {
                auto r = storeFileWithServices(*appContext, p);
                if (r) {
                    ok++;
                } else {
                    failed++;
                }
            }
        }

        std::cout << "Completed add: " << ok << " ok, " << failed << " failed" << std::endl;
        return Result<void>();
    }

    bool isLightIndexCandidate(const metadata::DocumentInfo& info,
                               std::size_t maxBytes = 2ULL * 1024ULL * 1024ULL) const {
        if (info.fileSize > 0 && static_cast<std::size_t>(info.fileSize) > maxBytes) {
            return false;
        }

        auto& detector = yams::detection::FileTypeDetector::instance();
        if (!info.mimeType.empty() && detector.isTextMimeType(info.mimeType)) {
            return true;
        }
        if (!info.fileExtension.empty()) {
            auto detectedMime =
                yams::detection::FileTypeDetector::getMimeTypeFromExtension(info.fileExtension);
            return !detectedMime.empty() && detector.isTextMimeType(detectedMime);
        }
        return false;
    }

    Result<void> waitForLocalLightIndex(const app::services::AppContext& appContext,
                                        const std::string& hash) const {
        if (!waitForProcessing_ || hash.empty()) {
            return Result<void>();
        }
        if (!appContext.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "metadata repository not available"};
        }

        auto initial = appContext.metadataRepo->getDocumentByHash(hash);
        if (!initial) {
            return initial.error();
        }
        if (!initial.value().has_value()) {
            return Error{ErrorCode::NotFound, "document not found by hash"};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        if (!isLightIndexCandidate(*initial.value())) {
            return Result<void>();
        }

        const auto deadline =
            waitTimeoutSeconds_ <= 0
                ? std::chrono::steady_clock::time_point::max()
                : std::chrono::steady_clock::now() + std::chrono::seconds(waitTimeoutSeconds_);
        while (std::chrono::steady_clock::now() < deadline) {
            auto doc = appContext.metadataRepo->getDocumentByHash(hash);
            if (!doc) {
                return doc.error();
            }
            if (doc.value().has_value()) {
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                const auto& info = *doc.value();
                if (info.contentExtracted &&
                    info.extractionStatus == metadata::ExtractionStatus::Success) {
                    return Result<void>();
                }
                if (info.extractionStatus == metadata::ExtractionStatus::Failed ||
                    info.extractionStatus == metadata::ExtractionStatus::Skipped) {
                    return Error{
                        ErrorCode::InvalidData,
                        "Local text indexing ended with status: " +
                            metadata::ExtractionStatusUtils::toString(info.extractionStatus)};
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }

        return Error{ErrorCode::Timeout, "Timed out waiting for local text indexing"};
    }

    Result<void> lightIndexForLocalSearch(const app::services::AppContext& appContext,
                                          const std::string& hash) const {
        if (hash.empty()) {
            return Result<void>();
        }
        auto searchService = app::services::makeSearchService(appContext);
        if (!searchService) {
            if (waitForProcessing_) {
                return Error{ErrorCode::NotInitialized, "Failed to create search service"};
            }
            spdlog::warn("local light index skipped: Failed to create search service");
            return Result<void>();
        }
        auto indexResult = searchService->lightIndexForHash(hash);
        if (!indexResult) {
            if (waitForProcessing_) {
                return indexResult.error();
            }
            spdlog::warn("local light index failed: {}", indexResult.error().message);
            return Result<void>();
        }
        return waitForLocalLightIndex(appContext, hash);
    }

    Result<void> storeFromStdinWithServices(const app::services::AppContext& appContext) {
        auto result = storeFromStdinWithServicesRaw(appContext);
        if (!result) {
            return result.error();
        }

        outputServiceResult(result.value());
        auto indexResult = lightIndexForLocalSearch(appContext, result.value().hash);
        if (!indexResult) {
            return indexResult.error();
        }
        return Result<void>();
    }

    Result<app::services::StoreDocumentResponse>
    storeFromStdinWithServicesRaw(const app::services::AppContext& appContext) {
        auto documentService = app::services::makeDocumentService(appContext);
        if (!documentService) {
            return Error{ErrorCode::NotInitialized, "Failed to create document service"};
        }

        // Read all content from stdin (preserve bytes/newlines)
        std::string content((std::istreambuf_iterator<char>(std::cin)),
                            std::istreambuf_iterator<char>());

        if (content.empty()) {
            return Error{ErrorCode::InvalidArgument, "No content received from stdin"};
        }

        // Build service request
        app::services::StoreDocumentRequest req;
        req.content = content;
        const auto trimmedName = yams::common::trimCopy(documentName_);
        req.name = trimmedName.empty() ? "stdin" : trimmedName;
        req.tags = tags_;
        req.noEmbeddings = noEmbeddings_;
        req.collection = collection_;
        req.snapshotId = snapshotId_;
        req.snapshotLabel = snapshotLabel_;
        req.sessionId = getActiveSessionId(cli_, bypassSession_);

        // Parse metadata key=value pairs using shared comma-aware parser
        auto parsedMeta = sanitizeMetadata(metadata_);
        if (!parsedMeta) {
            return parsedMeta.error();
        }
        for (const auto& [key, value] : parsedMeta.value()) {
            req.metadata[key] = value;
        }

        if (!mimeType_.empty()) {
            req.mimeType = mimeType_;
        }
        req.disableAutoMime = disableAutoMime_;
        if (!ttlRaw_.empty()) {
            auto ttlRes = parseTtlDurationSeconds(ttlRaw_);
            if (!ttlRes) {
                return ttlRes.error();
            }
            req.ttlSeconds = ttlRes.value();
        }
        if (ifNotExists_ && !expectHash_.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "--if-not-exists and --expect-hash are mutually exclusive"};
        }
        if (ifNotExists_) {
            req.expectHash = "none";
        } else if (!expectHash_.empty()) {
            req.expectHash = yams::common::trimCopy(expectHash_);
        }
        req.immutable = immutable_;
        req.lockMetaKeys = lockMetaKeys_;
        req.maxActiveLeases = static_cast<uint32_t>(maxActiveLeases_);
        req.leasePrefix = leasePrefix_;
        if (!leaseMetaRaw_.empty()) {
            auto lmRes = sanitizeMetadata(leaseMetaRaw_);
            if (!lmRes) {
                return lmRes.error();
            }
            for (const auto& [k, v] : lmRes.value()) {
                req.leaseMetadataFilters[k] = v;
            }
        }

        return documentService->store(req);
    }

    Result<void> storeFileWithServices(const app::services::AppContext& appContext,
                                       const std::filesystem::path& filePath) {
        auto result = storeFileWithServicesRaw(appContext, filePath);
        if (!result) {
            return result.error();
        }

        outputServiceResult(result.value());
        auto indexResult = lightIndexForLocalSearch(appContext, result.value().hash);
        if (!indexResult) {
            return indexResult.error();
        }
        return Result<void>();
    }

    Result<app::services::StoreDocumentResponse>
    storeFileWithServicesRaw(const app::services::AppContext& appContext,
                             const std::filesystem::path& filePath) {
        auto documentService = app::services::makeDocumentService(appContext);
        if (!documentService) {
            return Error{ErrorCode::NotInitialized, "Failed to create document service"};
        }

        // Build service request
        app::services::StoreDocumentRequest req;
        req.path = filePath.string();
        const auto trimmedName = yams::common::trimCopy(documentName_);
        if (!trimmedName.empty()) {
            req.name = trimmedName;
        }
        req.tags = tags_;
        req.noEmbeddings = noEmbeddings_;
        req.collection = collection_;
        req.snapshotId = snapshotId_;
        req.snapshotLabel = snapshotLabel_;
        req.sessionId = getActiveSessionId(cli_, bypassSession_);

        // Parse metadata key=value pairs using shared comma-aware parser
        auto parsedMeta = sanitizeMetadata(metadata_);
        if (!parsedMeta) {
            return parsedMeta.error();
        }
        for (const auto& [key, value] : parsedMeta.value()) {
            req.metadata[key] = value;
        }

        if (!mimeType_.empty()) {
            req.mimeType = mimeType_;
        }
        req.disableAutoMime = disableAutoMime_;
        if (!ttlRaw_.empty()) {
            auto ttlRes = parseTtlDurationSeconds(ttlRaw_);
            if (!ttlRes) {
                return ttlRes.error();
            }
            req.ttlSeconds = ttlRes.value();
        }
        if (ifNotExists_ && !expectHash_.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "--if-not-exists and --expect-hash are mutually exclusive"};
        }
        if (ifNotExists_) {
            req.expectHash = "none";
        } else if (!expectHash_.empty()) {
            req.expectHash = yams::common::trimCopy(expectHash_);
        }
        req.immutable = immutable_;
        req.lockMetaKeys = lockMetaKeys_;
        req.maxActiveLeases = static_cast<uint32_t>(maxActiveLeases_);
        req.leasePrefix = leasePrefix_;
        if (!leaseMetaRaw_.empty()) {
            auto lmRes = sanitizeMetadata(leaseMetaRaw_);
            if (!lmRes) {
                return lmRes.error();
            }
            for (const auto& [k, v] : lmRes.value()) {
                req.leaseMetadataFilters[k] = v;
            }
        }

        return documentService->store(req);
    }

    Result<void> storeDirectoryWithServices(const app::services::AppContext& appContext,
                                            const std::filesystem::path& dirPath) {
        auto result = storeDirectoryWithServicesRaw(appContext, dirPath);
        if (!result) {
            return result.error();
        }

        const auto& resp = result.value();
        if (cli_->getJsonOutput() || cli_->getVerbose()) {
            json output;
            output["files_processed"] = resp.filesProcessed;
            output["files_indexed"] = resp.filesIndexed;
            output["files_skipped"] = resp.filesSkipped;
            output["files_failed"] = resp.filesFailed;
            output["directory"] = resp.directoryPath;
            output["collection"] = resp.collection;

            if (cli_->getVerbose()) {
                json files = json::array();
                for (const auto& file : resp.results) {
                    json fileObj;
                    fileObj["path"] = file.path;
                    fileObj["hash"] = file.hash;
                    fileObj["size"] = file.sizeBytes;
                    fileObj["success"] = file.success;
                    if (file.error) {
                        fileObj["error"] = file.error.value();
                    }
                    files.push_back(fileObj);
                }
                output["files"] = files;
            }

            std::cout << output.dump(2) << std::endl;
        } else {
            std::cout << "Processed " << resp.filesProcessed << " files"
                      << " (" << resp.filesIndexed << " indexed, " << resp.filesSkipped
                      << " skipped, " << resp.filesFailed << " failed)" << std::endl;
        }

        for (const auto& f : resp.results) {
            if (f.success && !f.hash.empty()) {
                auto indexResult = lightIndexForLocalSearch(appContext, f.hash);
                if (!indexResult) {
                    return indexResult.error();
                }
            }
        }

        return Result<void>();
    }

    Result<app::services::AddDirectoryResponse>
    storeDirectoryWithServicesRaw(const app::services::AppContext& appContext,
                                  const std::filesystem::path& dirPath) {
        if (!recursive_) {
            return Error{ErrorCode::InvalidArgument, "Directory specified but --recursive not set"};
        }

        // Use IndexingService for directory operations
        auto indexingService = app::services::makeIndexingService(appContext);
        if (!indexingService) {
            return Error{ErrorCode::NotInitialized, "Failed to create indexing service"};
        }

        // Build IndexingService request
        app::services::AddDirectoryRequest req;
        req.directoryPath = dirPath.string();
        req.collection = collection_;
        req.tags = tags_;
        req.directoryTags = dirTags_;
        req.includePatterns = includePatterns_;
        req.excludePatterns = excludePatterns_;
        req.recursive = recursive_;
        req.verify = verify_;
        req.noEmbeddings = noEmbeddings_;

        // Session-isolated memory (PBI-082): tag documents with active session
        req.sessionId = getActiveSessionId(cli_, bypassSession_);

        // Parse metadata key=value pairs using shared comma-aware parser
        auto parsedMeta = sanitizeMetadata(metadata_);
        if (!parsedMeta) {
            return parsedMeta.error();
        }
        for (const auto& [key, value] : parsedMeta.value()) {
            req.metadata[key] = value;
        }

        return indexingService->addDirectory(req);
    }

    void outputServiceResult(const app::services::StoreDocumentResponse& result) {
        if (cli_->getJsonOutput()) {
            json output;
            output["hash"] = result.hash;
            output["bytes_stored"] = result.bytesStored;
            output["bytes_deduped"] = result.bytesDeduped;
            std::cout << output.dump(2) << std::endl;
        } else {
            std::cout << "Added document: " << result.hash.substr(0, 16) << "..." << std::endl;
            if (cli_->getVerbose()) {
                std::cout << "  Bytes stored: " << ui::format_bytes(result.bytesStored)
                          << std::endl;
                std::cout << "  Bytes deduped: " << ui::format_bytes(result.bytesDeduped)
                          << std::endl;
            }
        }
    }

    // Member variables
    YamsCLI* cli_ = nullptr;

    // Sync extraction wait options (must be declared before registerCommand uses them)
    bool waitForProcessing_ = false;
    int waitTimeoutSeconds_ = 30;

    // Multi-path support
    std::vector<std::filesystem::path> targetPaths_;
    std::filesystem::path legacyTargetPath_;
    std::string documentName_;
    std::vector<std::string> tags_;
    std::vector<std::string> dirTags_;
    CLI::Option* changedOption_{nullptr};
    std::string changedDirectory_;
    std::vector<std::string> metadata_;
    std::string mimeType_;
    bool disableAutoMime_ = false;
    bool noEmbeddings_ = false;

    // Collection and snapshot options
    std::string collection_;
    std::string snapshotId_;
    std::string snapshotLabel_;

    // Directory options
    bool recursive_ = false;
    std::vector<std::string> includePatterns_;
    std::vector<std::string> excludePatterns_;
    bool verify_ = false;
    bool noGitignore_ = false;

    // Session isolation options (PBI-082)
    bool bypassSession_ = false;

    // Scratchpad / TTL / CAS / integrity / lease-cap options
    std::string ttlRaw_;
    std::string expectHash_;
    bool ifNotExists_ = false;
    bool immutable_ = false;
    std::vector<std::string> lockMetaKeys_;
    int maxActiveLeases_ = 0;
    std::string leasePrefix_;
    std::vector<std::string> leaseMetaRaw_;
    std::string format_ = "text";
    bool hashOnly_ = false;

    // Daemon interaction controls
    int daemonTimeoutMs_ = 5000; // Raised automatically for --sync / wait-for-processing paths
    int daemonRetries_ = 3;
    int daemonBackoffMs_ = 250;
    int maxConcurrent_ = 0;
    int daemonReadyTimeoutMs_ = 10000;
};

// Factory function
std::unique_ptr<ICommand> createAddCommand() {
    return std::make_unique<AddCommand>();
}

} // namespace yams::cli
