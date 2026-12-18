#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "file_history_json.h"
#include <yams/app/services/factory.hpp>
#include <yams/app/services/list_input_resolver.hpp>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/metadata_arg_parser.h>
#include <yams/cli/result_helpers.h>
#include <yams/cli/time_filters.h>
#include <yams/cli/time_parser.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/detection/file_type_detector.h>
#include <yams/diff/unified_diff.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/tree_builder.h>

namespace yams::cli {

namespace fs = std::filesystem;
using json = nlohmann::json;

namespace {

std::string formatLocalTime(std::time_t value, const char* format) {
    static std::mutex timeMutex;
    std::tm tm{};
    {
        std::lock_guard<std::mutex> lock(timeMutex);
        if (const std::tm* local = std::localtime(&value)) { // NOLINT(concurrency-mt-unsafe)
            tm = *local;
        } else {
            return {};
        }
    }

    char buffer[100]{};
    if (std::strftime(buffer, sizeof(buffer), format, &tm) == 0) {
        return {};
    }
    return std::string(buffer);
}

} // namespace

class ListCommand : public ICommand {
public:
    std::string getName() const override { return "list"; }

    std::string getDescription() const override { return "List stored documents"; }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("list", getDescription());
        if (cli_)
            cli_->registerReadOptions(*cmd);
        cmd->alias("ls"); // Add ls as alias for list

        cmd->add_option("--name,-p,--pattern,--path", namePattern_,
                        "Filter by name/path pattern (supports wildcards: * and ?)");
        cmd->add_flag("--cwd,--here", scopeToCwd_, "Scope listing to current working directory");
        // Positional pattern argument (uses same variable as --name/--pattern)
        auto* positional = cmd->add_option("positional_pattern", positionalName_,
                                           "Name or path pattern (positional argument)");
        positional->type_name("PATTERN");

        cmd->add_option("--format", format_, "Output format: table, json, csv, minimal")
            ->default_val("table")
            ->check(CLI::IsMember({"table", "json", "csv", "minimal"}));
        cmd->add_flag("--json", jsonFlag_, "Output in JSON format (shorthand for --format json)");

        cmd->add_option("--sort", sortBy_, "Sort by: name, size, date, hash")
            ->default_val("date")
            ->check(CLI::IsMember({"name", "size", "date", "hash"}));

        cmd->add_flag("--reverse,-r", reverse_, "Reverse sort order");
        cmd->add_option("--limit,-n", limit_, "Limit number of results (0 = unlimited)")
            ->default_val(100)
            ->check(CLI::NonNegativeNumber);
        cmd->add_option("--offset", offset_, "Offset for pagination")
            ->default_val(0)
            ->check(CLI::NonNegativeNumber);
        cmd->add_option("--recent", recentCount_,
                        "Show at most N most recent documents, one per line")
            ->check(CLI::PositiveNumber);
        cmd->add_flag("-v,--verbose", verbose_, "Show detailed information");
        cmd->add_flag("--paths-only", pathsOnly_,
                      "Output only file paths, one per line (useful for scripting)");
        cmd->add_flag("--latest-per-name", latestPerName_,
                      "Show only the latest live version per document path/name");

        // New options for enhanced metadata display
        cmd->add_flag("--show-snippets", showSnippets_, "Show content previews (default: true)")
            ->default_val(true);
        cmd->add_flag("--show-metadata,--include-metadata", showMetadata_,
                      "Show all metadata for each document");
        cmd->add_flag("--show-tags", showTags_, "Show document tags (default: true)")
            ->default_val(true);
        cmd->add_flag("--group-by-session", groupBySession_, "Group documents by time periods");
        cmd->add_option("--snippet-length", snippetLength_, "Length of content snippets")
            ->default_val(50);
        cmd->add_flag("--no-snippets", noSnippets_, "Disable content previews");
        cmd->add_flag("--compact", compact_,
                      "Compact output: disable snippets and omit empty fields in JSON");
        cmd->add_flag("--no-truncate", noTruncate_,
                      "Do not truncate table columns or summary lines to terminal width");
        cmd->add_option("--metadata-values", metadataValuesRaw_,
                        "Show unique metadata values with counts for keys (comma-separated)");
        cmd->add_option("--metadata-values-limit", metadataValuesLimit_,
                        "Maximum number of metadata values to show per key (default: 10000)")
            ->default_val(10000);
        cmd->add_flag("--all-metadata-values", allMetadataValues_,
                      "Show all metadata values (override default limit)");

        // Metadata filters (key/value)
        cmd->add_option("-m,--metadata", metadataFiltersRaw_,
                        "Filter add -m metadata: key=value (repeatable or comma-separated; e.g. "
                        "task, source, phase, owner, worktree, branch)")
            ->take_all();
        cmd->add_flag("--match-any-metadata", matchAnyMetadata_,
                      "Use OR across metadata filters (default AND)");
        cmd->add_option("-c,--collection", collection_,
                        "Filter by collection name (always ANDed with other filters)");

        // File type filters
        cmd->add_option("--type,--file-type", fileType_,
                        "Filter by file type (image, document, archive, audio, video, text, "
                        "executable, binary)")
            ->check(CLI::IsMember({"image", "document", "archive", "audio", "video", "text",
                                   "executable", "binary"}));
        cmd->add_option("--mime,--mime-type", mimeType_,
                        "Filter by MIME type (e.g., image/jpeg, application/pdf)");
        cmd->add_option("--extension,--ext", extensions_,
                        "Filter by file extension(s), comma-separated (e.g., .jpg,.png)");
        cmd->add_flag("--binary,--binary-only", binaryOnly_, "Show only binary files");
        cmd->add_flag("--text,--text-only", textOnly_, "Show only text files");

        // Tag filtering
        cmd->add_option("--tags,--tag,-t", filterTags_,
                        "Filter by tags (comma-separated, e.g., 'task,important')");
        cmd->add_flag("--match-all-tags", matchAllTags_,
                      "Require all specified tags to match (default: match any)");

        // Session filtering
        cmd->add_option("--session,-s", sessionFilter_,
                        "Filter by session ID (documents added during that session)");

        // Time filters
        cmd->add_option("--created-after", createdAfter_,
                        "Show files created after this time (ISO 8601, relative like '7d', or "
                        "natural like 'yesterday')");
        cmd->add_option("--created-before", createdBefore_, "Show files created before this time");
        cmd->add_option("--modified-after", modifiedAfter_, "Show files modified after this time");
        cmd->add_option("--modified-before", modifiedBefore_,
                        "Show files modified before this time");
        cmd->add_option("--indexed-after", indexedAfter_, "Show files indexed after this time");
        cmd->add_option("--indexed-before", indexedBefore_, "Show files indexed before this time");

        // Change tracking options
        cmd->add_flag("--changes", showChanges_,
                      "Show documents with recent modifications (last 24h)");
        cmd->add_option("--since", sinceTime_,
                        "Show documents changed since specified time (ISO 8601, relative like "
                        "'7d', or natural like 'yesterday')");
        cmd->add_flag("--diff-tags", showDiffTags_,
                      "Show documents grouped by change type (added, modified, deleted)");
        cmd->add_flag("--show-deleted", showDeleted_,
                      "Include documents that have been deleted from filesystem");
        cmd->add_option("--change-window", changeWindow_,
                        "Time window for considering files as 'recently changed' (default: 24h)")
            ->default_val("24h");
        cmd->add_option("--if-none-match", ifNoneMatch_,
                        "Skip query and return unchanged if index ETag matches (from prior JSON "
                        "output)");
        cmd->add_option("--after-seq", afterSeq_,
                        "Return unchanged if index change_seq has not advanced past this cursor");
        cmd->add_option("--wait", waitSeconds_,
                        "Block up to N seconds (1-60) waiting for an index change before listing")
            ->check(CLI::Range(1, 60));

        // Snapshot operations (Task 043-05b)
        cmd->add_flag("--snapshots", listSnapshots_, "List all available snapshots");
        cmd->add_option("--snapshot-id", snapshotId_,
                        "Filter by snapshot ID or show file at snapshot");
        cmd->add_option("--compare-to", compareTo_,
                        "Compare file with another snapshot (requires --snapshot-id)");

        cmd->add_flag(
            "--no-streaming",
            [this](bool v) {
                if (v)
                    enableStreaming_ = false;
            },
            "Disable streaming responses from daemon");

        cmd->callback([this]() {
            // Handle snippet flag logic
            if (compact_ || noSnippets_) {
                noSnippets_ = true;
                showSnippets_ = false;
            }

            if (namePattern_.empty() && !positionalName_.empty()) {
                namePattern_ = positionalName_;
            }

            if (cli_) {
                cli_->setPendingCommand(this);
                return;
            }
            auto result = execute();
            if (!result) {
                std::cerr << "error: " << result.error().message << "\n";
                throw CLI::RuntimeError(cliExitCode(result.error().code));
            }
        });
    }

    Result<void> execute() override {
        if (jsonFlag_ || (cli_ && cli_->getJsonOutput()))
            format_ = "json";
        auto result = executeImpl();
        if (!result && format_ == "json") {
            json errOut;
            errOut["error"] = result.error().message;
            errOut["documents"] = json::array();
            errOut["total"] = 0;
            std::cout << errOut.dump(2) << std::endl;
        }
        return result;
    }

    Result<void> executeImpl() {
        OutputBudget outputBudget(std::cout,
                                  (cli_ && format_ != "json") ? cli_->outputBudgetChars() : 0);
        try {
            const bool cliOneShot = yams::cli::cli_one_shot_enabled();
            if (recentCount_ > 0)
                limit_ = limit_ > 0 ? std::min(limit_, recentCount_) : recentCount_;

            if (!compareTo_.empty() && snapshotId_.empty()) {
                return Error{ErrorCode::InvalidArgument,
                             "--compare-to requires --snapshot-id and a concrete file path"};
            }
            if (!metadataValuesRaw_.empty()) {
                return listMetadataValues();
            }
            // Task 043-05b: Smart snapshot operations
            if (listSnapshots_) {
                return listAllSnapshots();
            }

            resolvedLocalFilePath_.reset();

            if (scopeToCwd_) {
                std::error_code ec;
                const auto cwd = std::filesystem::current_path(ec);
                if (!ec && !cwd.empty()) {
                    std::string prefix = cwd.generic_string();
                    while (prefix.size() > 1 && prefix.back() == '/') {
                        prefix.pop_back();
                    }
                    if (namePattern_.empty()) {
                        namePattern_ = prefix + "/*";
                    } else if (!std::filesystem::path(namePattern_).is_absolute()) {
                        if (namePattern_.rfind("./", 0) == 0) {
                            namePattern_ = namePattern_.substr(2);
                        }
                        namePattern_ = prefix + "/" + namePattern_;
                    }
                }
            }

            yams::app::services::ResolvedListInput resolvedInput;
            if (!namePattern_.empty()) {
                resolvedInput = yams::app::services::resolveNameToPatternIfLocalFile(namePattern_);
                namePattern_ = resolvedInput.pattern;
                if (resolvedInput.kind == yams::app::services::ResolvedListInputKind::LocalFile) {
                    resolvedLocalFilePath_ = resolvedInput.absPath;
                }
            }

            const bool hasWildcard = namePattern_.find('*') != std::string::npos ||
                                     namePattern_.find('?') != std::string::npos;
            const bool useFileHistory =
                resolvedInput.kind == yams::app::services::ResolvedListInputKind::LocalFile ||
                resolvedInput.kind == yams::app::services::ResolvedListInputKind::HistoricalPath;

            if (!compareTo_.empty() && (namePattern_.empty() || hasWildcard)) {
                return Error{ErrorCode::InvalidArgument,
                             "--compare-to requires a concrete file path (not a wildcard pattern)"};
            }

            if (!namePattern_.empty() && !hasWildcard && !snapshotId_.empty() &&
                !compareTo_.empty()) {
                return showFileDiff(namePattern_, snapshotId_, compareTo_);
            }

            if (!namePattern_.empty() && !hasWildcard && !snapshotId_.empty()) {
                return showFileAtSnapshot(namePattern_, snapshotId_);
            }

            if (useFileHistory) {
                return showFileHistory(namePattern_);
            }

            if (!snapshotId_.empty()) {
                return listFilesInSnapshot(snapshotId_);
            }

            // Always try daemon-first approach with full protocol mapping for PBI-001 compliance
            yams::app::services::ListOptions dreq;

            // Map all CLI options to daemon protocol fields
            // Basic pagination and sorting
            dreq.limit = limit_;
            dreq.offset = offset_;
            dreq.recentCount = recentCount_;
            dreq.recent = (recentCount_ > 0);

            // Format and display options
            dreq.format = format_;
            dreq.sortBy = sortBy_;
            dreq.reverse = reverse_;
            dreq.verbose = verbose_ || (cli_ && cli_->getVerbose());
            dreq.pathsOnly = pathsOnly_;
            dreq.showSnippets = showSnippets_ && !noSnippets_;
            dreq.snippetLength = snippetLength_;
            dreq.showMetadata = shouldFetchMetadata();
            dreq.showTags = showTags_;
            dreq.groupBySession = groupBySession_;
            dreq.noSnippets = noSnippets_;

            // File type filters
            dreq.fileType = fileType_;
            dreq.mimeType = mimeType_;
            dreq.extensions = extensions_;
            dreq.binaryOnly = binaryOnly_;
            dreq.textOnly = textOnly_;

            // Time filters
            dreq.createdAfter = createdAfter_;
            dreq.createdBefore = createdBefore_;
            dreq.modifiedAfter = modifiedAfter_;
            dreq.modifiedBefore = modifiedBefore_;
            dreq.indexedAfter = indexedAfter_;
            dreq.indexedBefore = indexedBefore_;

            // Change tracking
            dreq.showChanges = showChanges_;
            dreq.sinceTime = sinceTime_;
            dreq.showDiffTags = showDiffTags_;
            dreq.showDeleted = showDeleted_;
            dreq.changeWindow = changeWindow_;

            // Tag filtering
            dreq.tags = {};
            dreq.filterTags = filterTags_;
            dreq.matchAllTags = matchAllTags_;

            // Metadata filters (arbitrary key=value)
            auto metadataFiltersRes = parseMetadataFilterMap();
            if (!metadataFiltersRes) {
                return metadataFiltersRes.error();
            }
            dreq.metadataFilters = std::move(metadataFiltersRes.value());
            dreq.matchAllMetadata = !matchAnyMetadata_;
            dreq.latestPerName = latestPerName_;

            // Session and collection filtering
            if (!sessionFilter_.empty()) {
                dreq.sessionId = sessionFilter_;
            }
            if (!collection_.empty()) {
                dreq.collection = collection_;
            }
            if (!ifNoneMatch_.empty()) {
                dreq.ifNoneMatch = ifNoneMatch_;
            }
            if (afterSeq_ > 0) {
                dreq.afterSeq = afterSeq_;
            }
            if (waitSeconds_ > 0) {
                dreq.waitTimeoutMs = static_cast<uint32_t>(std::min(waitSeconds_, 60)) * 1000U;
            }

            // Name pattern filtering (detect local file path and normalize)
            if (!namePattern_.empty()) {
                auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(namePattern_);
                dreq.namePattern = resolved.pattern;
                resolvedLocalFilePath_ = resolved.isLocalFile ? resolved.absPath : std::nullopt;
            }

            bool showSpinner = !cli_->getQuiet() && !cli_->getJsonOutput() && !pathsOnly_ &&
                               format_ != "json" && format_ != "csv" && format_ != "minimal";
            std::optional<ui::SpinnerRunner> spinner;
            if (showSpinner) {
                spinner.emplace();
                spinner->start(waitSeconds_ > 0 ? "Waiting for document changes..."
                                                : "Listing documents...");
            }

            auto render = [&](const yams::daemon::ListResponse& rawResp) -> Result<void> {
                if (spinner) {
                    spinner->stop();
                }
                auto resp = rawResp;
                if (resp.unchanged) {
                    std::string effectiveFormat = format_;
                    if (effectiveFormat == "table" && cli_->getJsonOutput()) {
                        effectiveFormat = "json";
                    }
                    if (!pathsOnly_ && effectiveFormat == "json") {
                        json output;
                        output["documents"] = json::array();
                        output["total"] = 0;
                        output["count"] = 0;
                        output["limit"] = limit_;
                        output["offset"] = offset_;
                        output["has_more"] = false;
                        output["unchanged"] = true;
                        if (waitSeconds_ > 0 || resp.timedOut) {
                            output["timed_out"] = resp.timedOut;
                        }
                        output["change_seq"] = resp.changeSeq;
                        if (!resp.etag.empty()) {
                            output["etag"] = resp.etag;
                        }
                        std::cout << output.dump(2) << std::endl;
                    } else if ((verbose_ || (cli_ && cli_->getVerbose())) && !pathsOnly_ &&
                               effectiveFormat == "table") {
                        if (resp.timedOut) {
                            std::cout << "Timed out (change_seq=" << resp.changeSeq << ")\n";
                        } else if (!resp.etag.empty()) {
                            std::cout << "Unchanged (etag=" << resp.etag << ")\n";
                        } else {
                            std::cout << "Unchanged (change_seq=" << resp.changeSeq << ")\n";
                        }
                    }
                    return Result<void>();
                }
                if (limit_ > 0 && resp.items.size() > static_cast<std::size_t>(limit_))
                    resp.items.resize(static_cast<std::size_t>(limit_));
                if (recentCount_ > 0 && format_ == "table" && !cli_->getJsonOutput() &&
                    !pathsOnly_) {
                    for (const auto& entry : resp.items) {
                        std::cout << compactSnippet(entry.path.empty() ? entry.name : entry.path,
                                                    240)
                                  << ": " << compactSnippet(entry.snippet) << '\n';
                        noteOutputResult(std::cout);
                    }
                    return Result<void>();
                }
                // Handle paths-only output
                if (pathsOnly_) {
                    if (format_ == "json" || (cli_ && cli_->getJsonOutput())) {
                        json pathsArr = json::array();
                        for (const auto& e : resp.items) {
                            pathsArr.push_back(e.path);
                        }
                        const std::size_t effectiveOffset =
                            static_cast<std::size_t>(std::max(0, offset_));
                        const std::size_t totalFound = std::max<std::size_t>(
                            resp.totalCount, effectiveOffset + resp.items.size());
                        json out{{"paths", std::move(pathsArr)},
                                 {"count", resp.items.size()},
                                 {"total", totalFound}};
                        std::cout << out.dump(2) << std::endl;
                        return Result<void>();
                    }
                    for (const auto& e : resp.items) {
                        std::cout << e.path << std::endl;
                        noteOutputResult(std::cout);
                    }
                    return Result<void>();
                }

                // Convert daemon response to EnhancedDocumentInfo for display compatibility
                std::vector<EnhancedDocumentInfo> documents;

                for (const auto& e : resp.items) {
                    EnhancedDocumentInfo doc;

                    // Map daemon ListEntry to EnhancedDocumentInfo
                    doc.info.fileName = e.fileName.empty() ? e.name : e.fileName;
                    doc.info.filePath = e.path;
                    doc.info.sha256Hash = e.hash;
                    doc.info.fileExtension = e.extension;
                    doc.info.fileSize = static_cast<int64_t>(e.size);
                    doc.info.mimeType = e.mimeType;

                    // Convert timestamps (seconds precision)
                    doc.info.createdTime =
                        std::chrono::sys_seconds{std::chrono::seconds{e.created}};
                    doc.info.modifiedTime =
                        std::chrono::sys_seconds{std::chrono::seconds{e.modified}};
                    doc.info.indexedTime =
                        std::chrono::sys_seconds{std::chrono::seconds{e.indexed}};

                    // Content and metadata
                    doc.contentSnippet = e.snippet;
                    doc.language = e.language;
                    doc.extractionMethod = e.extractionMethod;
                    doc.extractionStatus = e.extractionStatus;
                    doc.hasContent = !e.snippet.empty();

                    // Handle metadata and tags
                    for (const auto& [key, value] : e.metadata) {
                        metadata::MetadataValue metaVal;
                        metaVal.value = value;
                        doc.metadata[key] = metaVal;
                    }
                    doc.tags = e.tags;

                    documents.push_back(doc);
                }

                // Output results - respect global --json flag
                std::string effectiveFormat = format_;
                if (effectiveFormat == "table" && cli_ && cli_->getJsonOutput()) {
                    effectiveFormat = "json";
                }

                // Handle diff-tags grouping if requested (only for human table mode)
                if (showDiffTags_ && effectiveFormat == "table") {
                    outputDiffTags(documents);
                    return Result<void>();
                }

                const std::size_t effectiveOffset = static_cast<std::size_t>(std::max(0, offset_));
                const std::size_t totalFound =
                    std::max<std::size_t>(resp.totalCount, effectiveOffset + documents.size());

                if (effectiveFormat == "json") {
                    outputJson(documents, totalFound, resp.changeSeq, resp.etag, resp.timedOut);
                } else if (effectiveFormat == "csv") {
                    outputCsv(documents);
                } else if (effectiveFormat == "minimal") {
                    outputMinimal(documents);
                } else {
                    outputTable(documents, totalFound);
                }

                return Result<void>();
            };

            // Use RetrievalService with helper-resolved daemon transport plan.
            {
                const auto explicitDataDir = (cli_ && cli_->hasExplicitDataDir())
                                                 ? cli_->getDataPath()
                                                 : std::filesystem::path{};
                const bool requiresLiveDaemon = dreq.waitTimeoutMs > 0 || dreq.afterSeq > 0;
                yams::cli::CliDaemonRequestOptions daemonOpts;
                daemonOpts.accessPolicy =
                    requiresLiveDaemon ? yams::cli::CliDaemonAccessPolicy::RequireSocket
                                       : yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
                daemonOpts.enableChunkedResponses = enableStreaming_;
                const auto waitExtraMs = std::chrono::milliseconds(dreq.waitTimeoutMs);
                daemonOpts.requestTimeout = std::chrono::milliseconds(30000) + waitExtraMs;
                daemonOpts.headerTimeout = std::chrono::milliseconds(30000) + waitExtraMs;
                daemonOpts.bodyTimeout = std::chrono::milliseconds(120000) + waitExtraMs;
                daemonOpts.singleUseConnections = cliOneShot || dreq.waitTimeoutMs > 0;

                auto preparedRes =
                    yams::cli::prepare_cli_retrieval(getExecutor(), explicitDataDir, daemonOpts);
                if (!preparedRes) {
                    if (spinner) {
                        spinner->stop();
                    }
                    return preparedRes.error();
                }
                auto prepared = std::move(preparedRes.value());

                if (prepared.plan.usedInProcessFallback) {
                    spdlog::info(
                        "list: socket transport unavailable; using in-process transport: {}",
                        prepared.plan.fallbackReason);
                }
                yams::app::services::RetrievalService rsvc;
                auto res = rsvc.list(dreq, prepared.options);
                if (res) {
                    auto r = render(res.value());
                    if (!r)
                        return r;
                    return Result<void>();
                }

                if (spinner) {
                    spinner->stop();
                }
                // A local fallback may open the same store. Release the prepared transport first
                // so an embedded ServiceManager cannot retain conflicting database ownership.
                prepared.options.transport.reset();
                prepared.plan.config.transport.reset();
                if (requiresLiveDaemon || res.error().code == ErrorCode::InvalidArgument ||
                    res.error().code == ErrorCode::PermissionDenied ||
                    res.error().code == ErrorCode::NotFound ||
                    res.error().code == ErrorCode::ResourceExhausted) {
                    return res.error();
                }
                return yams::cli::detail::daemon_error_or_local_fallback(
                    res.error(), "list", [&]() { return executeWithServices(&spinner); });
            }

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, std::string(e.what())};
        }
    }

private:
    // Track normalized local file path if user passed a concrete file via --name
    std::optional<std::string> resolvedLocalFilePath_;

    /**
     * List all available snapshots from both tree_snapshots and document metadata tables.
     * This merges snapshots from two sources:
     * 1. tree_snapshots - rich metadata from directory indexing (yams add --recursive)
     * 2. document metadata - snapshot_id from daemon file ingestion (yams add <files>)
     */
    Result<void> listAllSnapshots() {
        auto ensured = cli_->ensureMetadataInitialized();
        if (!ensured) {
            return ensured;
        }
        auto metaRepo = cli_->getMetadataRepository();
        if (!metaRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository unavailable"};
        }

        try {
            // Get rich tree snapshots first
            auto treeResult = metaRepo->listTreeSnapshots(limit_ > 0 ? limit_ : 100);
            if (!treeResult)
                return treeResult.error();

            std::vector<metadata::TreeSnapshotRecord> snapshots = std::move(treeResult.value());

            // Build set of known snapshot IDs from tree_snapshots
            std::unordered_set<std::string> knownIds;
            for (const auto& rec : snapshots) {
                knownIds.insert(rec.snapshotId);
            }

            // Get additional snapshots from document metadata table
            auto metaSnapshotsResult = metaRepo->getSnapshots();
            if (metaSnapshotsResult) {
                // Collect unknown snapshot IDs for batch query (eliminates N+1 pattern)
                std::vector<std::string> unknownIds;
                for (const auto& snapshotId : metaSnapshotsResult.value()) {
                    if (knownIds.find(snapshotId) == knownIds.end()) {
                        unknownIds.push_back(snapshotId);
                    }
                }

                // Single batch query instead of N individual calls
                if (!unknownIds.empty()) {
                    auto batchResult = metaRepo->batchGetSnapshotInfo(unknownIds);
                    if (batchResult) {
                        for (const auto& [snapshotId, info] : batchResult.value()) {
                            metadata::TreeSnapshotRecord derived;
                            derived.snapshotId = snapshotId;
                            derived.metadata["directory_path"] = info.directoryPath;
                            derived.metadata["snapshot_label"] = info.label;
                            derived.metadata["git_commit"] = info.gitCommit;
                            derived.fileCount = info.fileCount;
                            derived.createdTime = info.createdTime;
                            snapshots.push_back(std::move(derived));
                            knownIds.insert(snapshotId);
                        }
                    } else {
                        // Fallback: create empty records for unknown snapshots
                        for (const auto& snapshotId : unknownIds) {
                            metadata::TreeSnapshotRecord derived;
                            derived.snapshotId = snapshotId;
                            derived.metadata["directory_path"] = "";
                            derived.fileCount = 0;
                            derived.createdTime = 0;
                            snapshots.push_back(std::move(derived));
                            knownIds.insert(snapshotId);
                        }
                    }
                }
            }

            // Sort by created time descending (most recent first)
            std::sort(
                snapshots.begin(), snapshots.end(),
                [](const metadata::TreeSnapshotRecord& a, const metadata::TreeSnapshotRecord& b) {
                    return a.createdTime > b.createdTime;
                });

            // Apply limit after merging
            if (limit_ > 0 && snapshots.size() > static_cast<size_t>(limit_)) {
                snapshots.resize(static_cast<size_t>(limit_));
            }

            // Output snapshots
            if (format_ == "json" || cli_->getJsonOutput()) {
                json j = json::array();
                for (const auto& rec : snapshots) {
                    json snap;
                    snap["snapshot_id"] = rec.snapshotId;
                    snap["directory_path"] = rec.metadata.count("directory_path")
                                                 ? rec.metadata.at("directory_path")
                                                 : "";
                    std::string label = rec.metadata.count("snapshot_label")
                                            ? rec.metadata.at("snapshot_label")
                                            : "";
                    if (!label.empty())
                        snap["label"] = label;
                    std::string commit =
                        rec.metadata.count("git_commit") ? rec.metadata.at("git_commit") : "";
                    if (!commit.empty())
                        snap["git_commit"] = commit;
                    std::string branch =
                        rec.metadata.count("git_branch") ? rec.metadata.at("git_branch") : "";
                    if (!branch.empty())
                        snap["git_branch"] = branch;
                    snap["files_count"] = rec.fileCount;
                    snap["created_at"] = rec.createdTime;
                    j.push_back(snap);
                }
                std::cout << j.dump(2) << std::endl;
            } else {
                // Table format
                std::cout << fmt::format("{:<28} {:<40} {:<20} {:<10} {:<8}\n", "SNAPSHOT ID",
                                         "DIRECTORY", "LABEL", "GIT", "FILES");
                std::cout << std::string(110, '-') << "\n";

                for (const auto& rec : snapshots) {
                    std::string path = rec.metadata.count("directory_path")
                                           ? rec.metadata.at("directory_path")
                                           : "";
                    std::string label = rec.metadata.count("snapshot_label")
                                            ? rec.metadata.at("snapshot_label")
                                            : "";
                    std::string commit =
                        rec.metadata.count("git_commit") ? rec.metadata.at("git_commit") : "";

                    std::string shortCommit = commit.empty() ? "-" : commit.substr(0, 8);
                    std::string displayLabel = label.empty() ? "-" : label;
                    std::string shortPath =
                        path.length() > 38 ? "..." + path.substr(path.length() - 35) : path;

                    std::cout << fmt::format(
                        "{:<28} {:<40} {:<20} {:<10} {:>8}\n", rec.snapshotId.substr(0, 26),
                        shortPath, displayLabel.substr(0, 18), shortCommit, rec.fileCount);
                }
            }

            return Result<void>();
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         std::string("Failed to list snapshots: ") + e.what()};
        }
    }

    /**
     * Show file history across all snapshots using daemon protocol
     */
    Result<void> showFileHistory(const std::string& filepath) {
        spdlog::info("Showing file history for: {}", filepath);

        try {
            // Acquire daemon client (allow in-process fallback in sandboxed environments)
            daemon::ClientConfig config;
            config.executor = getExecutor();
            if (cli_ && cli_->hasExplicitDataDir()) {
                config.dataDir = cli_->getDataPath();
            }
            auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
                config, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
            if (!leaseRes) {
                return Error{ErrorCode::NetworkError,
                             "Cannot connect to daemon: " + leaseRes.error().message};
            }
            auto leaseHandle = std::move(leaseRes.value());

            // Prepare request
            daemon::FileHistoryRequest req;
            req.filepath = filepath;

            // Execute via co_spawn with promise/future
            std::promise<Result<daemon::FileHistoryResponse>> promise;
            auto future = promise.get_future();

            boost::asio::co_spawn(
                getExecutor(),
                [leaseHandle, req,
                 promise = std::move(promise)]() mutable -> boost::asio::awaitable<void> {
                    auto& client = **leaseHandle;
                    auto result = co_await client.fileHistory(req);
                    promise.set_value(std::move(result));
                    co_return;
                },
                boost::asio::detached);

            // Wait for result with timeout
            if (future.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
                return Error{ErrorCode::Timeout, "File history request timed out"};
            }

            auto response = future.get();
            if (!response) {
                return Error{response.error().code,
                             "File history failed: " + response.error().message};
            }

            const auto& history = response.value();

            if (format_ == "json") {
                std::cout << fileHistoryToJson(history).dump(2) << '\n';
                return Result<void>();
            }

            // Extract filename for display
            std::filesystem::path p(history.filepath);
            std::string filename = p.filename().string();

            // Display results with enhanced UI
            std::cout << ui::section_header("File History: " + filename) << "\n";
            std::cout << ui::key_value("Path", history.filepath, ui::Ansi::CYAN, 12) << "\n\n";

            if (!history.found || history.versions.empty()) {
                std::cout << ui::status_warning(history.message.empty()
                                                    ? "File not found in any snapshot."
                                                    : history.message)
                          << "\n\n";

                std::cout << ui::colorize("Tip:", ui::Ansi::BOLD)
                          << " Add file to a snapshot with:\n";
                std::cout << ui::indent("yams add --snapshot-id <id> " + filepath, 2) << "\n";
                return Result<void>();
            }

            // Show count with color
            const bool hasSnapshots =
                std::any_of(history.versions.begin(), history.versions.end(),
                            [](const auto& v) { return !v.snapshotId.empty(); });
            std::string countMsg = "Found " + ui::format_number(history.totalVersions) +
                                   " version" + (history.totalVersions > 1 ? "s" : "") +
                                   (hasSnapshots ? " across snapshots" : "");
            std::cout << ui::status_ok(countMsg) << "\n\n";

            // Enhanced table with ui_helpers
            ui::Table table;
            table.headers = {"VERSION", "SNAPSHOT", "HASH", "SIZE", "INDEXED"};
            table.has_header = true;

            for (size_t i = 0; i < history.versions.size(); ++i) {
                const auto& version = history.versions[i];

                const std::string verLabel = version.version > 0
                                                 ? ("v" + std::to_string(version.version))
                                                 : ("#" + std::to_string(i + 1));
                std::string versionNum =
                    i == 0 ? ui::colorize(verLabel + " (current)", ui::Ansi::GREEN)
                           : ui::colorize(verLabel, ui::Ansi::DIM);

                // Truncate snapshot ID (or display "-" when not in a snapshot)
                std::string snapDisplay = version.snapshotId.empty()
                                              ? "-"
                                              : (version.snapshotId.length() > 22
                                                     ? version.snapshotId.substr(0, 22) + "..."
                                                     : version.snapshotId);

                // Truncate hash for display
                std::string hashDisplay =
                    version.hash.length() > 14 ? version.hash.substr(0, 14) + "..." : version.hash;

                // Format size
                std::string sizeStr = ui::format_bytes(version.size);

                // Format timestamp
                std::time_t tt = version.indexedTimestamp;
                std::string timeDisplay = formatLocalTime(tt, "%Y-%m-%d %H:%M");

                table.add_row({versionNum, snapDisplay, hashDisplay, sizeStr, timeDisplay});
            }

            // Render table using ui_helpers
            ui::render_table(std::cout, table);

            // Show helpful tips
            std::cout << "\n";
            std::cout << ui::colorize("Tips:", ui::Ansi::BOLD) << "\n";
            std::cout << ui::bullet(
                             "Retrieve a specific version: " +
                                 ui::colorize("yams cat " + history.filepath + " --version <N>",
                                              ui::Ansi::CYAN) +
                                 " or " + ui::colorize("yams get --hash <hash>", ui::Ansi::CYAN),
                             2)
                      << "\n";
            std::cout << ui::bullet("Compare versions: " +
                                        ui::colorize("yams diff <hash1> <hash2>", ui::Ansi::CYAN),
                                    2)
                      << "\n";

            if (!history.message.empty() &&
                history.message.find("showing first") != std::string::npos) {
                std::cout << "\n" << ui::status_info(history.message) << "\n";
            }

            return Result<void>();

        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         "Failed to get file history: " + std::string(e.what())};
        }
    }

    struct SnapshotFileEntry {
        std::string name;
        std::string path;
        std::string hash;
        std::string mimeType;
        int64_t size = 0;
        int64_t indexedTime = 0;
    };

    Result<std::vector<SnapshotFileEntry>>
    loadSnapshotEntries(const std::shared_ptr<metadata::IMetadataRepository>& metaRepo,
                        const std::shared_ptr<api::IContentStore>& contentStore,
                        const std::string& snapshotId) {
        std::vector<SnapshotFileEntry> entries;

        // Prefer the immutable Merkle tree stored in tree_snapshots when available, because
        // document_metadata("snapshot_id") is overwritten if unchanged files are re-indexed in
        // later snapshots.
        auto snapRes = metaRepo->getTreeSnapshot(snapshotId);
        if (snapRes && snapRes.value().has_value()) {
            const auto& snap = snapRes.value().value();
            if (!snap.rootTreeHash.empty() && contentStore) {
                std::unordered_set<std::string> visitedTreeHashes;
                std::unordered_set<std::string> seenDocHashes;
                std::vector<std::string> docHashes;
                bool loadedRoot = false;

                std::function<void(const std::string&, const std::string&)> collectTree =
                    [&](const std::string& treeHash, const std::string& prefix) {
                        if (treeHash.empty() || !visitedTreeHashes.insert(treeHash).second) {
                            return;
                        }
                        auto bytesRes = contentStore->retrieveBytes(treeHash);
                        if (!bytesRes) {
                            return;
                        }
                        auto nodeRes = metadata::TreeNode::deserialize(
                            std::span<const std::byte>(bytesRes.value()));
                        if (!nodeRes) {
                            return;
                        }
                        if (prefix.empty()) {
                            loadedRoot = true;
                        }
                        for (const auto& te : nodeRes.value().entries()) {
                            const std::string fullPath =
                                prefix.empty() ? te.name : (prefix + "/" + te.name);
                            if (te.isDirectory) {
                                collectTree(te.hash, fullPath);
                                continue;
                            }
                            SnapshotFileEntry entry;
                            entry.path = fullPath;
                            entry.name = fs::path(fullPath).filename().string();
                            entry.hash = te.hash;
                            entry.size = te.size;
                            entry.indexedTime = snap.createdTime;
                            if (!te.hash.empty() && seenDocHashes.insert(te.hash).second) {
                                docHashes.push_back(te.hash);
                            }
                            entries.push_back(std::move(entry));
                        }
                    };

                collectTree(snap.rootTreeHash, "");
                if (loadedRoot) {
                    if (!docHashes.empty()) {
                        auto docsRes = metaRepo->batchGetDocumentsByHash(docHashes);
                        if (docsRes) {
                            const auto& docsByHash = docsRes.value();
                            for (auto& entry : entries) {
                                if (entry.hash.empty()) {
                                    continue;
                                }
                                auto it = docsByHash.find(entry.hash);
                                if (it == docsByHash.end()) {
                                    continue;
                                }
                                const auto& doc = it->second;
                                entry.size = doc.fileSize;
                                entry.mimeType = doc.mimeType;
                                const auto ts = std::chrono::duration_cast<std::chrono::seconds>(
                                                    doc.indexedTime.time_since_epoch())
                                                    .count();
                                if (ts > 0) {
                                    entry.indexedTime = ts;
                                }
                            }
                        }
                    }
                    return entries;
                }
            }
        }

        // Fall back to querying indexed documents tagged with snapshot_id (legacy snapshots
        // without tree_root_hash)
        metadata::DocumentQueryOptions qopts;
        qopts.usePathLocations = true;
        qopts.metadataFilters.emplace_back("snapshot_id", snapshotId);
        auto docsRes = metaRepo->queryDocuments(qopts);
        if (docsRes && !docsRes.value().empty()) {
            entries.reserve(docsRes.value().size());
            for (const auto& doc : docsRes.value()) {
                SnapshotFileEntry entry;
                entry.name = doc.fileName;
                entry.path = doc.filePath.empty() ? doc.fileName : doc.filePath;
                entry.hash = doc.sha256Hash;
                entry.mimeType = doc.mimeType;
                entry.size = doc.fileSize;
                entry.indexedTime = std::chrono::duration_cast<std::chrono::seconds>(
                                        doc.indexedTime.time_since_epoch())
                                        .count();
                entries.push_back(std::move(entry));
            }
            return entries;
        }

        if (!snapRes) {
            return snapRes.error();
        }
        if (!snapRes.value().has_value()) {
            return Error{ErrorCode::NotFound, "Snapshot not found: " + snapshotId};
        }
        return entries;
    }

    static const SnapshotFileEntry* findSnapshotEntry(const std::vector<SnapshotFileEntry>& entries,
                                                      const std::string& target) {
        std::string normalizedTarget = target;
        std::replace(normalizedTarget.begin(), normalizedTarget.end(), '\\', '/');
        const bool hasPathSep = normalizedTarget.find('/') != std::string::npos;
        const std::string suffix = "/" + normalizedTarget;

        // 1) Exact path match (or exact name match when target has no path separator)
        for (const auto& entry : entries) {
            std::string entryPath = entry.path;
            std::replace(entryPath.begin(), entryPath.end(), '\\', '/');
            if (entryPath == normalizedTarget || (!hasPathSep && entry.name == normalizedTarget)) {
                return &entry;
            }
        }
        // 2) Path suffix match ("/" + target)
        for (const auto& entry : entries) {
            std::string entryPath = entry.path;
            std::replace(entryPath.begin(), entryPath.end(), '\\', '/');
            if (entryPath.size() > suffix.size() &&
                entryPath.compare(entryPath.size() - suffix.size(), suffix.size(), suffix) == 0) {
                return &entry;
            }
        }
        // 3) Basename match ONLY when target has no path separator
        if (!hasPathSep) {
            for (const auto& entry : entries) {
                if (entry.name == normalizedTarget) {
                    return &entry;
                }
            }
        }
        return nullptr;
    }

    /**
     * Show file at specific snapshot
     */
    Result<void> showFileAtSnapshot(const std::string& filepath, const std::string& snapshotId) {
        spdlog::info("Showing file {} at snapshot {}", filepath, snapshotId);
        try {
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                return ensured;
            }
            auto appContext = cli_->getAppContext();
            if (!appContext || !appContext->metadataRepo) {
                return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
            }
            auto entriesRes =
                loadSnapshotEntries(appContext->metadataRepo, appContext->store, snapshotId);
            if (!entriesRes) {
                return entriesRes.error();
            }

            const SnapshotFileEntry* matched = findSnapshotEntry(entriesRes.value(), filepath);
            if (!matched) {
                return Error{ErrorCode::NotFound,
                             "File '" + filepath + "' not found in snapshot '" + snapshotId + "'"};
            }

            if (format_ == "json" || (cli_ && cli_->getJsonOutput())) {
                json out;
                out["snapshot_id"] = snapshotId;
                out["name"] = matched->name;
                out["path"] = matched->path;
                addContentReference(out, matched->hash);
                out["size"] = matched->size;
                if (!matched->mimeType.empty()) {
                    out["mime_type"] = matched->mimeType;
                }
                out["indexed_at"] = matched->indexedTime;
                std::cout << out.dump(2) << '\n';
            } else {
                std::cout << ui::section_header("File at Snapshot: " + matched->name) << "\n";
                std::cout << ui::key_value("Snapshot", snapshotId, ui::Ansi::CYAN, 12) << "\n";
                std::cout << ui::key_value("Path", matched->path, ui::Ansi::CYAN, 12) << "\n";
                std::cout << ui::key_value("Hash", matched->hash, ui::Ansi::GREEN, 12) << "\n";
                std::cout << ui::key_value("Size", ui::format_bytes(matched->size), ui::Ansi::RESET,
                                           12)
                          << "\n";
                if (!matched->mimeType.empty()) {
                    std::cout << ui::key_value("MIME", matched->mimeType, ui::Ansi::RESET, 12)
                              << "\n";
                }
                if (matched->indexedTime > 0) {
                    std::cout << ui::key_value(
                                     "Indexed",
                                     formatLocalTime(static_cast<std::time_t>(matched->indexedTime),
                                                     "%Y-%m-%d %H:%M:%S"),
                                     ui::Ansi::DIM, 12)
                              << "\n";
                }
            }
            return Result<void>();
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         "Failed to show file at snapshot: " + std::string(e.what())};
        }
    }

    /**
     * Show inline diff between two snapshots for a file
     */
    Result<void> showFileDiff(const std::string& filepath, const std::string& snapshotA,
                              const std::string& snapshotB) {
        spdlog::info("Showing diff for {} between {} and {}", filepath, snapshotA, snapshotB);
        try {
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                return ensured;
            }
            auto appContext = cli_->getAppContext();
            if (!appContext || !appContext->metadataRepo || !appContext->store) {
                return Error{ErrorCode::NotInitialized,
                             "Storage or metadata repository not available"};
            }

            auto entriesARes =
                loadSnapshotEntries(appContext->metadataRepo, appContext->store, snapshotA);
            if (!entriesARes) {
                return entriesARes.error();
            }
            auto entriesBRes =
                loadSnapshotEntries(appContext->metadataRepo, appContext->store, snapshotB);
            if (!entriesBRes) {
                return entriesBRes.error();
            }

            const SnapshotFileEntry* entryA = findSnapshotEntry(entriesARes.value(), filepath);
            const SnapshotFileEntry* entryB = findSnapshotEntry(entriesBRes.value(), filepath);

            if (!entryA && !entryB) {
                return Error{ErrorCode::NotFound, "File '" + filepath +
                                                      "' not found in snapshot '" + snapshotA +
                                                      "' or '" + snapshotB + "'"};
            }

            auto loadContent = [&](const SnapshotFileEntry* entry) -> Result<std::string> {
                if (!entry) {
                    return std::string{};
                }
                auto bytesRes = appContext->store->retrieveBytes(entry->hash);
                if (!bytesRes) {
                    return bytesRes.error();
                }
                std::string text;
                text.resize(bytesRes.value().size());
                if (!bytesRes.value().empty()) {
                    std::memcpy(text.data(), bytesRes.value().data(), bytesRes.value().size());
                }
                return text;
            };

            auto contentARes = loadContent(entryA);
            if (!contentARes) {
                return contentARes.error();
            }
            auto contentBRes = loadContent(entryB);
            if (!contentBRes) {
                return contentBRes.error();
            }

            std::string status = "modified";
            if (!entryA) {
                status = "added";
            } else if (!entryB) {
                status = "deleted";
            } else if (entryA->hash == entryB->hash) {
                status = "identical";
            }

            yams::diff::UnifiedDiffOptions diffOpts;
            diffOpts.labelA = filepath + "@" + snapshotA;
            diffOpts.labelB = filepath + "@" + snapshotB;
            auto diffRes =
                yams::diff::computeUnifiedDiff(contentARes.value(), contentBRes.value(), diffOpts);

            if (format_ == "json" || (cli_ && cli_->getJsonOutput())) {
                json out;
                out["filepath"] = filepath;
                out["snapshot_a"] = snapshotA;
                out["snapshot_b"] = snapshotB;
                out["status"] = status;
                out["hash_a"] = entryA ? entryA->hash : "";
                out["hash_b"] = entryB ? entryB->hash : "";
                out["identical"] = diffRes.identical;
                out["binary"] = diffRes.binary;
                out["additions"] = diffRes.additions;
                out["deletions"] = diffRes.deletions;
                out["unified_diff"] = diffRes.unifiedText;
                std::cout << out.dump(2, ' ', false, nlohmann::json::error_handler_t::replace)
                          << '\n';
            } else {
                if (status == "identical" || diffRes.identical) {
                    std::cout << "Identical (0 changes): " << filepath << " between " << snapshotA
                              << " and " << snapshotB << "\n";
                } else if (diffRes.binary) {
                    std::cout << "Binary files differ: " << filepath << " (" << snapshotA << " -> "
                              << snapshotB << ")\n";
                } else {
                    std::cout << diffRes.unifiedText;
                    if (!diffRes.unifiedText.empty() && diffRes.unifiedText.back() != '\n') {
                        std::cout << '\n';
                    }
                }
            }
            return Result<void>();
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         "Failed to diff file across snapshots: " + std::string(e.what())};
        }
    }

    /**
     * List all files in a specific snapshot
     */
    Result<void> listFilesInSnapshot(const std::string& snapshotId) {
        spdlog::info("Listing files in snapshot: {}", snapshotId);
        try {
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                return ensured;
            }
            auto appContext = cli_->getAppContext();
            if (!appContext || !appContext->metadataRepo) {
                return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
            }
            auto entriesRes =
                loadSnapshotEntries(appContext->metadataRepo, appContext->store, snapshotId);
            if (!entriesRes) {
                return entriesRes.error();
            }

            auto entries = std::move(entriesRes.value());

            // Optional wildcard/name filter
            if (!namePattern_.empty()) {
                auto matchesWildcard = [](const std::string& text, const std::string& pat) {
                    size_t ti = 0;
                    size_t pi = 0;
                    size_t starIdx = std::string::npos;
                    size_t matchIdx = 0;
                    while (ti < text.size()) {
                        if (pi < pat.size() && (pat[pi] == '?' || pat[pi] == text[ti])) {
                            ++ti;
                            ++pi;
                        } else if (pi < pat.size() && pat[pi] == '*') {
                            starIdx = pi++;
                            matchIdx = ti;
                        } else if (starIdx != std::string::npos) {
                            pi = starIdx + 1;
                            ti = ++matchIdx;
                        } else {
                            return false;
                        }
                    }
                    while (pi < pat.size() && pat[pi] == '*') {
                        ++pi;
                    }
                    return pi == pat.size();
                };
                entries.erase(std::remove_if(entries.begin(), entries.end(),
                                             [&](const SnapshotFileEntry& e) {
                                                 return !matchesWildcard(e.path, namePattern_) &&
                                                        !matchesWildcard(e.name, namePattern_);
                                             }),
                              entries.end());
            }

            // Sort entries according to --sort and --reverse
            const bool sortByName = (sortBy_ == "name");
            const bool sortBySize = (sortBy_ == "size");
            const bool sortByHash = (sortBy_ == "hash");
            std::sort(entries.begin(), entries.end(),
                      [&](const SnapshotFileEntry& a, const SnapshotFileEntry& b) {
                          if (sortByName) {
                              return reverse_ ? (a.name > b.name) : (a.name < b.name);
                          }
                          if (sortBySize) {
                              if (a.size != b.size) {
                                  return reverse_ ? (a.size < b.size) : (a.size > b.size);
                              }
                              return a.path < b.path;
                          }
                          if (sortByHash) {
                              return reverse_ ? (a.hash > b.hash) : (a.hash < b.hash);
                          }
                          if (a.indexedTime != b.indexedTime) {
                              return reverse_ ? (a.indexedTime < b.indexedTime)
                                              : (a.indexedTime > b.indexedTime);
                          }
                          return a.path < b.path;
                      });

            const size_t total = entries.size();
            const size_t start =
                offset_ > 0 ? std::min(entries.size(), static_cast<size_t>(offset_)) : 0;
            const size_t count = limit_ > 0
                                     ? std::min(entries.size() - start, static_cast<size_t>(limit_))
                                     : (entries.size() - start);
            std::vector<SnapshotFileEntry> page(entries.begin() + static_cast<ptrdiff_t>(start),
                                                entries.begin() +
                                                    static_cast<ptrdiff_t>(start + count));

            if (pathsOnly_) {
                for (const auto& e : page) {
                    std::cout << e.path << '\n';
                }
                return Result<void>();
            }

            if (format_ == "json" || (cli_ && cli_->getJsonOutput())) {
                json docs = json::array();
                for (const auto& e : page) {
                    json item{{"name", e.name},
                              {"path", e.path},
                              {"size", e.size},
                              {"mime_type", e.mimeType},
                              {"indexed_at", e.indexedTime}};
                    addContentReference(item, e.hash);
                    docs.push_back(std::move(item));
                }
                json out{{"snapshot_id", snapshotId},
                         {"total", total},
                         {"count", page.size()},
                         {"documents", std::move(docs)}};
                std::cout << out.dump(2) << '\n';
            } else if (format_ == "csv") {
                std::cout << "hash,name,path,size\n";
                for (const auto& e : page) {
                    std::cout << e.hash << "," << e.name << "," << e.path << "," << e.size << '\n';
                }
            } else if (format_ == "minimal") {
                for (const auto& e : page) {
                    std::cout << e.hash.substr(0, std::min<size_t>(12, e.hash.size())) << "  "
                              << e.path << '\n';
                }
            } else {
                std::cout << ui::section_header("Snapshot: " + snapshotId) << "\n";
                ui::Table table;
                table.headers = {"HASH", "NAME", "SIZE", "PATH"};
                table.has_header = true;
                for (const auto& e : page) {
                    std::string shortHash = e.hash.size() > 12 ? e.hash.substr(0, 12) : e.hash;
                    table.add_row({shortHash, e.name, ui::format_bytes(e.size), e.path});
                }
                ui::render_table(std::cout, table);
            }
            return Result<void>();
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         "Failed to list files in snapshot: " + std::string(e.what())};
        }
    }

    Result<void> executeWithServices(std::optional<ui::SpinnerRunner>* spinner = nullptr) {
        try {
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                return ensured;
            }

            auto appContext = cli_->getAppContext();
            if (!appContext) {
                return Error{ErrorCode::NotInitialized, "App context not available"};
            }
            auto documentService = app::services::makeDocumentService(*appContext);
            if (!documentService) {
                return Error{ErrorCode::NotInitialized, "Document service not available"};
            }

            // Map CLI options to service request
            app::services::ListDocumentsRequest serviceReq;

            // Basic options
            serviceReq.limit = limit_;
            serviceReq.offset = offset_;
            if (recentCount_ > 0) {
                serviceReq.recent = recentCount_;
            }

            // Name pattern filter (reuse normalized path if detected)
            if (!namePattern_.empty()) {
                auto resolved = yams::app::services::resolveNameToPatternIfLocalFile(namePattern_);
                serviceReq.pattern = resolved.pattern;
                if (!resolvedLocalFilePath_.has_value())
                    resolvedLocalFilePath_ = resolved.isLocalFile ? resolved.absPath : std::nullopt;
            }

            // File type filters
            serviceReq.type = fileType_;
            serviceReq.mime = mimeType_;
            serviceReq.extension = extensions_;
            serviceReq.binary = binaryOnly_;
            serviceReq.text = textOnly_;

            // Time filters
            serviceReq.createdAfter = createdAfter_;
            serviceReq.createdBefore = createdBefore_;
            serviceReq.modifiedAfter = modifiedAfter_;
            serviceReq.modifiedBefore = modifiedBefore_;
            serviceReq.indexedAfter = indexedAfter_;
            serviceReq.indexedBefore = indexedBefore_;

            // Change tracking
            serviceReq.changes = showChanges_;
            serviceReq.since = sinceTime_;
            serviceReq.diffTags = showDiffTags_;
            serviceReq.showDeleted = showDeleted_;
            serviceReq.changeWindow = changeWindow_;

            // Tag filtering - parse comma-separated tags into vector
            if (!filterTags_.empty()) {
                std::istringstream ss(filterTags_);
                std::string tag;
                while (std::getline(ss, tag, ',')) {
                    tag.erase(0, tag.find_first_not_of(" \t"));
                    tag.erase(tag.find_last_not_of(" \t") + 1);
                    if (!tag.empty()) {
                        serviceReq.tags.push_back(tag);
                    }
                }
            }
            serviceReq.matchAllTags = matchAllTags_;

            // Session and collection filtering
            if (!sessionFilter_.empty()) {
                serviceReq.sessionId = sessionFilter_;
            }
            if (!collection_.empty()) {
                serviceReq.collection = collection_;
            }

            // Display options
            serviceReq.format = format_;
            serviceReq.showSnippets = showSnippets_ && !noSnippets_;
            serviceReq.snippetLength = snippetLength_;
            serviceReq.showMetadata = shouldFetchMetadata();
            serviceReq.showTags = showTags_;
            serviceReq.groupBySession = groupBySession_;
            serviceReq.verbose = verbose_ || (cli_ && cli_->getVerbose());

            // Metadata filters
            {
                auto metadataFiltersRes = parseMetadataFilterMap();
                if (!metadataFiltersRes) {
                    return metadataFiltersRes.error();
                }
                serviceReq.metadataFilters = std::move(metadataFiltersRes.value());
                serviceReq.matchAllMetadata = !matchAnyMetadata_;
            }
            serviceReq.latestPerName = latestPerName_;

            // Sorting
            serviceReq.sortBy = sortBy_;
            if (sortBy_ == "name" || sortBy_ == "hash") {
                serviceReq.sortOrder = "asc";
            }
            serviceReq.reverse = reverse_;

            // Call service
            auto result = documentService->list(serviceReq);
            if (!result) {
                if (spinner && *spinner) {
                    (*spinner)->stop();
                }
                return result.error();
            }

            const auto& serviceResponse = result.value();

            if (spinner && *spinner) {
                (*spinner)->stop();
            }

            // Convert service response to legacy EnhancedDocumentInfo for display
            std::vector<EnhancedDocumentInfo> documents;
            for (const auto& docEntry : serviceResponse.documents) {
                EnhancedDocumentInfo doc;

                // Convert DocumentEntry to DocumentInfo
                doc.info.fileName = docEntry.fileName;
                doc.info.filePath = docEntry.path;
                doc.info.sha256Hash = docEntry.hash;
                doc.info.fileExtension = docEntry.extension;
                doc.info.fileSize = static_cast<int64_t>(docEntry.size);
                doc.info.mimeType = docEntry.mimeType;

                // Convert timestamps (seconds precision)
                doc.info.createdTime =
                    std::chrono::sys_seconds{std::chrono::seconds{docEntry.created}};
                doc.info.modifiedTime =
                    std::chrono::sys_seconds{std::chrono::seconds{docEntry.modified}};
                doc.info.indexedTime =
                    std::chrono::sys_seconds{std::chrono::seconds{docEntry.indexed}};

                // Handle metadata and tags
                if (!docEntry.metadata.empty()) {
                    for (const auto& [key, value] : docEntry.metadata) {
                        metadata::MetadataValue metaVal;
                        metaVal.value = value;
                        doc.metadata[key] = metaVal;
                    }
                }
                doc.tags = docEntry.tags;

                // Handle content snippet and extraction status
                doc.extractionStatus = docEntry.extractionStatus;
                if (docEntry.snippet) {
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    doc.contentSnippet = docEntry.snippet.value();
                    doc.hasContent = true;
                }

                documents.push_back(doc);
            }

            // Output results - respect global --json flag
            std::string effectiveFormat = format_;
            if (effectiveFormat == "table" && cli_ && cli_->getJsonOutput()) {
                effectiveFormat = "json";
            }

            if (recentCount_ > 0 && effectiveFormat == "table" && !pathsOnly_) {
                for (const auto& doc : documents) {
                    std::cout << compactSnippet(doc.info.filePath.empty() ? doc.info.fileName
                                                                          : doc.info.filePath,
                                                240)
                              << ": " << compactSnippet(doc.contentSnippet) << '\n';
                    noteOutputResult(std::cout);
                }
                return Result<void>();
            }

            const std::size_t effectiveOffset = static_cast<std::size_t>(std::max(0, offset_));
            const std::size_t totalFound = std::max<std::size_t>(
                serviceResponse.totalFound, effectiveOffset + documents.size());

            // Handle paths-only output
            if (pathsOnly_) {
                if (effectiveFormat == "json") {
                    json pathsArr = json::array();
                    for (const auto& doc : documents) {
                        pathsArr.push_back(doc.info.filePath);
                    }
                    json out{{"paths", std::move(pathsArr)},
                             {"count", documents.size()},
                             {"total", totalFound}};
                    std::cout << out.dump(2) << std::endl;
                    return Result<void>();
                }
                for (const auto& doc : documents) {
                    std::cout << doc.info.filePath << std::endl;
                    noteOutputResult(std::cout);
                }
                return Result<void>();
            }

            // Handle diff-tags grouping if requested (only for human table mode)
            if (showDiffTags_ && effectiveFormat == "table") {
                outputDiffTags(documents);
                return Result<void>();
            }

            if (effectiveFormat == "json") {
                outputJson(documents, totalFound);
            } else if (effectiveFormat == "csv") {
                outputCsv(documents);
            } else if (effectiveFormat == "minimal") {
                outputMinimal(documents);
            } else {
                outputTable(documents, totalFound);
            }

            // If a concrete file path was provided, try to show a diff against indexed
            (void)printPathDiffIfApplicable();

            return Result<void>();

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, std::string(e.what())};
        }
    }

    struct EnhancedDocumentInfo {
        metadata::DocumentInfo info;
        std::unordered_map<std::string, metadata::MetadataValue> metadata;
        std::string contentSnippet;
        std::string language;
        std::string extractionMethod;
        std::string extractionStatus;
        std::vector<std::string> tags;
        bool hasContent = false;

        std::string getFormattedSize() const {
            return ui::format_bytes(static_cast<uint64_t>(info.fileSize));
        }

        std::string getFormattedDate() const {
            auto time_t = std::chrono::system_clock::to_time_t(info.indexedTime);
            return formatLocalTime(time_t, "%Y-%m-%d %H:%M:%S");
        }

        std::string getRelativeTime() const {
            auto now = std::chrono::system_clock::now();
            auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.indexedTime);

            if (diff.count() < 60) {
                return "just now";
            } else if (diff.count() < 3600) {
                return std::to_string(diff.count() / 60) + "m ago";
            } else if (diff.count() < 86400) {
                return std::to_string(diff.count() / 3600) + "h ago";
            } else if (diff.count() < 86400LL * 7LL) {
                return std::to_string(diff.count() / 86400) + "d ago";
            } else {
                return getFormattedDate();
            }
        }

        std::string getTags() const {
            if (tags.size() > 3) {
                return tags[0] + "," + tags[1] + "," + tags[2] + ",+" +
                       std::to_string(tags.size() - 3);
            }

            std::string result;
            for (size_t i = 0; i < tags.size(); ++i) {
                if (i > 0)
                    result += ",";
                result += tags[i];
            }
            return result;
        }

        std::string getFileType() const {
            if (!info.fileExtension.empty()) {
                return info.fileExtension.substr(1); // Remove leading dot
            }
            if (info.mimeType.find("text/") == 0)
                return "text";
            if (info.mimeType.find("image/") == 0)
                return "image";
            if (info.mimeType.find("video/") == 0)
                return "video";
            if (info.mimeType.find("audio/") == 0)
                return "audio";
            if (info.mimeType.find("application/pdf") == 0)
                return "pdf";
            return "binary";
        }
    };

    Result<void> listMetadataValues() {
        // Start spinner early (before any blocking operations)
        bool showSpinner = cli_ && !cli_->getQuiet() && !cli_->getJsonOutput() &&
                           format_ != "json" && format_ != "csv" && format_ != "minimal";
        std::shared_ptr<ui::SpinnerRunner> spinner =
            showSpinner ? std::make_shared<ui::SpinnerRunner>() : nullptr;
        if (spinner) {
            spinner->start("Loading metadata values...");
        }
        auto stopSpinner = [&]() {
            if (spinner) {
                spinner->stop();
            }
        };

        auto keys = parseMetadataFields(metadataValuesRaw_);
        if (keys.empty()) {
            stopSpinner();
            return Error{ErrorCode::InvalidData, "No metadata keys provided"};
        }

        // Check if we can use the fast path (no document filters)
        bool canUseFastPath =
            namePattern_.empty() && extensions_.empty() && mimeType_.empty() && fileType_.empty() &&
            !textOnly_ && !binaryOnly_ && filterTags_.empty() && collection_.empty() &&
            sessionFilter_.empty() && snapshotId_.empty() && !latestPerName_ &&
            metadataFiltersRaw_.empty() && createdAfter_.empty() && createdBefore_.empty() &&
            modifiedAfter_.empty() && modifiedBefore_.empty() && indexedAfter_.empty() &&
            indexedBefore_.empty() && !showChanges_ && sinceTime_.empty();

        Result<std::unordered_map<std::string, std::vector<metadata::MetadataValueCount>>> metaRes;

        if (canUseFastPath) {
            // Fast path: query directly without full storage initialization
            metaRes =
                cli_->fastMetadataValueCounts(keys, allMetadataValues_ ? 0 : metadataValuesLimit_);
        } else {
            stopSpinner();
            return Error{ErrorCode::InvalidArgument,
                         "--metadata-values does not support document filters"};
        }

        stopSpinner();
        if (!metaRes) {
            return metaRes.error();
        }

        auto makeRows = [&](const std::string& key) -> std::vector<metadata::MetadataValueCount> {
            auto it = metaRes.value().find(key);
            if (it == metaRes.value().end()) {
                return {};
            }
            return it->second;
        };

        if (format_ == "json" || cli_->getJsonOutput()) {
            json out;
            for (const auto& key : keys) {
                json arr = json::array();
                for (const auto& [value, count] : makeRows(key)) {
                    arr.push_back({{"value", value}, {"count", count}});
                }
                out[key] = arr;
            }
            std::cout << out.dump(2) << std::endl;
            return Result<void>();
        }

        if (format_ == "csv") {
            std::cout << "key,value,count\n";
            for (const auto& key : keys) {
                for (const auto& [value, count] : makeRows(key)) {
                    std::cout << key << "," << value << "," << count << "\n";
                }
            }
            return Result<void>();
        }

        if (format_ == "minimal") {
            for (const auto& key : keys) {
                for (const auto& [value, count] : makeRows(key)) {
                    std::cout << key << "\t" << value << "\t" << count << "\n";
                }
            }
            return Result<void>();
        }

        // Streaming table output with fixed column widths
        constexpr size_t kValueWidth = 48;
        constexpr size_t kCountWidth = 10;

        for (const auto& key : keys) {
            std::cout << ui::section_header("Metadata Values: " + key) << "\n\n";

            auto rows = makeRows(key);
            if (rows.empty()) {
                std::cout << ui::status_info("No values found.") << "\n\n";
                continue;
            }

            // Print header with fixed widths
            std::cout << "  " << ui::pad_right("VALUE", kValueWidth) << "  "
                      << ui::pad_left("COUNT", kCountWidth) << "\n";
            std::cout << "  " << std::string(kValueWidth, '-') << "  "
                      << std::string(kCountWidth, '-') << "\n";

            // Stream rows with fixed column widths
            for (const auto& [value, count] : rows) {
                std::string formattedValue = ui::truncate_to_width(value, kValueWidth);
                std::string formattedCount = ui::format_number(count);
                std::cout << "  " << ui::pad_right(formattedValue, kValueWidth) << "  "
                          << ui::pad_left(formattedCount, kCountWidth) << "\n";
            }

            // Show truncation notice if we hit the limit
            if (!allMetadataValues_ && static_cast<int>(rows.size()) >= metadataValuesLimit_) {
                std::cout << "\n"
                          << ui::status_info("Showing top " + std::to_string(metadataValuesLimit_) +
                                             " values. Use --all-metadata-values to see all.")
                          << "\n";
            }

            std::cout << "\n";
        }

        return Result<void>();
    }

    std::vector<std::string> parseMetadataFields(std::string_view raw) const {
        std::vector<std::string> fields;
        if (raw.empty()) {
            return fields;
        }
        std::string input(raw);
        std::istringstream ss(input);
        std::string token;
        while (std::getline(ss, token, ',')) {
            yams::config::trim(token);
            if (!token.empty()) {
                fields.push_back(token);
            }
        }
        return fields;
    }

    std::string formatSnippetForDisplay(std::string_view snippet, size_t maxLength) const {
        if (snippet.empty()) {
            return {};
        }
        if (auto formatted = ui::format_text_snippet(snippet, maxLength)) {
            return *formatted;
        }
        return "[binary] no text preview";
    }

    void outputTable(const std::vector<EnhancedDocumentInfo>& documents, std::size_t totalFound) {
        if (documents.empty()) {
            std::cout << ui::colorize("No documents found.", ui::Ansi::DIM) << "\n";
            return;
        }

        struct ColumnSpec {
            std::string header;
            size_t width;
            size_t min_width;
            bool align_right;
        };

        constexpr int kGap = 2;
        bool isVerbose = verbose_ || (cli_ && cli_->getVerbose());
        std::vector<ColumnSpec> columns;
        columns.reserve(5);
        columns.push_back({"NAME", 24, 12, false});
        columns.push_back({"TYPE", 8, 6, false});
        columns.push_back({"SIZE", 8, 6, true});
        size_t snippetIndex = std::numeric_limits<size_t>::max();
        if (showSnippets_ && !noSnippets_) {
            snippetIndex = columns.size();
            columns.push_back({"SNIPPET", 36, 12, false});
        }
        columns.push_back(
            {isVerbose ? "INDEXED" : "WHEN", isVerbose ? 19u : 12u, isVerbose ? 16u : 8u, false});

        std::vector<std::vector<std::string>> rows;
        rows.reserve(documents.size());
        for (const auto& doc : documents) {
            std::vector<std::string> cells;
            cells.reserve(columns.size());
            cells.push_back(doc.info.fileName);
            cells.push_back(doc.getFileType());
            cells.push_back(doc.getFormattedSize());
            if (snippetIndex != std::numeric_limits<size_t>::max()) {
                std::string snippetDisplay;
                if (!doc.contentSnippet.empty()) {
                    snippetDisplay = formatSnippetForDisplay(doc.contentSnippet, snippetLength_);
                    if (snippetDisplay.empty())
                        snippetDisplay = "-";
                } else if (doc.extractionStatus == "pending") {
                    snippetDisplay = "[pending]";
                } else if (doc.extractionStatus == "failed") {
                    snippetDisplay = "[failed]";
                } else {
                    snippetDisplay = "-";
                }
                cells.push_back(std::move(snippetDisplay));
            }
            cells.push_back(isVerbose ? doc.getFormattedDate() : doc.getRelativeTime());
            rows.push_back(std::move(cells));
        }

        if (noTruncate_) {
            for (size_t i = 0; i < columns.size(); ++i) {
                size_t maxWidth = ui::visible_width(columns[i].header);
                for (const auto& cells : rows) {
                    if (i < cells.size()) {
                        maxWidth = std::max(maxWidth, ui::visible_width(cells[i]));
                    }
                }
                columns[i].width = maxWidth;
            }
        } else {
            size_t totalWidth = 0;
            for (const auto& col : columns) {
                totalWidth += col.width;
            }
            if (!columns.empty()) {
                totalWidth += static_cast<size_t>(kGap) * (columns.size() - 1);
            }

            const int termWidth = ui::terminal_width();
            auto reduceColumn = [&](size_t idx) {
                if (idx >= columns.size())
                    return;
                if (totalWidth <= static_cast<size_t>(termWidth))
                    return;
                auto& col = columns[idx];
                if (col.width <= col.min_width)
                    return;
                size_t over = totalWidth - static_cast<size_t>(termWidth);
                size_t reducible = col.width - col.min_width;
                size_t delta = std::min(over, reducible);
                col.width -= delta;
                totalWidth -= delta;
            };

            reduceColumn(snippetIndex);
            reduceColumn(0);                  // name
            reduceColumn(1);                  // type
            reduceColumn(2);                  // size
            reduceColumn(columns.size() - 1); // date
        }

        // Header
        for (size_t i = 0; i < columns.size(); ++i) {
            if (i > 0)
                std::cout << std::string(kGap, ' ');
            std::cout << ui::pad_right(columns[i].header, columns[i].width);
        }
        std::cout << "\n";

        // Separator
        for (size_t i = 0; i < columns.size(); ++i) {
            if (i > 0)
                std::cout << std::string(kGap, ' ');
            std::cout << ui::repeat('-', columns[i].width);
        }
        std::cout << "\n";

        // Rows
        auto getMetadataValue = [&](const EnhancedDocumentInfo& doc,
                                    std::string_view key) -> std::optional<std::string> {
            auto it = doc.metadata.find(std::string(key));
            if (it == doc.metadata.end() || it->second.value.empty()) {
                return std::nullopt;
            }
            return it->second.value;
        };

        auto printFullMetadata = [&](const EnhancedDocumentInfo& doc) {
            if (!showMetadata_ || doc.metadata.empty()) {
                return false;
            }

            bool printed = false;
            for (const auto& [key, value] : doc.metadata) {
                if (key == "tag" || key.starts_with("tag:")) {
                    continue;
                }
                if (!printed) {
                    std::cout << "    Metadata:\n";
                    printed = true;
                }
                std::cout << "      " << key << ": " << value.value << "\n";
            }
            return printed;
        };

        auto printMetadataSummary = [&](const EnhancedDocumentInfo& doc) {
            if (showMetadata_) {
                return false;
            }

            std::vector<std::string> summaryParts;
            if (showTags_ && !doc.tags.empty()) {
                summaryParts.push_back("Tags: " + doc.getTags());
            }
            if (auto owner = getMetadataValue(doc, "owner")) {
                summaryParts.push_back("Owner: " + *owner);
            }
            if (auto source = getMetadataValue(doc, "source")) {
                summaryParts.push_back("Source: " + *source);
            }

            if (summaryParts.empty()) {
                return false;
            }

            std::string line;
            for (size_t i = 0; i < summaryParts.size(); ++i) {
                if (i > 0) {
                    line += " | ";
                }
                line += summaryParts[i];
            }

            if (!noTruncate_) {
                const int termWidth = ui::terminal_width();
                if (termWidth > 8) {
                    line = ui::truncate_to_width(line, static_cast<size_t>(termWidth - 4));
                }
            }
            std::cout << "    " << line << "\n";
            return true;
        };

        for (size_t rowIdx = 0; rowIdx < documents.size(); ++rowIdx) {
            const auto& doc = documents[rowIdx];
            const auto& cells = rows[rowIdx];

            for (size_t i = 0; i < columns.size(); ++i) {
                if (i > 0)
                    std::cout << std::string(kGap, ' ');
                std::string cell = i < cells.size() ? cells[i] : "";
                if (!noTruncate_) {
                    cell = ui::truncate_to_width(cell, columns[i].width);
                }
                if (columns[i].align_right) {
                    std::cout << ui::pad_left(cell, columns[i].width);
                } else {
                    std::cout << ui::pad_right(cell, columns[i].width);
                }
            }
            std::cout << "\n";

            if (isVerbose) {
                std::cout << "    Hash: " << doc.info.sha256Hash << "\n";
                std::cout << "    Path: " << doc.info.filePath << "\n";
                std::cout << "    MIME: " << doc.info.mimeType << "\n";

                if (doc.hasContent) {
                    std::string snippetDisplay =
                        formatSnippetForDisplay(doc.contentSnippet, snippetLength_);
                    if (!snippetDisplay.empty()) {
                        std::cout << "    Content: " << snippetDisplay << "\n";
                    }
                    if (!doc.language.empty()) {
                        std::cout << "    Language: " << doc.language << "\n";
                    }
                }

                bool printedMetadata = printFullMetadata(doc) || printMetadataSummary(doc);

                if (printedMetadata) {
                    std::cout << "\n";
                }
            } else {
                bool printedDetails = false;
                printedDetails = printFullMetadata(doc) || printedDetails;
                printedDetails = printMetadataSummary(doc) || printedDetails;
                if (printedDetails && showMetadata_) {
                    std::cout << "\n";
                }
            }
        }

        const std::size_t effectiveOffset = static_cast<std::size_t>(std::max(0, offset_));
        const std::size_t effectiveTotal =
            std::max<std::size_t>(totalFound, effectiveOffset + documents.size());
        const bool hasMore = (effectiveOffset + documents.size()) < effectiveTotal;
        if (hasMore) {
            const std::size_t nextOffset = effectiveOffset + documents.size();
            std::string hint = "Showing " + std::to_string(documents.size()) + " of " +
                               std::to_string(effectiveTotal) + " documents (use --offset " +
                               std::to_string(nextOffset) + " or --limit 0 for all)";
            std::cout << "\n" << ui::colorize(hint, ui::Ansi::DIM) << "\n";
        } else {
            std::string total = "Total: " + std::to_string(documents.size()) + " document(s)";
            std::cout << "\n" << ui::colorize(total, ui::Ansi::DIM) << "\n";
        }
    }

    // Attempt to show a simple line diff between local file content and indexed content
    // when the user provided a concrete file path via --name.
    Result<void> printPathDiffIfApplicable() {
        try {
            if (!resolvedLocalFilePath_.has_value())
                return Result<void>();
            fs::path p{*resolvedLocalFilePath_};
            if (!fs::exists(p) || !fs::is_regular_file(p))
                return Result<void>();

            // Resolve absolute path and attempt to find corresponding indexed document
            std::error_code ec;
            fs::path abs = fs::weakly_canonical(p, ec);
            if (ec) {
                std::error_code ec2;
                fs::path tmp = fs::absolute(p, ec2);
                abs = ec2 ? p : tmp;
            }

            auto appContext = cli_->getAppContext();
            if (!appContext)
                return Result<void>();
            auto documentService = app::services::makeDocumentService(*appContext);
            if (!documentService)
                return Result<void>();

            auto findByPattern =
                [&](const std::string& pat) -> std::vector<app::services::DocumentEntry> {
                app::services::ListDocumentsRequest req;
                req.pattern = pat;
                req.limit = 1000;
                req.pathsOnly = false;
                auto lr = documentService->list(req);
                if (lr && !lr.value().documents.empty())
                    return lr.value().documents;
                return {};
            };

            std::vector<app::services::DocumentEntry> matches;
            // Try exact path first
            matches = findByPattern(abs.string());
            // Try suffix match if empty
            if (matches.empty()) {
                matches = findByPattern(std::string("%/") + abs.string());
            }
            // Try basename anywhere as last resort
            if (matches.empty()) {
                matches = findByPattern(std::string("%") + abs.filename().string() + "%");
            }
            if (matches.empty())
                return Result<void>();

            // Pick newest by indexed time
            const app::services::DocumentEntry* chosen = &matches.front();
            for (const auto& d : matches) {
                if (d.indexed > chosen->indexed)
                    chosen = &d;
            }

            // Retrieve indexed content
            yams::app::services::RetrievalService rsvc;
            yams::app::services::RetrievalOptions ropts;
            yams::daemon::ClientConfig daemonCfg;
            daemonCfg.executor = getExecutor();
            if (cli_->hasExplicitDataDir()) {
                daemonCfg.dataDir = cli_->getDataPath();
            }
            auto daemonPlanRes = yams::cli::prepare_cli_daemon_client_plan(
                daemonCfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
            if (!daemonPlanRes) {
                return Result<void>();
            }
            yams::cli::apply_cli_daemon_plan_to_retrieval_options(daemonPlanRes.value(), ropts);
            yams::app::services::GetOptions greq;
            greq.hash = chosen->hash;
            greq.metadataOnly = false;
            auto gr = rsvc.get(greq, ropts);
            if (!gr)
                return Result<void>();
            const auto& indexed = gr.value();

            // Read local file (limit size for safety)
            std::ifstream ifs(abs);
            if (!ifs)
                return Result<void>();
            std::string localContent((std::istreambuf_iterator<char>(ifs)),
                                     std::istreambuf_iterator<char>());

            // If identical, print a short note and return
            if (indexed.content == localContent) {
                if (!cli_->getJsonOutput()) {
                    std::cout << "\nNo differences: local file matches indexed content ("
                              << abs.string() << ")\n";
                }
                return Result<void>();
            }

            // Produce a simple line-based diff (first 200 differing lines)
            auto toLines = [](const std::string& s) {
                std::vector<std::string> lines;
                std::stringstream ss(s);
                std::string line;
                while (std::getline(ss, line))
                    lines.push_back(line);
                return lines;
            };
            auto a = toLines(localContent);
            auto b = toLines(indexed.content);
            size_t i = 0, j = 0;
            size_t shown = 0, maxShown = 200;
            if (!cli_->getJsonOutput()) {
                std::cout << "\n=== Diff (local vs indexed) for: " << abs.string() << " ===\n";
            }
            while ((i < a.size() || j < b.size()) && shown < maxShown) {
                const std::string* la = (i < a.size()) ? &a[i] : nullptr;
                const std::string* lb = (j < b.size()) ? &b[j] : nullptr;
                if (la && lb && *la == *lb) {
                    ++i;
                    ++j;
                    continue;
                }
                if (la) {
                    if (!cli_->getJsonOutput())
                        std::cout << "- " << *la << "\n";
                    ++shown;
                    ++i;
                }
                if (lb && shown < maxShown) {
                    if (!cli_->getJsonOutput())
                        std::cout << "+ " << *lb << "\n";
                    ++shown;
                    ++j;
                }
            }
            if (!cli_->getJsonOutput() && (i < a.size() || j < b.size())) {
                std::cout << "... (diff truncated)\n";
            }
            return Result<void>();
        } catch (...) {
            return Result<void>();
        }
    }

    void outputDiffTags(const std::vector<EnhancedDocumentInfo>& documents) {
        // Categorize documents by change type
        std::vector<EnhancedDocumentInfo> addedDocs;
        std::vector<EnhancedDocumentInfo> modifiedDocs;
        std::vector<EnhancedDocumentInfo> deletedDocs;

        auto now = std::chrono::system_clock::now();
        auto windowTime = now - std::chrono::hours(24); // Default 24h window

        // Parse custom change window if specified
        if (!changeWindow_.empty()) {
            auto parsedWindow = TimeParser::parse(changeWindow_);
            if (parsedWindow) {
                windowTime = parsedWindow.value();
            }
        }

        for (const auto& doc : documents) {
            // Check if file exists on filesystem
            bool fileExists = std::filesystem::exists(doc.info.filePath);

            if (!fileExists) {
                deletedDocs.push_back(doc);
            } else {
                // Consider "added" if recently created (within window)
                if (doc.info.createdTime >= windowTime) {
                    addedDocs.push_back(doc);
                }
                // Consider "modified" if modified recently but not newly created
                else if (doc.info.modifiedTime >= windowTime ||
                         doc.info.indexedTime >= windowTime) {
                    modifiedDocs.push_back(doc);
                }
            }
        }

        std::cout << ui::section_header("Documents grouped by change type") << "\n";
        std::cout << ui::colorize("Window: " + changeWindow_, ui::Ansi::DIM) << "\n\n";

        auto renderGroup = [&](const char* label, const char* marker, const char* color,
                               const std::vector<EnhancedDocumentInfo>& group) {
            if (group.empty())
                return;
            std::string header = std::string(marker) + " " + label + " (" +
                                 std::to_string(group.size()) + " documents)";
            std::cout << ui::colorize(header, color) << "\n";
            std::cout << ui::horizontal_rule() << "\n";
            for (const auto& doc : group) {
                std::string fileType = getFileTypeIndicator(doc);
                std::string prefix = "  " + ui::colorize(marker, color);
                std::cout << prefix << " " << doc.info.fileName << " " << fileType << " ("
                          << doc.getFormattedSize() << ", " << doc.getRelativeTime() << ")\n";
            }
            std::cout << "\n";
        };

        renderGroup("ADDED", "[+]", ui::Ansi::GREEN, addedDocs);
        renderGroup("MODIFIED", "[M]", ui::Ansi::YELLOW, modifiedDocs);
        renderGroup("DELETED", "[D]", ui::Ansi::RED, deletedDocs);

        if (addedDocs.empty() && modifiedDocs.empty() && deletedDocs.empty()) {
            std::cout << ui::colorize("No recent changes found in the specified time window.",
                                      ui::Ansi::DIM)
                      << "\n";
        }

        std::string total = "Total: " + std::to_string(documents.size()) + " document(s) (" +
                            std::to_string(addedDocs.size()) + " added, " +
                            std::to_string(modifiedDocs.size()) + " modified, " +
                            std::to_string(deletedDocs.size()) + " deleted)";
        std::cout << ui::colorize(total, ui::Ansi::DIM) << "\n";
    }

    void outputJson(const std::vector<EnhancedDocumentInfo>& documents, std::size_t totalFound,
                    uint64_t changeSeq = 0, const std::string& etag = {}, bool timedOut = false) {
        json output;
        json docs = json::array();

        for (const auto& doc : documents) {
            json d;
            addContentReference(d, doc.info.sha256Hash);
            d["name"] = doc.info.fileName;
            d["path"] = doc.info.filePath;
            d["extension"] = doc.info.fileExtension;
            d["size"] = doc.info.fileSize;
            d["size-formatted"] = doc.getFormattedSize();
            d["mime_type"] = doc.info.mimeType;
            d["created"] = std::chrono::duration_cast<std::chrono::seconds>(
                               doc.info.createdTime.time_since_epoch())
                               .count();
            d["modified"] = std::chrono::duration_cast<std::chrono::seconds>(
                                doc.info.modifiedTime.time_since_epoch())
                                .count();
            d["indexed"] = std::chrono::duration_cast<std::chrono::seconds>(
                               doc.info.indexedTime.time_since_epoch())
                               .count();
            d["indexed_formatted"] = doc.getFormattedDate();
            d["relative_time"] = doc.getRelativeTime();

            if (doc.hasContent) {
                if (!compact_ || !doc.contentSnippet.empty()) {
                    d["content_snippet"] = doc.contentSnippet;
                }
                if (!compact_ || !doc.language.empty()) {
                    d["language"] = doc.language;
                }
                if (!compact_ || !doc.extractionMethod.empty()) {
                    d["extraction_method"] = doc.extractionMethod;
                }
            }

            json metadata_obj = json::object();
            for (const auto& [key, value] : doc.metadata) {
                if (key == "tag" || key.starts_with("tag:")) {
                    continue;
                }
                metadata_obj[key] = value.value;
            }
            if (!compact_ || showMetadata_ || !metadata_obj.empty()) {
                d["metadata"] = metadata_obj;
            }

            d["tags"] = doc.tags;
            docs.push_back(d);
        }

        const std::size_t effectiveOffset = static_cast<std::size_t>(std::max(0, offset_));
        const std::size_t effectiveTotal =
            std::max<std::size_t>(totalFound, effectiveOffset + documents.size());
        const bool hasMore = (effectiveOffset + documents.size()) < effectiveTotal;

        output["documents"] = docs;
        output["total"] = effectiveTotal;
        output["count"] = documents.size();
        output["limit"] = limit_;
        output["offset"] = offset_;
        output["has_more"] = hasMore;
        if (hasMore) {
            output["next_offset"] = effectiveOffset + documents.size();
        }
        if (changeSeq > 0) {
            output["change_seq"] = changeSeq;
        }
        if (!etag.empty()) {
            output["unchanged"] = false;
            output["etag"] = etag;
        }
        if (waitSeconds_ > 0 || timedOut) {
            output["timed_out"] = timedOut;
        }

        std::cout << output.dump(2) << std::endl;
    }

    void outputCsv(const std::vector<EnhancedDocumentInfo>& documents) {
        // CSV header
        std::cout << "hash,name,size,type,snippet,tags,indexed\n";

        for (const auto& doc : documents) {
            auto writeField = [](std::string value) {
                std::replace(value.begin(), value.end(), '"', '\'');
                std::replace(value.begin(), value.end(), '\n', ' ');
                std::cout << "\"" << value << "\"";
            };
            std::cout << doc.info.sha256Hash << ",";
            writeField(doc.info.fileName);
            std::cout << ",";
            std::cout << doc.info.fileSize << ",";
            writeField(doc.getFileType());
            std::cout << ",";

            std::string snippet = doc.contentSnippet;
            writeField(snippet);
            std::cout << ",";

            writeField(doc.getTags());
            std::cout << "," << doc.getFormattedDate() << "\n";
        }
    }

    void outputMinimal(const std::vector<EnhancedDocumentInfo>& documents) {
        // Just output hashes, one per line (useful for piping)
        for (const auto& doc : documents) {
            std::cout << doc.info.sha256Hash << "\n";
        }
    }

    Result<void> fallbackToFilesystemScanning() {
        // Minimal fallback - just show that metadata repo is not available
        if (format_ == "json" || cli_->getJsonOutput()) {
            json output;
            output["error"] = "Metadata repository not available";
            output["fallback"] = true;
            output["documents"] = json::array();
            output["total"] = 0;
            std::cout << output.dump(2) << std::endl;
        } else {
            std::cout << "No documents found. Metadata repository not initialized.\n";
            std::cout << "Try running: yams init\n";
        }
        return Result<void>();
    }

    bool applyTimeFilters(const metadata::DocumentInfo& doc) {
        const yams::cli::DocTimeFilters filters{.createdAfter = createdAfter_,
                                                .createdBefore = createdBefore_,
                                                .modifiedAfter = modifiedAfter_,
                                                .modifiedBefore = modifiedBefore_,
                                                .indexedAfter = indexedAfter_,
                                                .indexedBefore = indexedBefore_};
        return yams::cli::applyDocTimeFilters(doc, filters);
    }

    bool applyFileTypeFilters(const metadata::DocumentInfo& doc) {
        // Extension filter
        if (!extensions_.empty()) {
            std::string ext = doc.fileExtension;
            if (ext.empty() && !doc.fileName.empty()) {
                auto pos = doc.fileName.rfind('.');
                if (pos != std::string::npos) {
                    ext = doc.fileName.substr(pos);
                }
            }

            // Parse comma-separated extensions
            std::istringstream ss(extensions_);
            std::string token;
            bool found = false;
            while (std::getline(ss, token, ',')) {
                yams::config::trim(token);

                // Add dot if not present
                if (!token.empty() && token[0] != '.') {
                    token = "." + token;
                }

                if (ext == token) {
                    found = true;
                    break;
                }
            }

            if (!found) {
                return false;
            }
        }

        // MIME type filter
        if (!mimeType_.empty()) {
            if (doc.mimeType != mimeType_) {
                // Also check if it's a wildcard match (e.g., "image/*")
                if (mimeType_.back() == '*' && mimeType_.size() > 1) {
                    std::string prefix = mimeType_.substr(0, mimeType_.size() - 1);
                    if (doc.mimeType.find(prefix) != 0) {
                        return false;
                    }
                } else {
                    return false;
                }
            }
        }

        // File type category filter or binary/text filter
        if (!fileType_.empty() || binaryOnly_ || textOnly_) {
            // Detect file type if not already in metadata
            detection::FileSignature sig;

            if (!doc.mimeType.empty()) {
                sig.mimeType = doc.mimeType;
                sig.fileType =
                    detection::FileTypeDetector::instance().getFileTypeCategory(doc.mimeType);
                sig.isBinary =
                    detection::FileTypeDetector::instance().isBinaryMimeType(doc.mimeType);
            } else {
                // Try to detect from file path if available
                fs::path filePath = doc.filePath;
                if (fs::exists(filePath)) {
                    auto detectResult =
                        detection::FileTypeDetector::instance().detectFromFile(filePath);
                    if (detectResult) {
                        sig = detectResult.value();
                    } else {
                        // Fall back to extension-based detection
                        std::string ext = filePath.extension().string();
                        sig.mimeType = detection::FileTypeDetector::getMimeTypeFromExtension(ext);
                        sig.fileType = detection::FileTypeDetector::instance().getFileTypeCategory(
                            sig.mimeType);
                        sig.isBinary =
                            detection::FileTypeDetector::instance().isBinaryMimeType(sig.mimeType);
                    }
                } else {
                    // Use extension only
                    std::string ext = doc.fileExtension;
                    if (ext.empty() && !doc.fileName.empty()) {
                        auto pos = doc.fileName.rfind('.');
                        if (pos != std::string::npos) {
                            ext = doc.fileName.substr(pos);
                        }
                    }
                    sig.mimeType = detection::FileTypeDetector::getMimeTypeFromExtension(ext);
                    sig.fileType =
                        detection::FileTypeDetector::instance().getFileTypeCategory(sig.mimeType);
                    sig.isBinary =
                        detection::FileTypeDetector::instance().isBinaryMimeType(sig.mimeType);
                }
            }

            // Apply file type category filter
            if (!fileType_.empty()) {
                if (sig.fileType != fileType_) {
                    return false;
                }
            }

            // Apply binary/text filter
            if (binaryOnly_ && !sig.isBinary) {
                return false;
            }
            if (textOnly_ && sig.isBinary) {
                return false;
            }
        }

        return true;
    }

    bool isJsonFormat() const { return format_ == "json" || (cli_ && cli_->getJsonOutput()); }

    bool shouldFetchMetadata() const {
        if (pathsOnly_) {
            return false;
        }
        if (showMetadata_) {
            return true;
        }
        if (isJsonFormat()) {
            // Default JSON output always populates "metadata"; --compact omits it unless
            // --include-metadata / --show-metadata was explicitly requested.
            return !compact_;
        }
        return recentCount_ == 0 && format_ == "table";
    }

    Result<std::map<std::string, std::string>> parseMetadataFilterMap() const {
        auto parsedRes = parseMetadataArgs(metadataFiltersRaw_, "--metadata");
        if (!parsedRes) {
            return parsedRes.error();
        }
        std::map<std::string, std::string> metadataFilters;
        for (const auto& [rawKey, rawValue] : parsedRes.value()) {
            std::string key = rawKey;
            std::string value = rawValue;
            config::trim(key);
            config::trim(value);
            if (key.empty()) {
                return Error{ErrorCode::InvalidArgument, "Metadata key cannot be empty"};
            }
            metadataFilters[key] = value;
        }
        return metadataFilters;
    }

    YamsCLI* cli_ = nullptr;
    std::string namePattern_; // Filter by name pattern
    std::string positionalName_;
    std::string format_;
    bool jsonFlag_ = false; // --json shorthand for --format json
    std::string sortBy_;
    bool reverse_ = false;
    int limit_ = 100;
    bool verbose_ = false;
    bool pathsOnly_ = false;
    int offset_ = 0;
    int recentCount_ = 0; // 0 means not set, show all

    // New enhanced display options
    bool showSnippets_ = true;
    bool showMetadata_ = false;
    bool showTags_ = true;
    bool groupBySession_ = false;
    int snippetLength_ = 50;
    bool noSnippets_ = false;
    bool compact_ = false;
    bool noTruncate_ = false;
    std::string metadataValuesRaw_{};
    int metadataValuesLimit_ = 10000;
    bool allMetadataValues_ = false;
    std::vector<std::string> metadataFiltersRaw_;
    bool matchAnyMetadata_ = false;
    std::string collection_;
    bool latestPerName_ = false;

    // File type filters
    std::string fileType_;
    std::string mimeType_;
    std::string extensions_;
    bool binaryOnly_ = false;
    bool textOnly_ = false;

    // Time filters
    std::string createdAfter_;
    std::string createdBefore_;
    std::string modifiedAfter_;
    std::string modifiedBefore_;
    std::string indexedAfter_;
    std::string indexedBefore_;

    // Change tracking options
    bool showChanges_ = false;
    std::string sinceTime_;
    bool showDiffTags_ = false;
    bool showDeleted_ = false;
    std::string changeWindow_;
    std::string ifNoneMatch_;
    uint64_t afterSeq_ = 0;
    int waitSeconds_ = 0;

    // Tag filtering
    std::string filterTags_;
    bool matchAllTags_ = false;
    bool scopeToCwd_ = false;

    // Session filtering
    std::string sessionFilter_;

    // Snapshot operations (Task 043-05b)
    bool listSnapshots_ = false;
    std::string snapshotId_;
    std::string compareTo_;

    // Streaming configuration
    bool enableStreaming_ = true;

    std::string getFileTypeIndicator(const EnhancedDocumentInfo& doc) {
        std::string indicator = "[";

        // Add extension
        if (!doc.info.fileExtension.empty()) {
            indicator += doc.info.fileExtension;
        } else {
            indicator += "no-ext";
        }

        // Add binary/text indicator
        if (!doc.info.mimeType.empty()) {
            bool isBinary =
                detection::FileTypeDetector::instance().isBinaryMimeType(doc.info.mimeType);
            indicator += isBinary ? "|bin" : "|txt";

            // Add general file type category
            std::string category =
                detection::FileTypeDetector::instance().getFileTypeCategory(doc.info.mimeType);
            if (!category.empty() && category != "unknown") {
                indicator += "|" + category;
            }
        }

        indicator += "]";
        return indicator;
    }
};

// Factory function
std::unique_ptr<ICommand> createListCommand() {
    return std::make_unique<ListCommand>();
}

} // namespace yams::cli
