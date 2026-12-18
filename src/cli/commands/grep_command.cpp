#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <vector>
#include <yams/cli/command.h>
#include <yams/cli/content_reference.h>
#include <yams/cli/graph_helpers.h>
#include <yams/cli/live_grep.h>
#include <yams/cli/session_store.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/metadata/kg_relation_summary.h>
#include <yams/metadata/metadata_repository.h>
// Daemon client API for daemon-first grep
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/this_coro.hpp>
// Timers for streaming guard
#include <boost/asio/steady_timer.hpp>
#include <yams/cli/daemon_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/response_of.hpp>
// Retrieval facade for daemon-first grep
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/common/gitignore.h>

namespace yams::cli {

namespace {

std::string sanitizeForDisplay(std::string_view input) {
    std::string sanitized;
    sanitized.reserve(input.size());

    const auto appendHex = [&](unsigned char c) {
        constexpr char hex[] = "0123456789ABCDEF";
        sanitized.push_back('\\');
        sanitized.push_back('x');
        sanitized.push_back(hex[c >> 4]);
        sanitized.push_back(hex[c & 0x0F]);
    };

    for (unsigned char c : input) {
        if (c == '\n') {
            sanitized.append("\\n");
        } else if (c == '\r') {
            sanitized.append("\\r");
        } else if (c == '\t') {
            sanitized.push_back('\t');
        } else if (c >= 0x20 && c < 0x7F) {
            sanitized.push_back(static_cast<char>(c));
        } else {
            appendHex(c);
        }
    }

    return sanitized;
}

} // namespace

class GrepCommand : public ICommand {
private:
    // Member variables
    YamsCLI* cli_ = nullptr;
    std::filesystem::path invocationCwd_ = invocationCwdForCli();
    std::string pattern_;
    std::vector<std::string> paths_;
    std::vector<std::string> explicitPathOptions_;
    std::string includePatterns_;
    std::vector<std::string> globPatterns_;
    size_t afterContext_ = 0;
    size_t beforeContext_ = 0;
    size_t context_ = 0;
    bool ignoreCase_ = false;
    bool wholeWord_ = false;
    bool invertMatch_ = false;
    bool showLineNumbers_ = false;
    bool showFilename_ = false;
    bool noFilename_ = false;
    bool countOnly_ = false;
    bool filesOnly_ = false;
    bool filesWithoutMatch_ = false;
    bool pathsOnly_ = false;
    bool literalText_ = false;
    bool regexOnly_ = false;
    // Streaming configuration
    bool enableStreaming_ = true;
    size_t semanticLimit_ = 10;
    std::string filterTags_;
    bool matchAllTags_ = false;
    std::string colorMode_ = "auto";
    size_t maxCount_ = 20;
    bool maxCountExplicit_ = false;
    // Output format control - LLM mode is default
    bool minimalMode_ = false;
    // Session scoping
    std::optional<std::string> sessionOverride_;
    bool noSession_{false};
    std::vector<std::string> sessionPatterns_;
    bool jsonOutput_ = false;
    std::string format_ = "text";
    bool scopeToCwd_{false};
    std::string cwdOverride_;
    std::string extension_;
    std::string language_;
    bool liveFallback_{false};
    bool noLive_{false};
    bool staleIndex_{false};
    std::string worktree_;
    bool compact_{false};
    bool includeEphemeral_{false};
    std::optional<std::size_t> maxResults_;

    using RelationSummaryMap = std::unordered_map<std::string, std::string>;
    using SemanticScoreMap = std::map<std::string, double>;

    struct FilePresentation {
        std::string rawPath;
        std::string displayPath;
        std::string relationSummary;
        std::string graphExploreHint;
        std::string extension;
    };

    struct FileMatchAggregates {
        std::set<std::string> files;
        SemanticScoreMap semanticOnlyScores;
        std::map<std::string, size_t> regexCounts;
    };

    struct RichRenderedMatch {
        size_t lineNumber{0};
        std::string lineText;
        std::vector<std::string> contextBefore;
        std::vector<std::string> contextAfter;
        std::string prefixText;
        const char* prefixColor{nullptr};
        bool leadingGapSeparator{false};
    };

    struct RichFileMatches {
        FilePresentation file;
        size_t totalMatches{0};
        size_t regexMatches{0};
        size_t semanticMatches{0};
        std::vector<RichRenderedMatch> matches;
    };

    bool shouldApplySessionPatterns(const std::vector<std::string>& sessionPatterns) const {
        return sessionOverride_.has_value() && !sessionPatterns.empty();
    }

    bool shouldShowSpinner() const {
        bool jsonMode = jsonOutput_ || (cli_ && cli_->getJsonOutput());
        return !jsonMode && !pathsOnly_ && !filesOnly_ && !countOnly_ && !compact_ &&
               !(cli_ && cli_->getQuiet());
    }

public:
    std::string getName() const override { return "grep"; }

    std::string getDescription() const override {
        return "Search for regex patterns within file contents";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("grep", getDescription());
        if (cli_)
            cli_->registerReadOptions(*cmd);

        // Positional pattern: make optional and provide friendly alternatives (-e/--pattern or --)
        cmd->add_option("pattern", pattern_,
                        "Regular expression pattern to search for (if it begins with '-', use -- "
                        "to end options or -e/--expr)");

        // Explicit pattern option to handle leading '-' patterns ergonomically
        cmd->add_option("-e,--expr,--regexp", pattern_,
                        "Explicit pattern (rg-compatible --regexp; use when pattern starts with "
                        "'-' or to avoid ambiguity)");

        cmd->add_option("paths", paths_,
                        "Files or directories to search (default: all indexed files)");
        // Alias: --path (singular) maps to explicitPathOptions_ so it is never popped as pattern
        cmd->add_option("--path", explicitPathOptions_, "Alias for --paths (can be repeated)");

        // Pattern filtering
        cmd->add_option("--include", includePatterns_,
                        "File patterns to include (e.g., '*.md,*.txt')");
        cmd->add_option("-g,--glob", globPatterns_,
                        "rg-compatible file glob filter (repeatable; merged with --include)");

        // Context options
        cmd->add_option("-A,--after", afterContext_, "Show N lines after match")->default_val(0);
        cmd->add_option("-B,--before", beforeContext_, "Show N lines before match")->default_val(0);
        cmd->add_option("-C,--context", context_, "Show N lines before and after match")
            ->default_val(0);

        // Search options
        cmd->add_flag("-i,--ignore-case", ignoreCase_, "Case-insensitive search");
        cmd->add_flag("-w,--word", wholeWord_, "Match whole words only");
        cmd->add_flag("-v,--invert", invertMatch_, "Invert match (show non-matching lines)");
        cmd->add_flag("-n,--line-numbers", showLineNumbers_, "Show line numbers");
        cmd->add_flag("-H,--with-filename", showFilename_, "Show filename with matches");
        cmd->add_flag("--no-filename", noFilename_, "Never show filename");
        cmd->add_flag("-c,--count", countOnly_, "Show only count of matching lines");
        cmd->add_flag("-l,--files-with-matches", filesOnly_, "Show only filenames with matches");
        cmd->add_flag("-L,--files-without-match", filesWithoutMatch_,
                      "Show only filenames without matches");
        cmd->add_flag("--paths-only", pathsOnly_, "Show only file paths (no content)");
        cmd->add_flag("-F,--fixed-strings,--literal-text,-Q", literalText_,
                      "Treat pattern as literal text, not regex (escapes special characters). "
                      "Use this for patterns with ()[]{}.*+? characters. "
                      "Example: yams grep -F \"dependency('tbb'\" --include=\"**/meson.build\"");

        // Hybrid search options
        cmd->add_flag("--regex-only", regexOnly_, "Disable semantic search, use regex only");
        cmd->add_option("--semantic-limit", semanticLimit_, "Number of semantic results to show")
            ->default_val(10);

        // Tag filtering options
        cmd->add_option("--tags,--tag", filterTags_,
                        "Filter results by tags (comma-separated, e.g., work,important)");
        cmd->add_flag("--match-all-tags", matchAllTags_,
                      "Require all specified tags (default: match any)");

        // Output options
        cmd->add_option("--color", colorMode_, "Color mode: always, never, auto")
            ->default_val("auto")
            ->check(CLI::IsMember({"always", "never", "auto"}));

        cmd->add_option("-m,--max-count", maxCount_,
                        "Stop after N matches per file (rg-compatible; not a global result cap)")
            ->default_val(20);

        cmd->add_option("--limit", maxCount_,
                        "Alias for --max-count: per-file match cap, not a global result cap")
            ->default_val(20);

        cmd->add_flag(
            "--no-streaming",
            [this](bool v) {
                if (v)
                    enableStreaming_ = false;
            },
            "Disable streaming responses from daemon");

        // Output format control
        cmd->add_flag("--minimal", minimalMode_,
                      "Use minimal grep-style output (default: LLM-friendly rich context)");
        cmd->add_flag("--compact", compact_, "One bounded path:line: snippet per hit; no banners");
        cmd->add_flag("--include-ephemeral", includeEphemeral_,
                      "Include scratch paths excluded by search.exclude_paths");
        cmd->add_option("--max-results", maxResults_,
                        "Global result cap across files (paths-only default: 50; 0: unlimited); "
                        "-m remains per file")
            ->check(CLI::NonNegativeNumber);

        // Session scoping controls
        cmd->add_option("--session", sessionOverride_, "Use this session for scoping");
        cmd->add_flag("--global,--no-session", noSession_, "Bypass session scoping");
        cmd->add_flag("--json", jsonOutput_, "Output results as JSON");
        cmd->add_option("--format", format_, "Output format: text, json")
            ->default_val("text")
            ->check(CLI::IsMember({"text", "json"}));
        cmd->add_option("--cwd", cwdOverride_,
                        "Scope grep to a directory (default: current working directory)")
            ->expected(0, 1);
        cmd->add_flag("--here", scopeToCwd_,
                      "Scope grep to current working directory (adds CWD as path prefix filter)");
        cmd->add_option("--ext,--extension", extension_,
                        "Filter by file extension (e.g., .cpp or cpp)");
        cmd->add_option("--lang", language_,
                        "Language preset for extensions (currently: cpp => .cpp,.cc,.cxx,.h,.hpp)")
            ->check(CLI::IsMember({"cpp", "c++", "cxx"}, CLI::ignore_case));
        cmd->add_option("--worktree", worktree_, "Scope to a registered Git worktree name or path");
        cmd->add_flag("--live", liveFallback_,
                      "Grep the live filesystem directly, without a daemon/index query (uses rg "
                      "when available)");
        cmd->add_flag(
            "--no-live",
            [this](bool v) {
                if (v) {
                    liveFallback_ = false;
                    noLive_ = true;
                }
            },
            "Disable automatic live fallback when a scoped repo index is stale");

        cmd->callback([this, cmd]() {
            if (format_ == "json") {
                jsonOutput_ = true;
            }
            maxCountExplicit_ =
                cmd->count("-m") > 0 || cmd->count("--max-count") > 0 || cmd->count("--limit") > 0;
            if (pattern_.empty() && !paths_.empty()) {
                pattern_ = paths_.front();
                paths_.erase(paths_.begin());
            }
            if (!explicitPathOptions_.empty()) {
                paths_.insert(paths_.end(), explicitPathOptions_.begin(),
                              explicitPathOptions_.end());
            }

            if (pattern_.empty()) {
                bool hasFilters = !filterTags_.empty() || !paths_.empty() ||
                                  !includePatterns_.empty() || !globPatterns_.empty();
                if (hasFilters) {
                    pattern_ = ".*";
                    regexOnly_ = true;
                } else {
                    throw CLI::ValidationError(
                        "pattern",
                        "Pattern not provided. Tip: if your pattern starts with '-' (e.g., "
                        "'--tags|foo'), use -- to end options: \n  yams grep -- "
                        "\"--tags|knowledge graph|kg\" --include=\"docs/**/*.md\"\nOr use the "
                        "explicit option: \n  yams grep -e \"--tags|knowledge graph|kg\" "
                        "--include=\"docs/**/*.md\"");
                }
            }

            if (cmd->count("--cwd") > 0 && cwdOverride_.empty())
                scopeToCwd_ = true;

            // Auto-detect literal strings to enable FTS fast path unless user specified regex
            if (!literalText_ && !regexOnly_) {
                const std::string specialChars = "\\^$.|?*+()[]{}";
                bool isLiteral = true;
                for (char c : pattern_) {
                    if (specialChars.find(c) != std::string::npos) {
                        isLiteral = false;
                        break;
                    }
                }
                if (isLiteral) {
                    literalText_ = true;
                    spdlog::debug("Auto-detected literal pattern, enabling FTS fast path.");
                }
            }

            // Normalize popular PCRE inline flags like (?i) to CLI flags and ECMAScript-compatible
            // regex. Skip when -F/--literal-text is active so literal patterns are never mutated.
            if (!literalText_) {
                bool modified = false;
                std::string normalized = pattern_;
                const std::string needle = "(?i)";
                size_t pos = 0;
                while ((pos = normalized.find(needle, pos)) != std::string::npos) {
                    normalized.erase(pos, needle.size());
                    modified = true;
                }
                // Handle leading (?i:...): replace "(?i:" with "(" so the group stays valid.
                if (normalized.rfind("(?i:", 0) == 0) {
                    normalized.erase(1, 3);
                    modified = true;
                }
                if (modified) {
                    if (!ignoreCase_)
                        ignoreCase_ = true;
                    pattern_ = normalized;
                    const bool quietOrJson = jsonOutput_ || format_ == "json" ||
                                             (cli_ && (cli_->getJsonOutput() || cli_->getQuiet()));
                    if (!compact_ && !quietOrJson) {
                        std::ostringstream pcmd;
                        pcmd << "Proposed Command\n  └ yams grep \"" << pattern_ << "\"";
                        if (!includePatterns_.empty()) {
                            pcmd << " --include=\"" << includePatterns_ << "\"";
                        }
                        if (showFilename_)
                            pcmd << " -H";
                        if (showLineNumbers_)
                            pcmd << " -n";
                        if (regexOnly_)
                            pcmd << " --regex-only";
                        if (ignoreCase_)
                            pcmd << " -i";
                        if (pathsOnly_)
                            pcmd << " --paths-only";
                        std::cerr << pcmd.str() << std::endl;
                    }
                }
            }
            if (!noSession_) {
                auto sessionPatterns =
                    yams::cli::session_store::active_include_patterns(sessionOverride_);
                if (shouldApplySessionPatterns(sessionPatterns)) {
                    sessionPatterns_ = std::move(sessionPatterns);
                } else {
                    sessionPatterns_.clear();
                    if (!sessionPatterns.empty()) {
                        spdlog::debug("[CLI] Skipping session include patterns outside CWD");
                    }
                }
            } else {
                sessionPatterns_.clear();
            }

            cli_->setPendingCommand(this);
        });
    }

    Result<void> execute() override {
        jsonOutput_ = jsonOutput_ || format_ == "json" || (cli_ && cli_->getJsonOutput());
        OutputBudget outputBudget(std::cout,
                                  (cli_ && !jsonOutput_) ? cli_->outputBudgetChars() : 0);
        struct ColorModeGuard {
            ui::ColorMode prev;
            ~ColorModeGuard() { ui::set_color_mode(prev); }
        } colorGuard{ui::color_mode()};
        if (colorMode_ == "always") {
            ui::set_color_mode(ui::ColorMode::ForceOn);
        } else if (colorMode_ == "never") {
            ui::set_color_mode(ui::ColorMode::ForceOff);
        } else {
            ui::set_color_mode(ui::ColorMode::Auto);
        }
        try {
            invocationCwd_ = invocationCwdForCli();
            if (!worktree_.empty()) {
                cwdOverride_ = resolveWorktree(invocationCwd_, worktree_).string();
                scopeToCwd_ = true;
                sessionPatterns_.clear();
            }
            // Attempt daemon-first grep with complete protocol mapping
            {
                std::string cwdScope;
                if (scopeToCwd_ || !cwdOverride_.empty()) {
                    cwdScope = resolvedCwdScopeRoot().lexically_normal().generic_string();
                    spdlog::debug("[CLI] Scoping grep to workspace: {}", cwdScope);
                }

                yams::app::services::GrepOptions dreq;
                dreq.pattern = pattern_;
                dreq.paths = paths_; // Use new paths field for multiple paths
                dreq.scopePathPrefix = std::move(cwdScope);
                // Expand concrete paths/basenames into suffix-matching globs for subpath use-cases
                if (!dreq.paths.empty()) {
                    std::vector<std::string> extra;
                    for (const auto& p : dreq.paths) {
                        if (p.find('*') == std::string::npos && p.find('?') == std::string::npos) {
                            extra.push_back(std::string("*") + p); // suffix subpath
                            std::string base = p;
                            try {
                                base = std::filesystem::path(p).filename().string();
                            } catch (const std::exception& e) {
                                spdlog::trace("grep path basename extraction failed for '{}': {}",
                                              p, e.what());
                            } catch (...) {
                                spdlog::trace("grep path basename extraction failed for '{}'", p);
                            }
                            if (!base.empty() && base != p)
                                extra.push_back(std::string("*") + base);
                        }
                    }
                    dreq.paths.insert(dreq.paths.end(), extra.begin(), extra.end());
                }
                dreq.caseInsensitive = ignoreCase_;
                dreq.invertMatch = invertMatch_;

                // Handle context options with proper precedence
                if (context_ > 0) {
                    dreq.contextLines = static_cast<int>(context_);
                    dreq.beforeContext = static_cast<int>(context_);
                    dreq.afterContext = static_cast<int>(context_);
                } else {
                    dreq.contextLines = 0;
                    dreq.beforeContext = static_cast<int>(beforeContext_);
                    dreq.afterContext = static_cast<int>(afterContext_);
                }

                // Map all CLI options to daemon protocol
                dreq.includePatterns = explicitIncludePatterns();
                auto langPatterns = languageIncludePatterns();
                dreq.includePatterns.insert(dreq.includePatterns.end(), langPatterns.begin(),
                                            langPatterns.end());
                if (!extension_.empty()) {
                    std::string ext = extension_;
                    if (ext.front() != '.')
                        ext.insert(ext.begin(), '.');
                    dreq.includePatterns.push_back(std::string("**/*") + ext);
                }
                // Merge session patterns as include filters (not paths!)
                if (!sessionPatterns_.empty()) {
                    dreq.includePatterns.insert(dreq.includePatterns.end(),
                                                sessionPatterns_.begin(), sessionPatterns_.end());
                }
                dreq.recursive = true; // Default to recursive
                dreq.wholeWord = wholeWord_;
                dreq.showLineNumbers = showLineNumbers_;
                dreq.showFilename = showFilename_;
                dreq.noFilename = noFilename_;
                dreq.countOnly = countOnly_;
                dreq.filesOnly = filesOnly_;
                dreq.filesWithoutMatch = filesWithoutMatch_;
                dreq.pathsOnly = pathsOnly_;
                dreq.literalText = literalText_;
                dreq.regexOnly = regexOnly_;
                dreq.semanticLimit = semanticLimit_;
                dreq.filterTags = parseCommaSeparated(filterTags_);
                dreq.matchAllTags = matchAllTags_;
                dreq.colorMode = colorMode_;
                // Avoid saturating -c/--count at the default 20-per-file cap unless -m was
                // explicit.
                dreq.maxMatches = (countOnly_ && !maxCountExplicit_) ? 0 : maxCount_;
                if (maxResults_) {
                    dreq.resultLimit = *maxResults_;
                }

                // Session scoping: enable hot path optimization only when session is active
                bool hasActiveSession = !noSession_ && !sessionPatterns_.empty();
                dreq.useSession = hasActiveSession;
                if (hasActiveSession && sessionOverride_) {
                    dreq.sessionName = *sessionOverride_;
                }

                bool jsonMode = jsonOutput_ || (cli_ && cli_->getJsonOutput());

                auto render =
                    [&, jsonMode](const yams::daemon::GrepResponse& rawResp) -> Result<void> {
                    auto resp = rawResp;
                    if (!includeEphemeral_ && cli_ && filterTags_.empty()) {
                        std::erase_if(resp.matches, [&](const auto& match) {
                            return excludeRetrievalPath(match.file, cli_->retrievalOutputConfig());
                        });
                    }
                    capGrepResults(resp.matches, maxResults_.value_or(pathsOnly_ ? 50 : 0),
                                   pathsOnly_ || filesOnly_ || filesWithoutMatch_);
                    if (resp.matches.empty() && !jsonMode &&
                        (compact_ || pathsOnly_ || (cli_ && cli_->getQuiet()))) {
                        std::cout << "(no results)\n";
                        if (staleIndex_)
                            std::cout << "(index stale; refresh with yams add --changed)\n";
                        return Result<void>();
                    }
                    if (pathsOnly_ && !jsonMode) {
                        if (resp.matches.empty())
                            std::cout << "(no results)\n";
                        for (const auto& match : resp.matches) {
                            std::cout << sanitizeForDisplay(match.file) << '\n';
                            noteOutputResult(std::cout);
                        }
                        return Result<void>();
                    }
                    if (compact_ && !jsonMode && !pathsOnly_ && !filesOnly_ && !countOnly_) {
                        if (resp.matches.empty())
                            std::cout << "(no results)\n";
                        for (const auto& match : resp.matches) {
                            const auto path =
                                describeFileForCli(match.file, {}, invocationCwd_).displayPath;
                            std::cout << compactHit(path, match.lineNumber, match.line);
                            noteOutputResult(std::cout);
                        }
                        return Result<void>();
                    }
                    if (staleIndex_ && resp.queryInfo == "live-working-tree-fallback" &&
                        !jsonMode && !pathsOnly_ && !filesOnly_ && !countOnly_ && !compact_ &&
                        !(cli_ && cli_->getQuiet())) {
                        std::cerr << ui::colorize("Index stale; using live working-tree results.",
                                                  ui::Ansi::DIM)
                                  << std::endl;
                    }
                    std::set<std::string> relationFiles;
                    for (const auto& match : resp.matches) {
                        if (!match.file.empty()) {
                            relationFiles.insert(match.file);
                        }
                    }
                    const auto relationSummaries =
                        (compact_ || pathsOnly_ || (cli_ && cli_->getQuiet()))
                            ? RelationSummaryMap{}
                            : buildRelationSummaryMap(relationFiles);

                    // The scan stops at a time budget on large stores. Say so on stderr in
                    // every output mode, JSON included: a partial answer must not read as a
                    // complete one. `budget_exhausted` is set only by the clock, unlike
                    // `timeout_triggered`, which the result cap and cancellation also set.
                    const auto budgetStop = resp.searchStats.find("budget_exhausted");
                    const bool budgetExhausted =
                        budgetStop != resp.searchStats.end() && budgetStop->second == "1";
                    if (budgetExhausted) {
                        const auto budget = resp.searchStats.find("budget_ms");
                        std::cerr << "note: grep stopped at its "
                                  << (budget != resp.searchStats.end() ? budget->second + " ms "
                                                                       : std::string{})
                                  << "time budget; results are incomplete. Narrow the scope "
                                     "(--cwd, --include or a path) to search it fully.\n";
                    }

                    // JSON output mode
                    if (jsonMode) {
                        nlohmann::json j;
                        j["pattern"] = pattern_;
                        if (budgetExhausted) {
                            j["incomplete"] = true;
                        }
                        const uint64_t reportedTotal =
                            resp.totalMatches > 0 ? resp.totalMatches
                                                  : static_cast<uint64_t>(resp.matches.size());
                        j["total_matches"] = reportedTotal;
                        j["files_searched"] = resp.filesSearched;
                        j["execution_time_ms"] = resp.executionTimeMs;
                        if (reportedTotal > resp.matches.size()) {
                            j["returned_matches"] = resp.matches.size();
                            j["truncated"] = true;
                        }
                        if (pathsOnly_ || filesOnly_) {
                            nlohmann::json pathsArr = nlohmann::json::array();
                            std::set<std::string> seenPathSet;
                            for (const auto& match : resp.matches) {
                                if (!match.file.empty() && seenPathSet.insert(match.file).second) {
                                    pathsArr.push_back(match.file);
                                }
                            }
                            j["paths"] = std::move(pathsArr);
                        }
                        if (filesWithoutMatch_) {
                            nlohmann::json withoutArr = nlohmann::json::array();
                            if (!resp.filesWithout.empty()) {
                                for (const auto& fp : resp.filesWithout) {
                                    withoutArr.push_back(fp);
                                }
                            } else {
                                for (const auto& match : resp.matches) {
                                    withoutArr.push_back(match.file);
                                }
                            }
                            j["files_without"] = std::move(withoutArr);
                        }
                        j["matches"] = nlohmann::json::array();
                        for (const auto& match : resp.matches) {
                            nlohmann::json m;
                            m["file"] = match.file;
                            addContentReference(m, match.hash);
                            m["line_number"] = match.lineNumber;
                            m["line"] = match.line;
                            m["match_type"] = match.matchType;
                            if (match.matchType == "semantic") {
                                m["confidence"] = match.confidence;
                            }
                            if (!match.contextBefore.empty()) {
                                m["context_before"] = match.contextBefore;
                            }
                            if (!match.contextAfter.empty()) {
                                m["context_after"] = match.contextAfter;
                            }
                            addGraphFields(m, describeFile(relationSummaries, match.file));
                            j["matches"].push_back(m);
                        }
                        if (!relationSummaries.empty()) {
                            nlohmann::json rel = nlohmann::json::object();
                            for (const auto& [file, summary] : relationSummaries) {
                                rel[file] = summary;
                            }
                            j["relation_summaries"] = std::move(rel);
                        }
                        std::cout << j.dump(2) << std::endl;
                        return Result<void>();
                    }

                    // Informative note: reflect the normalized command actually executed (debug
                    // only)
                    if (spdlog::get_level() <= spdlog::level::debug) {
                        std::ostringstream ran;
                        ran << "Ran yams grep \"" << pattern_ << "\"";
                        if (!includePatterns_.empty())
                            ran << " --include=\"" << includePatterns_ << "\"";
                        if (showFilename_)
                            ran << " -H";
                        if (showLineNumbers_)
                            ran << " -n";
                        if (regexOnly_)
                            ran << " --regex-only";
                        if (ignoreCase_)
                            ran << " -i";
                        if (pathsOnly_)
                            ran << " --paths-only";
                        spdlog::debug(ran.str());
                    }
                    // Handle different output modes
                    if (pathsOnly_ || filesOnly_ || filesWithoutMatch_) {
                        const auto aggregates = collectDaemonFileAggregates(resp.matches);
                        renderPathResults(aggregates.files, aggregates.semanticOnlyScores,
                                          relationSummaries, resp.filesSearched);
                    } else if (countOnly_) {
                        const auto aggregates = collectDaemonFileAggregates(resp.matches);
                        renderCountResults(aggregates.regexCounts, aggregates.semanticOnlyScores,
                                           relationSummaries, resp.filesSearched);
                    } else {
                        if (resp.matches.empty()) {
                            renderNoResults(resp.filesSearched);
                            return Result<void>();
                        }

                        if (minimalMode_) {
                            renderDaemonMinimalMatches(resp.matches, relationSummaries);
                        } else {
                            renderDaemonRichMatches(resp.matches, relationSummaries,
                                                    resp.searchStats, resp.totalMatches);
                        }
                    }

                    if (resp.totalMatches > 0) {
                        spdlog::debug("Found {} matches in {} files", resp.totalMatches,
                                      resp.matches.size());
                    }
                    return Result<void>();
                };

                // Explicit live reads never pay the daemon or freshness-scan cost. Automatic
                // fallback is limited to repo-scoped reads (CWD/override or existing local paths)
                // so indexed document-name queries like `--path other.txt` stay on the index.
                bool hasLocalPathTarget = false;
                for (const auto& p : paths_) {
                    std::error_code ec;
                    std::filesystem::path candidate(p);
                    if (!candidate.is_absolute()) {
                        candidate = invocationCwd_ / candidate;
                    }
                    if (std::filesystem::exists(candidate, ec) && !ec) {
                        hasLocalPathTarget = true;
                        break;
                    }
                }
                if (!liveFallback_ && !noLive_ && filterTags_.empty() &&
                    (scopeToCwd_ || !cwdOverride_.empty() || hasLocalPathTarget)) {
                    try {
                        const auto files = readRepoFiles(liveFallbackRoot());
                        auto freshness = cli_->repoFreshness(files);
                        staleIndex_ = freshness && freshness.value().stale();
                    } catch (const std::exception& error) {
                        spdlog::debug("grep: repo freshness unavailable: {}", error.what());
                    }
                }
                if (liveFallback_ || (staleIndex_ && !noLive_)) {
                    if (!filterTags_.empty())
                        return Error{
                            ErrorCode::InvalidArgument,
                            "--live reads files without metadata; use --no-live with --tags"};
                    LiveGrepOptions options;
                    options.pattern = pattern_;
                    options.root = liveFallbackRoot();
                    options.literal = literalText_;
                    options.ignoreCase = ignoreCase_;
                    options.wholeWord = wholeWord_;
                    options.invert = invertMatch_;
                    options.pathsOnly = pathsOnly_ || filesOnly_ || filesWithoutMatch_;
                    options.filesWithoutMatch = filesWithoutMatch_;
                    options.beforeContext = context_ > 0 ? context_ : beforeContext_;
                    options.afterContext = context_ > 0 ? context_ : afterContext_;
                    options.perFileLimit = (countOnly_ && !maxCountExplicit_) ? 0 : maxCount_;
                    options.resultLimit = maxResults_.value_or(pathsOnly_ ? 50 : 0);
                    options.globs = dreq.includePatterns;
                    options.acceptPath = [&](std::string_view path) {
                        return pathMatchesLiveFilters(std::filesystem::path(path)) &&
                               (includeEphemeral_ || !cli_ || !filterTags_.empty() ||
                                !excludeRetrievalPath(path, cli_->retrievalOutputConfig()));
                    };
                    const auto liveStart = std::chrono::steady_clock::now();
                    auto live = liveGrep(options);
                    if (live.available) {
                        yams::daemon::GrepResponse response;
                        response.queryInfo = "live-working-tree-fallback";
                        response.executionTimeMs =
                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - liveStart)
                                .count();
                        for (auto& hit : live.hits) {
                            yams::daemon::GrepMatch match;
                            match.file = std::move(hit.path);
                            match.line = std::move(hit.line);
                            match.lineNumber = hit.lineNumber;
                            match.contextBefore = std::move(hit.contextBefore);
                            match.contextAfter = std::move(hit.contextAfter);
                            match.matchType = "live";
                            match.confidence = 1.0;
                            response.matches.push_back(std::move(match));
                        }
                        response.totalMatches = response.matches.size();
                        return render(response);
                    }
                    if (auto fallback = buildLiveFallbackResponse({}))
                        return render(*fallback);
                    return render({});
                }

                const auto explicitDataDir = (cli_ && cli_->hasExplicitDataDir())
                                                 ? cli_->getDataPath()
                                                 : std::filesystem::path{};
                yams::cli::CliDaemonRequestOptions daemonOpts;
                daemonOpts.accessPolicy = yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
                daemonOpts.enableChunkedResponses = enableStreaming_;
                daemonOpts.requestTimeout = std::chrono::milliseconds(30000);
                daemonOpts.headerTimeout = std::chrono::milliseconds(30000);
                daemonOpts.bodyTimeout = std::chrono::milliseconds(120000);

                auto preparedRes =
                    yams::cli::prepare_cli_retrieval(getExecutor(), explicitDataDir, daemonOpts);
                if (!preparedRes) {
                    return preparedRes.error();
                }
                auto prepared = std::move(preparedRes.value());
                if (prepared.plan.usedInProcessFallback) {
                    spdlog::info(
                        "grep: socket transport unavailable; using in-process transport: {}",
                        prepared.plan.fallbackReason);
                }
                // Use RetrievalService facade with helper-resolved transport plan.
                yams::app::services::RetrievalService rsvc;
                // Show spinner during search
                std::shared_ptr<ui::SpinnerRunner> spinner =
                    shouldShowSpinner() ? std::make_shared<ui::SpinnerRunner>() : nullptr;
                if (spinner) {
                    spinner->start("Searching...");
                }
                auto stopSpinner = [&spinner]() {
                    if (spinner) {
                        spinner->stop();
                    }
                };

                auto gres = rsvc.grep(dreq, prepared.options);
                stopSpinner();
                if (!gres) {
                    if (yams::cli::is_transport_failure(gres.error())) {
                        return gres.error();
                    }
                    // Check if it's a regex error and provide helpful hint
                    std::string errMsg = gres.error().message;
                    if (errMsg.find("regex") != std::string::npos ||
                        errMsg.find("Mismatched") != std::string::npos) {
                        if (cli_)
                            cli_->setErrorHint(literalRetryHint(pattern_));
                        return Error{ErrorCode::InvalidArgument, errMsg};
                    }
                    return gres.error();
                }
                auto rr = render(gres.value());
                if (!rr)
                    return rr.error();
                return Result<void>();
            }

            return Error{ErrorCode::InvalidState, "Grep request was not dispatched"};

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, std::string("Unexpected error: ") + e.what()};
        }
    }

private:
    // Helper to get relative time description
    std::string getRelativeTime(const std::chrono::system_clock::time_point& tp) const {
        auto now = std::chrono::system_clock::now();
        auto diff = std::chrono::duration_cast<std::chrono::hours>(now - tp);

        if (diff.count() < 1) {
            auto mins = std::chrono::duration_cast<std::chrono::minutes>(now - tp);
            return std::to_string(mins.count()) + "m ago";
        } else if (diff.count() < 24) {
            return std::to_string(diff.count()) + "h ago";
        } else if (diff.count() < 168) { // 7 days
            return std::to_string(diff.count() / 24) + "d ago";
        } else if (diff.count() < 720) { // 30 days
            return std::to_string(diff.count() / 168) + "w ago";
        } else {
            return std::to_string(diff.count() / 720) + "mo ago";
        }
    }

    bool patternLooksIntentionallyRegex() const {
        return pattern_.find('|') != std::string::npos ||
               pattern_.find(".*") != std::string::npos ||
               pattern_.find(".+") != std::string::npos ||
               pattern_.find("\\d") != std::string::npos ||
               pattern_.find("\\s") != std::string::npos ||
               pattern_.find("\\w") != std::string::npos ||
               (!pattern_.empty() && (pattern_.front() == '^' || pattern_.back() == '$'));
    }

    // "retry with -F" hint with the pattern single-quoted for a POSIX shell.
    // A pattern with control bytes is left out rather than echoed raw.
    static std::string literalRetryHint(const std::string& pattern) {
        const bool printable = std::none_of(pattern.begin(), pattern.end(), [](char c) {
            const auto u = static_cast<unsigned char>(c);
            return u < 0x20 || u == 0x7f;
        });
        if (!printable)
            return "for literal text, retry with -F";
        std::string quoted = "'";
        for (const char c : pattern) {
            if (c == '\'')
                quoted += "'\\''";
            else
                quoted += c;
        }
        quoted += "'";
        return "for literal text, retry with -F: yams grep -F " + quoted;
    }

    // Helper to explain regex/literal mode without over-claiming that the user made a mistake.
    void printLiteralTextHint() const {
        if (compact_ || (cli_ && cli_->getQuiet()))
            return;
        if (!literalText_ && !pattern_.empty()) {
            const std::string regexSpecialChars = "()[]{}.*+?\\^$|";
            bool hasSpecialChars = false;
            for (char c : pattern_) {
                if (regexSpecialChars.find(c) != std::string::npos) {
                    hasSpecialChars = true;
                    break;
                }
            }

            if (hasSpecialChars) {
                if (patternLooksIntentionallyRegex()) {
                    std::cerr << "\nTip: Pattern was interpreted as a regular expression.\n"
                              << "     If you intended literal text instead, retry with -F:\n";
                } else {
                    std::cerr << "\nTip: Pattern contains characters that are special in regex.\n"
                              << "     If you intended literal text, retry with -F:\n";
                }
                std::cerr << "     yams grep -F \"" << pattern_ << "\"";
                if (!includePatterns_.empty()) {
                    std::cerr << " --include=\"" << includePatterns_ << "\"";
                }
                std::cerr << "\n";
            }
        }
    }

    void printNoResultsDiagnostics(std::optional<uint64_t> filesSearched = std::nullopt) const {
        if (compact_ || (cli_ && cli_->getQuiet()))
            return;
        printLiteralTextHint();
        if (jsonOutput_ || pathsOnly_ || filesOnly_ || countOnly_) {
            return;
        }
        std::cerr << "\nDiagnostics:\n";
        if (filesSearched.has_value()) {
            std::cerr << "  indexed_files_searched=" << *filesSearched << "\n";
            if (*filesSearched == 0) {
                std::cerr << "  No indexed files matched the requested scope/filters.\n";
            }
        } else {
            std::cerr << "  indexed_files_searched=unknown (daemon did not report the count)\n";
        }
        std::cerr << "  If you expected current-worktree hits, the YAMS index may be stale or the "
                     "scope may be too narrow.\n"
                  << "  Try: yams status; yams grep --lang cpp \"" << pattern_
                  << "\" --cwd .; yams add . -r --include \"*.cpp,*.h,*.hpp\".\n";
    }

    std::unordered_map<std::string, std::string>
    buildRelationSummaryMap(const std::set<std::string>& files, std::size_t maxLookups = 64) const {
        std::unordered_map<std::string, std::string> summaryByFile;
        if (!cli_ || files.empty()) {
            return summaryByFile;
        }
        auto kgStore = cli_->getKnowledgeGraphStore();
        if (!kgStore) {
            return summaryByFile;
        }

        std::size_t lookedUp = 0;
        for (const auto& file : files) {
            if (file.empty() || lookedUp >= maxLookups) {
                continue;
            }
            auto summary = metadata::collectFileRelationSummary(kgStore.get(), file);
            if (summary.has_value()) {
                auto formatted =
                    metadata::formatRelationSummary(summary->topRelations, true /*humanReadable*/);
                if (!formatted.empty()) {
                    summaryByFile[file] = std::move(formatted);
                }
            }
            ++lookedUp;
        }
        return summaryByFile;
    }

    std::string relationHintForFile(const RelationSummaryMap& summaries,
                                    const std::string& file) const {
        if (auto it = summaries.find(file); it != summaries.end()) {
            return it->second;
        }

        const auto normalizedFile = yams::app::services::utils::normalizeLookupPath(file);
        if (!normalizedFile.normalized.empty()) {
            for (const auto& [candidate, summary] : summaries) {
                if (yams::app::services::utils::normalizeLookupPath(candidate).normalized ==
                    normalizedFile.normalized) {
                    return summary;
                }
            }
        }

        const auto filename = std::filesystem::path(file).filename().string();
        if (filename.empty()) {
            return {};
        }

        std::string match;
        for (const auto& [candidate, summary] : summaries) {
            if (std::filesystem::path(candidate).filename().string() != filename) {
                continue;
            }
            if (match.empty()) {
                match = summary;
                continue;
            }
            if (match != summary) {
                return {};
            }
        }
        if (!match.empty()) {
            return match;
        }
        return {};
    }

    static const char* scoreColor(double score) {
        if (score >= 0.8) {
            return ui::Ansi::GREEN;
        }
        if (score >= 0.5) {
            return ui::Ansi::YELLOW;
        }
        return ui::Ansi::DIM;
    }

    static std::string formatSemanticScore(double score) {
        return "[S:" + std::to_string(score).substr(0, 4) + "]";
    }

    FilePresentation describeFile(const RelationSummaryMap& relationSummaries,
                                  const std::string& file) const {
        auto presentation =
            describeFileForCli(file, relationHintForFile(relationSummaries, file), invocationCwd_);
        std::string extension =
            std::filesystem::path(presentation.displayPath).extension().string();
        if (!extension.empty() && extension.front() == '.') {
            extension.erase(extension.begin());
        }
        return FilePresentation{std::move(presentation.rawPath),
                                std::move(presentation.displayPath),
                                std::move(presentation.relationSummary),
                                std::move(presentation.graphExploreHint), std::move(extension)};
    }

    void addGraphFields(nlohmann::json& doc, const FilePresentation& file) const {
        if (!file.relationSummary.empty()) {
            doc["relation_summary"] = file.relationSummary;
        }
        if (!file.graphExploreHint.empty()) {
            doc["graph_explore_hint"] = file.graphExploreHint;
        }
    }

    void printPathResult(const FilePresentation& file,
                         std::optional<double> semanticScore = std::nullopt) const {
        if (semanticScore.has_value()) {
            std::cout << ui::colorize(formatSemanticScore(*semanticScore), ui::Ansi::CYAN) << " ";
        }
        std::cout << ui::colorize(file.displayPath, ui::Ansi::MAGENTA);
        if (!file.relationSummary.empty()) {
            std::cout << " " << ui::colorize("[rel: " + file.relationSummary + "]", ui::Ansi::DIM);
        }
        std::cout << std::endl;
        noteOutputResult(std::cout);
    }

    FileMatchAggregates
    collectDaemonFileAggregates(const std::vector<daemon::GrepMatch>& matches) const {
        FileMatchAggregates aggregates;
        std::map<std::string, bool> hasRegex;

        for (const auto& match : matches) {
            aggregates.files.insert(match.file);
            if (match.matchType == "semantic") {
                auto it = aggregates.semanticOnlyScores.find(match.file);
                if (it == aggregates.semanticOnlyScores.end() || match.confidence > it->second) {
                    aggregates.semanticOnlyScores[match.file] = match.confidence;
                }
                continue;
            }

            hasRegex[match.file] = true;
            aggregates.regexCounts[match.file]++;
            aggregates.semanticOnlyScores.erase(match.file);
        }

        for (auto it = aggregates.semanticOnlyScores.begin();
             it != aggregates.semanticOnlyScores.end();) {
            if (auto regexIt = hasRegex.find(it->first);
                regexIt != hasRegex.end() && regexIt->second) {
                it = aggregates.semanticOnlyScores.erase(it);
            } else {
                ++it;
            }
        }

        return aggregates;
    }

    void renderPathResults(const std::set<std::string>& files, const SemanticScoreMap& semOnlyConf,
                           const RelationSummaryMap& relationSummaries,
                           std::optional<uint64_t> filesSearched = std::nullopt) const {
        if (files.empty()) {
            std::cout << ui::colorize("(no results)", ui::Ansi::DIM) << std::endl;
            printNoResultsDiagnostics(filesSearched);
            return;
        }

        for (const auto& file : files) {
            const auto presentation = describeFile(relationSummaries, file);
            if (auto it = semOnlyConf.find(file); it != semOnlyConf.end()) {
                printPathResult(presentation, it->second);
            } else {
                printPathResult(presentation);
            }
        }
    }

    void renderCountResults(const std::map<std::string, size_t>& fileCounts,
                            const SemanticScoreMap& semanticOnly,
                            const RelationSummaryMap& relationSummaries,
                            std::optional<uint64_t> filesSearched = std::nullopt) const {
        if (fileCounts.empty() && semanticOnly.empty()) {
            std::cout << ui::colorize("(no results)", ui::Ansi::DIM) << std::endl;
            printNoResultsDiagnostics(filesSearched);
            return;
        }

        for (const auto& [file, count] : fileCounts) {
            const auto presentation = describeFile(relationSummaries, file);
            if (!noFilename_ && (showFilename_ || fileCounts.size() > 1)) {
                std::cout << ui::colorize(presentation.displayPath, ui::Ansi::MAGENTA) << ":";
            }
            std::cout << ui::colorize(std::to_string(count), ui::Ansi::GREEN) << std::endl;
            if (!presentation.relationSummary.empty()) {
                std::cout << ui::colorize("  rel: " + presentation.relationSummary, ui::Ansi::DIM)
                          << std::endl;
            }
        }

        if (semanticOnly.empty()) {
            return;
        }

        std::cout << ui::colorize("\nSemantic suggestions:", ui::Ansi::DIM) << std::endl;
        for (const auto& [file, score] : semanticOnly) {
            printPathResult(describeFile(relationSummaries, file), score);
        }
    }

    void printMatchFileHeader(const FilePresentation& file, std::string_view countInfo) const {
        std::cout << ui::colorize(file.displayPath, ui::Ansi::MAGENTA)
                  << ui::colorize(std::string(countInfo), ui::Ansi::DIM);
        if (!file.extension.empty()) {
            std::cout << ui::colorize(" [" + file.extension + "]", ui::Ansi::DIM);
        }
        if (!file.relationSummary.empty()) {
            std::cout << " " << ui::colorize("[rel: " + file.relationSummary + "]", ui::Ansi::DIM);
        }
        if (!file.graphExploreHint.empty()) {
            std::cout << " "
                      << ui::colorize("[hint: " + file.graphExploreHint + "]", ui::Ansi::DIM);
        }
        std::cout << std::endl;
    }

    void renderNoResults(std::optional<uint64_t> filesSearched = std::nullopt) const {
        std::cout << ui::colorize("(no results)", ui::Ansi::DIM) << std::endl;
        printNoResultsDiagnostics(filesSearched);
    }

    void renderGraphExploreTip() const {
        std::cout << "\n"
                  << ui::colorize(
                         "Tip: Explore relationships with `yams graph --explore <symbol-or-file>`",
                         ui::Ansi::DIM)
                  << std::endl;
    }

    void renderSummaryLine(const std::string& summary, bool showTip) const {
        std::cout << ui::colorize(summary, ui::Ansi::DIM) << std::endl;
        if (showTip) {
            renderGraphExploreTip();
        }
    }

    void renderRichFileMatches(const RichFileMatches& group) const {
        std::string countInfo = " (" + std::to_string(group.totalMatches) + " match" +
                                (group.totalMatches != 1 ? "es" : "");
        if (group.regexMatches > 0 && group.semanticMatches > 0) {
            countInfo += ": " + std::to_string(group.regexMatches) + " regex, " +
                         std::to_string(group.semanticMatches) + " semantic";
        }
        countInfo += ")";
        if (!noFilename_) {
            printMatchFileHeader(group.file, countInfo);
        }

        for (const auto& match : group.matches) {
            if (match.leadingGapSeparator) {
                std::cout << ui::colorize("  ...", ui::Ansi::DIM) << std::endl;
            }

            for (const auto& ctx : match.contextBefore) {
                std::cout << ui::colorize("     - ", ui::Ansi::DIM)
                          << ui::colorize(ctx, ui::Ansi::DIM) << std::endl;
            }

            std::cout << "  ";
            // Semantic hits have no line; never print a placeholder number.
            if (match.lineNumber > 0) {
                std::cout << ui::colorize(std::to_string(match.lineNumber) + ":", ui::Ansi::CYAN)
                          << " ";
            }
            if (!match.prefixText.empty()) {
                std::cout << ui::colorize(match.prefixText, match.prefixColor) << " ";
            }
            std::cout << match.lineText << std::endl;

            for (const auto& ctx : match.contextAfter) {
                std::cout << ui::colorize("     - ", ui::Ansi::DIM)
                          << ui::colorize(ctx, ui::Ansi::DIM) << std::endl;
            }
        }
        std::cout << std::endl;
    }

    std::vector<RichFileMatches>
    buildDaemonRichFileMatches(const std::vector<daemon::GrepMatch>& matches,
                               const RelationSummaryMap& relationSummaries) const {
        size_t semanticCount = 0;
        std::map<std::string, std::vector<const daemon::GrepMatch*>> fileGroups;

        for (const auto& match : matches) {
            fileGroups[match.file].push_back(&match);
            if (match.matchType == "semantic") {
                semanticCount++;
            }
        }

        std::vector<RichFileMatches> groups;
        groups.reserve(fileGroups.size());
        for (const auto& [filename, groupedMatches] : fileGroups) {
            RichFileMatches group;
            group.file = describeFile(relationSummaries, filename);
            group.totalMatches = groupedMatches.size();

            for (const auto* match : groupedMatches) {
                RichRenderedMatch rendered;
                rendered.lineNumber = match->lineNumber;
                rendered.lineText = formatSnippet(sanitizeForDisplay(match->line));
                for (const auto& ctx : match->contextBefore) {
                    rendered.contextBefore.push_back(formatSnippet(sanitizeForDisplay(ctx)));
                }
                for (const auto& ctx : match->contextAfter) {
                    rendered.contextAfter.push_back(formatSnippet(sanitizeForDisplay(ctx)));
                }

                if (match->matchType == "semantic") {
                    group.semanticMatches++;
                    rendered.prefixText = formatSemanticScore(match->confidence);
                    rendered.prefixColor = scoreColor(match->confidence);
                } else {
                    group.regexMatches++;
                    if (match->matchType == "hybrid") {
                        rendered.prefixText = "[H]";
                        rendered.prefixColor = ui::Ansi::YELLOW;
                    } else if (semanticCount > 0) {
                        rendered.prefixText = "[R]";
                        rendered.prefixColor = ui::Ansi::GREEN;
                    }
                }

                group.matches.push_back(std::move(rendered));
            }

            groups.push_back(std::move(group));
        }

        return groups;
    }

    void renderDaemonMinimalMatches(const std::vector<daemon::GrepMatch>& matches,
                                    const RelationSummaryMap& relationSummaries) const {
        for (const auto& match : matches) {
            for (const auto& ctx : match.contextBefore) {
                std::cout << ui::colorize("  ", ui::Ansi::DIM)
                          << formatSnippet(sanitizeForDisplay(ctx)) << std::endl;
            }
            const auto file = describeFile(relationSummaries, match.file);
            if (!noFilename_ && (showFilename_ || matches.size() > 1)) {
                std::cout << ui::colorize(file.displayPath, ui::Ansi::MAGENTA) << ":";
            }
            if (showLineNumbers_) {
                std::cout << ui::colorize(std::to_string(match.lineNumber), ui::Ansi::CYAN) << ":";
            }
            std::cout << formatSnippet(sanitizeForDisplay(match.line)) << std::endl;

            for (const auto& ctx : match.contextAfter) {
                std::cout << ui::colorize("  ", ui::Ansi::DIM)
                          << formatSnippet(sanitizeForDisplay(ctx)) << std::endl;
            }
        }
    }

    void renderDaemonRichMatches(const std::vector<daemon::GrepMatch>& matches,
                                 const RelationSummaryMap& relationSummaries,
                                 const std::map<std::string, std::string>& searchStats = {},
                                 uint64_t totalMatches = 0) const {
        const auto groups = buildDaemonRichFileMatches(matches, relationSummaries);

        size_t regexCount = 0;
        size_t semanticCount = 0;
        for (const auto& group : groups) {
            regexCount += group.regexMatches;
            semanticCount += group.semanticMatches;
            renderRichFileMatches(group);
        }

        std::string summary =
            std::to_string(matches.size()) + " match" + (matches.size() != 1 ? "es" : "") +
            " across " + std::to_string(groups.size()) + " file" + (groups.size() != 1 ? "s" : "");
        if (regexCount > 0 && semanticCount > 0) {
            summary += " (" + std::to_string(regexCount) + " regex, " +
                       std::to_string(semanticCount) + " semantic)";
        }
        // The daemon returns at most result_window_limit match lines in total,
        // after the per-file -m cap; say so when it cut the output.
        std::size_t windowTruncated = 0;
        if (auto it = searchStats.find("result_window_truncated"); it != searchStats.end()) {
            try {
                windowTruncated = std::stoull(it->second);
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        if (windowTruncated > 0) {
            summary +=
                "; showing the first " + std::to_string(matches.size()) + " of " +
                std::to_string(std::max<uint64_t>(totalMatches, matches.size() + windowTruncated)) +
                " (use -l to list every matching file)";
        } else {
            // Every record is present, so a file with -m records hit the cap. Several
            // matches on one line count once here, so this can miss a cap, never invent one.
            const auto capped = static_cast<std::size_t>(
                std::count_if(groups.begin(), groups.end(), [this](const RichFileMatches& g) {
                    return maxCount_ > 0 && g.regexMatches >= maxCount_;
                }));
            if (capped > 0) {
                summary += "; " + std::to_string(capped) + " file" + (capped != 1 ? "s" : "") +
                           " stopped at " + std::to_string(maxCount_) +
                           " matches per file (raise with -m)";
            }
        }
        renderSummaryLine(summary, !matches.empty());
    }

    std::string formatSnippet(std::string_view snippet) const {
        if (auto formatted = yams::cli::ui::format_text_snippet(snippet, 240)) {
            return *formatted;
        }
        return "[binary] no text preview";
    }

    // Helper function to parse comma-separated strings into vector
    std::vector<std::string> parseCommaSeparated(const std::string& input) const {
        std::vector<std::string> result;
        if (input.empty())
            return result;

        std::stringstream ss(input);
        std::string item;
        while (std::getline(ss, item, ',')) {
            yams::config::trim(item);
            if (!item.empty()) {
                result.push_back(item);
            }
        }
        return result;
    }

    std::vector<std::string> languageExtensions() const {
        auto lang = language_;
        std::transform(lang.begin(), lang.end(), lang.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (lang.empty()) {
            return {};
        }
        if (lang == "cpp" || lang == "c++" || lang == "cxx") {
            return {".cpp", ".cc", ".cxx", ".h", ".hh", ".hpp", ".hxx"};
        }
        return {};
    }

    std::vector<std::string> languageIncludePatterns() const {
        std::vector<std::string> patterns;
        for (const auto& ext : languageExtensions()) {
            patterns.push_back(std::string("**/*") + ext);
        }
        return patterns;
    }

    std::vector<std::string> explicitIncludePatterns() const {
        auto patterns = parseCommaSeparated(includePatterns_);
        patterns.insert(patterns.end(), globPatterns_.begin(), globPatterns_.end());
        return patterns;
    }

    bool pathMatchesLiveFilters(const std::filesystem::path& path) const {
        if (!paths_.empty()) {
            const auto normCandidate = path.lexically_normal().generic_string();
            bool matchedExplicit = false;
            for (const auto& rawTarget : paths_) {
                std::filesystem::path targetPath(rawTarget);
                if (!targetPath.is_absolute()) {
                    targetPath = (invocationCwd_ / targetPath).lexically_normal();
                } else {
                    targetPath = targetPath.lexically_normal();
                }
                const auto targetStr = targetPath.generic_string();
                if (normCandidate == targetStr ||
                    (normCandidate.size() > targetStr.size() &&
                     normCandidate.compare(0, targetStr.size(), targetStr) == 0 &&
                     (targetStr.back() == '/' || normCandidate[targetStr.size()] == '/'))) {
                    matchedExplicit = true;
                    break;
                }
            }
            if (!matchedExplicit) {
                return false;
            }
        }
        if (!extension_.empty()) {
            std::string ext = extension_;
            if (ext.front() != '.') {
                ext.insert(ext.begin(), '.');
            }
            if (path.extension() != ext) {
                return false;
            }
        }
        auto langExts = languageExtensions();
        if (!langExts.empty()) {
            const auto pathExt = path.extension().string();
            if (std::find(langExts.begin(), langExts.end(), pathExt) == langExts.end()) {
                return false;
            }
        }
        auto includePatterns = explicitIncludePatterns();
        if (!includePatterns.empty()) {
            const auto genericPath = path.lexically_normal().generic_string();
            const auto filename = path.filename().generic_string();
            bool matched = false;
            for (const auto& pattern : includePatterns) {
                const bool pathMatch = yams::app::services::utils::matchGlob(genericPath, pattern);
                const bool fileMatch = yams::app::services::utils::matchGlob(filename, pattern);
                const bool suffixMatch =
                    !pattern.empty() && pattern.front() != '*' &&
                    !std::filesystem::path(pattern).is_absolute() &&
                    yams::app::services::utils::matchGlob(genericPath, "*" + pattern);
                if (pathMatch || fileMatch || suffixMatch) {
                    matched = true;
                    break;
                }
            }
            if (!matched) {
                return false;
            }
        }
        return true;
    }

    bool isSimpleExactPattern() const {
        if (pattern_.empty()) {
            return false;
        }
        return std::all_of(pattern_.begin(), pattern_.end(), [](unsigned char c) {
            return std::isalnum(c) || c == '_' || c == ':' || c == '~';
        });
    }

    std::filesystem::path resolvedCwdScopeRoot() const {
        std::error_code ec;
        std::filesystem::path root =
            cwdOverride_.empty() ? invocationCwd_ : std::filesystem::path{cwdOverride_};
        if (!root.is_absolute()) {
            root = invocationCwd_ / root;
        }
        auto resolved = std::filesystem::weakly_canonical(root, ec);
        return ec ? root : resolved;
    }

    std::filesystem::path liveFallbackRoot() const {
        if (!cwdOverride_.empty() || scopeToCwd_) {
            return resolvedCwdScopeRoot();
        }
        if (!paths_.empty() && paths_.size() == 1 &&
            std::filesystem::is_directory(paths_.front())) {
            std::filesystem::path root{paths_.front()};
            if (!root.is_absolute()) {
                root = invocationCwd_ / root;
            }
            std::error_code ec;
            auto resolved = std::filesystem::weakly_canonical(root, ec);
            return ec ? root : resolved;
        }
        return invocationCwd_.empty() ? std::filesystem::path{"."} : invocationCwd_;
    }

    bool lineMatchesLivePattern(const std::string& line,
                                const std::optional<std::regex>& regex) const {
        if (literalText_ || isSimpleExactPattern()) {
            auto haystack = line;
            auto needle = pattern_;
            if (ignoreCase_) {
                std::transform(haystack.begin(), haystack.end(), haystack.begin(),
                               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
                std::transform(needle.begin(), needle.end(), needle.begin(),
                               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            }
            auto pos = haystack.find(needle);
            if (pos == std::string::npos) {
                return invertMatch_;
            }
            if (wholeWord_) {
                auto isWord = [](char c) {
                    auto u = static_cast<unsigned char>(c);
                    return std::isalnum(u) || c == '_';
                };
                const bool leftOk = pos == 0 || !isWord(haystack[pos - 1]);
                const auto end = pos + needle.size();
                const bool rightOk = end >= haystack.size() || !isWord(haystack[end]);
                return invertMatch_ ? !(leftOk && rightOk) : (leftOk && rightOk);
            }
            return !invertMatch_;
        }
        if (!regex.has_value()) {
            return false;
        }
        const bool matched = std::regex_search(line, *regex);
        return invertMatch_ ? !matched : matched;
    }

    std::optional<yams::daemon::GrepResponse>
    buildLiveFallbackResponse(const yams::daemon::GrepResponse& indexedResp) const {
        if (!indexedResp.matches.empty() || filesWithoutMatch_) {
            return std::nullopt;
        }
        if (!liveFallback_ && !staleIndex_) {
            return std::nullopt;
        }

        const auto root = liveFallbackRoot();
        std::error_code ec;
        if (!std::filesystem::exists(root, ec)) {
            return std::nullopt;
        }

        std::optional<std::regex> regex;
        if (!literalText_) {
            auto flags = std::regex::ECMAScript;
            if (ignoreCase_) {
                flags |= std::regex::icase;
            }
            try {
                regex.emplace(pattern_, flags);
            } catch (...) {
                return std::nullopt;
            }
        }

        yams::daemon::GrepResponse live;
        live.queryInfo = "live-working-tree-fallback";
        live.filesSearched = 0;
        constexpr std::size_t kMaxFiles = 50000;
        constexpr std::size_t kMaxMatches = 200;
        const auto gitignorePatterns = yams::common::loadGitignorePatterns(root);
        const auto isIgnored = [&](const std::filesystem::path& path) {
            const auto relative = path.lexically_relative(root);
            return !relative.empty() &&
                   yams::common::matchesGitignore(relative.generic_string(), gitignorePatterns);
        };

        auto scanFile = [&](const std::filesystem::path& file) {
            if (live.matches.size() >= kMaxMatches || isIgnored(file) ||
                !pathMatchesLiveFilters(file)) {
                return;
            }
            std::ifstream in(file);
            if (!in) {
                return;
            }
            ++live.filesSearched;
            std::string line;
            std::size_t lineNo = 0;
            bool fileHadMatch = false;
            std::size_t fileMatches = 0;
            while (std::getline(in, line)) {
                ++lineNo;
                if (!lineMatchesLivePattern(line, regex)) {
                    continue;
                }
                yams::daemon::GrepMatch match;
                match.file = file.lexically_normal().generic_string();
                match.lineNumber = lineNo;
                match.line = line;
                match.matchType = "live";
                match.confidence = 1.0;
                live.matches.push_back(std::move(match));
                fileHadMatch = true;
                ++fileMatches;
                if (live.matches.size() >= kMaxMatches ||
                    (maxCount_ > 0 && fileMatches >= maxCount_) || pathsOnly_ || filesOnly_) {
                    break;
                }
            }
            if (fileHadMatch) {
                live.filesWith.push_back(file.lexically_normal().generic_string());
            }
        };

        if (std::filesystem::is_regular_file(root, ec)) {
            scanFile(root);
        } else {
            std::size_t filesSeen = 0;
            for (std::filesystem::recursive_directory_iterator
                     it(root, std::filesystem::directory_options::skip_permission_denied, ec),
                 end;
                 it != end && !ec && filesSeen < kMaxFiles && live.matches.size() < kMaxMatches;
                 it.increment(ec)) {
                if (it->is_directory(ec)) {
                    const auto name = it->path().filename().string();
                    if (isIgnored(it->path()) || name == ".git" || name == "build" ||
                        name == "node_modules" || name == ".cache") {
                        it.disable_recursion_pending();
                    }
                    continue;
                }
                if (!it->is_regular_file(ec)) {
                    continue;
                }
                if (!pathMatchesLiveFilters(it->path())) {
                    continue;
                }
                ++filesSeen;
                scanFile(it->path());
            }
        }

        if (live.matches.empty()) {
            return std::nullopt;
        }
        live.totalMatches = live.matches.size();
        live.regexMatches = live.matches.size();
        if (pathsOnly_ || filesOnly_) {
            std::set<std::string> unique;
            for (const auto& match : live.matches) {
                unique.insert(match.file);
            }
            live.pathsOnly.assign(unique.begin(), unique.end());
        }
        return live;
    }
};

// Factory function
std::unique_ptr<ICommand> createGrepCommand() {
    return std::make_unique<GrepCommand>();
}

} // namespace yams::cli
