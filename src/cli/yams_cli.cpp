#include <spdlog/spdlog.h>
#include <array>
#include <future>
#include <iostream>
#include <map>
#include <set>
#include <yams/api/content_store_builder.h>
#include <yams/cli/cli_perf_trace.h>
#include <yams/cli/command_catalog.h>
#include <yams/cli/command_registry.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/env_utils.h>
#include <yams/cli/plugin_util.h>
#include <yams/cli/result_helpers.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/config_migration.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/resource/abi_model_provider_adapter.h>
#include <yams/daemon/resource/abi_plugin_loader.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/plugins/model_provider_v1.h>
#include <yams/storage/storage_runtime_resolver.h>
#include <yams/vector/dim_resolver.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/embedding_service.h>
#include <yams/vector/vector_database.h>
#include <yams/version.hpp>
// Error hints for actionable error messages
#include <yams/cli/error_hints.h>
// Generated version header (builddir/version_generated.h via generated_inc)
#if __has_include(<version_generated.h>)
#include <version_generated.h>
#endif

namespace fs = std::filesystem;

#ifdef __linux__
#include <unistd.h>
#include <linux/limits.h>
#elif defined(__APPLE__)
#include <mach-o/dyld.h>
#endif
#if defined(YAMS_EMBEDDED_VERBOSE_HELP)
#if defined(__has_include)
#if __has_include(<generated/cli_help.hpp>) && \
        __has_include(<generated/cli_help_init.hpp>) && \
        __has_include(<generated/cli_help_add.hpp>) && \
        __has_include(<generated/cli_help_get.hpp>) && \
        __has_include(<generated/cli_help_delete.hpp>) && \
        __has_include(<generated/cli_help_list.hpp>) && \
        __has_include(<generated/cli_help_search.hpp>) && \
        __has_include(<generated/cli_help_config.hpp>) && \
        __has_include(<generated/cli_help_auth.hpp>) && \
        __has_include(<generated/cli_help_stats.hpp>) && \
        __has_include(<generated/cli_help_serve.hpp>)
#define YAMS_HAVE_GENERATED_CLI_HELP 1
#include <generated/cli_help.hpp>
#include <generated/cli_help_add.hpp>
#include <generated/cli_help_auth.hpp>
#include <generated/cli_help_config.hpp>
#include <generated/cli_help_delete.hpp>
#include <generated/cli_help_get.hpp>
#include <generated/cli_help_init.hpp>
#include <generated/cli_help_list.hpp>
#include <generated/cli_help_search.hpp>
#include <generated/cli_help_serve.hpp>
#include <generated/cli_help_stats.hpp>
#else
// Generated CLI help was requested but headers are not available.
// Disable embedded help to fall back to runtime message paths.
#undef YAMS_EMBEDDED_VERBOSE_HELP
#endif
#else
// Compiler does not support __has_include; disable embedded help fallback.
#undef YAMS_EMBEDDED_VERBOSE_HELP
#endif
#endif
#include <algorithm>
#ifdef NDEBUG
#include <spdlog/sinks/null_sink.h>
#endif
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>
// Async runner for deferred command execution
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>

namespace yams::cli {
// NOTE: KG store is now managed as an instance member on YamsCLI (kgStore_)

namespace {

std::size_t editDistance(std::string_view a, std::string_view b) {
    std::vector<std::size_t> row(b.size() + 1);
    for (std::size_t j = 0; j <= b.size(); ++j)
        row[j] = j;
    for (std::size_t i = 1; i <= a.size(); ++i) {
        std::size_t diag = row[0];
        row[0] = i;
        for (std::size_t j = 1; j <= b.size(); ++j) {
            const std::size_t up = row[j];
            row[j] = std::min({row[j] + 1, row[j - 1] + 1, diag + (a[i - 1] == b[j - 1] ? 0 : 1)});
            diag = up;
        }
    }
    return row[b.size()];
}

void clearCallbacks(CLI::App& app) {
    app.preparse_callback(std::function<void(std::size_t)>{});
    app.parse_complete_callback(std::function<void()>{});
    app.final_callback(std::function<void()>{});
    for (auto* sub : app.get_subcommands([](const CLI::App*) { return true; })) {
        if (sub != nullptr)
            clearCallbacks(*sub);
    }
}

class YamsCliFormatter final : public CLI::Formatter {
public:
    std::string make_usage(const CLI::App* app, std::string name) const override {
        std::string out = CLI::Formatter::make_usage(app, name);
        const std::string prefix = get_label("Usage") + ":";
        if (!name.empty() && out.find(prefix) == std::string::npos) {
            const auto firstNonNl = out.find_first_not_of('\n');
            if (firstNonNl != std::string::npos) {
                out.insert(firstNonNl, prefix + " ");
            }
        }
        return out;
    }
};

} // namespace

std::string YamsCLI::closestCommandName(std::string_view typed) {
    std::vector<std::string> names = topLevelCommandNames();
    for (const char* alias : {"rm", "ls", "stats", "plugins"})
        names.emplace_back(alias);
    std::string best;
    std::size_t bestDistance = std::string::npos;
    for (const auto& name : names) {
        const auto d = editDistance(typed, name);
        if (d < bestDistance) {
            bestDistance = d;
            best = name;
        }
    }
    // Suggest only near misses: one edit for short names, two otherwise.
    const std::size_t limit = typed.size() <= 4 ? 1 : 2;
    return bestDistance <= limit ? best : std::string{};
}

std::vector<std::string> YamsCLI::unrecognizedArguments(const RunParsePlan& plan,
                                                        std::string_view subcmd) const {
    YamsCLI probe(executor_);
    probe.skipGlobalTeardown_ = true;
    // The probe collects what no command recognises instead of throwing, so the caller can
    // name the argument and suggest a command. Set before the commands are created: they
    // inherit it.
    probe.app_->allow_extras();
    probe.registerCommandsForRun(subcmd);
    clearCallbacks(*probe.app_);
    try {
        probe.parseRunPlan(plan);
    } catch (const CLI::ParseError&) {
        return {}; // the real parse reports it
    }
    return probe.app_->remaining(true);
}

int YamsCLI::reportUnrecognizedArguments(const std::vector<std::string>& extra,
                                         std::string_view subcmd) const {
    // A bare word where a command was expected (global options first,
    // e.g. `yams --data-dir X serch`) is an unknown command.
    if (subcmd.empty() && !extra.front().empty() && extra.front()[0] != '-') {
        std::cerr << "error: unknown command '" << extra.front() << "'\n";
        if (const auto suggestion = closestCommandName(extra.front()); !suggestion.empty()) {
            std::cerr << "hint: did you mean `yams " << suggestion << "`?\n";
        } else {
            std::cerr << "hint: run `yams --help` to list commands\n";
        }
        return 2;
    }
    std::cerr << "error: unknown option '" << extra.front() << "'\n"
              << "hint: run `yams " << (subcmd.empty() ? "" : std::string(subcmd) + " ")
              << "--help` for the accepted options\n";
    return 2;
}

void YamsCLI::setPendingCommand(ICommand* cmd) {
    pendingCommand_ = cmd;
}

std::filesystem::path YamsCLI::resolveConfiguredDaemonSocketPath() {
    return yams::daemon::DaemonClient::resolveSocketPathConfigFirst();
}

std::filesystem::path YamsCLI::resolveConfiguredDaemonPidFilePath() {
    auto pidPath = yams::config::resolve_pid_file_from_config();
    if (!pidPath.empty()) {
        return pidPath;
    }
    return yams::config::resolve_daemon_pid_file_path();
}

YamsCLI::YamsCLI(boost::asio::any_io_executor executor) : executor_(std::move(executor)) {
    // Set a conservative default; finalized after parsing flags in run()
    spdlog::set_level(spdlog::level::warn);

    // Fall back to GlobalIOContext if no executor provided (for backwards compatibility)
    if (!executor_) {
        executor_ = yams::daemon::GlobalIOContext::instance().get_io_context().get_executor();
    }

    app_ = std::make_unique<CLI::App>("YAMS", "yams");
    app_->formatter(std::make_shared<YamsCliFormatter>());
    // Fallthrough lets global options follow a subcommand (`yams get X --json`).
    app_->fallthrough();
    // A later token that happens to name a command is an argument to the selected
    // command, not a second top-level invocation (`yams grep completion`).
    app_->require_subcommand(0, 1);
    // Prefer generated effective version if present; otherwise fallback to existing macros.
#if __has_include(<version_generated.h>)
    {
        yams::VersionInfo ver{};
        std::string long_version = std::string(ver.effective_version);
        // Show commit hash if available (for dev builds)
        std::string commit = ver.git_commit ? std::string(ver.git_commit) : "";
        if (!commit.empty()) {
            long_version += " (commit: " + commit + ")";
        } else if (std::string(ver.git_describe).size()) {
            // Fallback to git describe if commit not available
            long_version += " (" + std::string(ver.git_describe) + ")";
        }
        long_version += " built:" + std::string(ver.build_timestamp);
        app_->set_version_flag("--version", long_version);
    }
#elif defined(YAMS_VERSION_LONG_STRING)
    app_->set_version_flag("--version", YAMS_VERSION_LONG_STRING);
#else
    app_->set_version_flag("--version", YAMS_VERSION_STRING);
#endif

    // Global options use the shared runtime-path snapshot. If aliases conflict, keep a harmless
    // display default here; applyParsedDataDirPrecedence() reports the conflict after CLI parsing,
    // when an explicit --data-dir can safely disambiguate it.
    const auto runtimePaths = yams::config::resolve_runtime_paths();

    // We intentionally do not bind envname() here so the typed resolver can enforce precedence.
    storageOpt_ = app_->add_option("--data-dir,--storage", dataPath_, "Data directory for storage");
    if (runtimePaths) {
        storageOpt_->default_val(runtimePaths.value().dataDir.value.string());
    }

    app_->add_flag("-v,--verbose", verbose_, "Enable verbose output");
    app_->add_flag("--json", jsonOutput_, "Output in JSON format");

    const auto values = yams::config::parse_simple_toml(getConfigPath());
    if (auto it = values.find("cli.budget_chars"); it != values.end()) {
        std::size_t value = 0;
        const auto [end, error] =
            std::from_chars(it->second.data(), it->second.data() + it->second.size(), value);
        if (error == std::errc{} && end == it->second.data() + it->second.size())
            retrievalOutputConfig_.budgetChars = value;
    }
    // Explicit CLI values override this constructor default; env overrides typed TOML defaults.
    if (const auto env = yams::config::getenv_copy("YAMS_BUDGET_CHARS"); !env.empty()) {
        std::size_t value = 0;
        const auto [end, error] = std::from_chars(env.data(), env.data() + env.size(), value);
        if (error == std::errc{} && end == env.data() + env.size())
            retrievalOutputConfig_.budgetChars = value;
    }
    if (auto it = values.find("search.exclude_paths"); it != values.end()) {
        retrievalOutputConfig_.excludePaths.clear();
        for (const auto& path : yams::config::parse_path_list(it->second))
            retrievalOutputConfig_.excludePaths.push_back(path.generic_string());
    }
    for (auto& path : retrievalOutputConfig_.excludePaths)
        path = yams::config::expand_tilde(path).generic_string();
    registerReadOptions(*app_);
}

void YamsCLI::registerReadOptions(CLI::App& command) {
    command
        .add_option("--budget-chars", retrievalOutputConfig_.budgetChars,
                    "Bound read-command stdout in bytes at line boundaries (0: unlimited; "
                    "env: YAMS_BUDGET_CHARS; config: cli.budget_chars); appends an explicit "
                    "truncation marker")
        ->check(CLI::NonNegativeNumber);
    command.add_flag("--quiet", quiet_, "Suppress retrieval hints and tips");
}

YamsCLI::~YamsCLI() {
    if (!yams::config::getenv_copy("YAMS_TRACE_CLI_LIFETIME").empty()) {
        std::fprintf(stderr,
                     "[YamsCLI::~YamsCLI] appContext=%ld contentStore=%ld connectionPool=%ld "
                     "database=%ld metadataRepo=%ld kgStore=%ld vectorDatabase=%ld\n",
                     appContext_ ? appContext_.use_count() : 0L,
                     contentStore_ ? contentStore_.use_count() : 0L,
                     connectionPool_ ? connectionPool_.use_count() : 0L,
                     database_ ? database_.use_count() : 0L,
                     metadataRepo_ ? metadataRepo_.use_count() : 0L,
                     kgStore_ ? kgStore_.use_count() : 0L,
                     vectorDatabase_ ? vectorDatabase_.use_count() : 0L);
        std::fflush(stderr);
    }
    commands_.clear();
    app_.reset();

    {
        std::lock_guard<std::mutex> lock(appContextMutex_);
        appContext_.reset();
    }

    contentStore_.reset();
    embeddingGenerator_.reset();
    localModelProvider_.reset();
    if (vectorDatabase_) {
        try {
            vectorDatabase_->close();
        } catch (...) {
            spdlog::debug("Vector database close failed during CLI teardown");
        }
        vectorDatabase_.reset();
    }
    kgStore_.reset();
    metadataRepo_.reset();

    if (connectionPool_) {
        try {
            connectionPool_->shutdown();
        } catch (...) {
            spdlog::debug("Connection pool shutdown failed during CLI teardown");
        }
        connectionPool_.reset();
    }

    if (database_) {
        try {
            database_->close();
        } catch (...) {
            spdlog::debug("Metadata database close failed during CLI teardown");
        }
        database_.reset();
    }
    if (!skipGlobalTeardown_) {
        yams::cli::shutdown_cli_daemon_client_pool();
        // In one-shot CLI invocations the process exits immediately after ~YamsCLI() and
        // GlobalIOContext's destructor tears down its threads once. Only restart the global
        // IO context for multi-instance in-process callers (such as Catch2 suites).
        if (!yams::cli::cli_one_shot_enabled()) {
            (void)yams::daemon::GlobalIOContext::safe_restart();
        }
    }
}

bool YamsCLI::hasExplicitDataDir() const {
    return storageOpt_ && storageOpt_->count() > 0;
}

void YamsCLI::registerCommandsForRun(std::string_view subcmd) {
    const auto t0 = std::chrono::steady_clock::now();
    bool fastPathRegistered = false;
    const auto oneShot = yams::config::getenv_copy("YAMS_CLI_ONE_SHOT");
    if (envValueTruthy(oneShot.c_str()) && !subcmd.empty()) {
        fastPathRegistered = registerBuiltinCommandsFor(subcmd);
    }
    if (!fastPathRegistered) {
        registerBuiltinCommands();
    }
    cli_perf_trace("cli.register_commands",
                   std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - t0),
                   fastPathRegistered ? "minimal" : "full");
}

YamsCLI::RunParsePlan
YamsCLI::buildRunParsePlan(int argc, char* argv[],
                           const std::vector<std::string>& topLevelCommands) const {
    const auto argCount = static_cast<std::size_t>(argc);
    auto isFlag = [](const char* s) -> bool { return s && s[0] == '-'; };
    auto hasArg = [&](std::string_view needle) {
        for (int i = 1; i < argc; ++i) {
            if (argv[i] == nullptr)
                continue;
            if (needle == argv[i])
                return true;
        }
        return false;
    };

    RunParsePlan plan;
    plan.argc = argc;
    static std::string repairStr = std::string("repair");
    static std::string doctorStr = std::string("doctor");
    static std::string pruneStr = std::string("prune");
    static std::string mimeFlag = std::string("--mime");
    static std::string queryFlag = std::string("--query");
    static std::string statusStr = std::string("status");

    int daemonCmdIndex = -1;
    bool injectDaemonStatus = false;
    {
        auto isGlobalValueFlag = [](std::string_view tok) {
            return tok == "--data-dir" || tok == "--storage" || tok == "--config" ||
                   tok == "--log-level" || tok == "--socket";
        };
        for (int i = 1; i < argc; ++i) {
            if (argv[i] == nullptr)
                continue;
            const std::string_view tok(argv[i]);
            if (isGlobalValueFlag(tok)) {
                ++i;
                continue;
            }
            if (isFlag(argv[i]))
                continue;
            if (tok == "daemon") {
                daemonCmdIndex = i;
            }
            break;
        }
        if (daemonCmdIndex > 0) {
            static const std::array<std::string_view, 8> kDaemonSubcmds = {
                "start", "stop", "status", "restart", "doctor", "log", "install", "uninstall"};
            bool hasSubOrHelp = false;
            for (int i = daemonCmdIndex + 1; i < argc; ++i) {
                if (argv[i] == nullptr)
                    continue;
                const std::string_view tok(argv[i]);
                if (tok == "-h" || tok == "--help") {
                    hasSubOrHelp = true;
                    break;
                }
                if (std::find(kDaemonSubcmds.begin(), kDaemonSubcmds.end(), tok) !=
                    kDaemonSubcmds.end()) {
                    hasSubOrHelp = true;
                    break;
                }
            }
            if (!hasSubOrHelp) {
                injectDaemonStatus = true;
            }
        }
    }

    bool needsSearchQueryRewrite = false;
    int searchQueryIndex = -1;

    if (argc > 2 && argv[1] && std::string_view(argv[1]) == "search" && !hasArg("-q") &&
        !hasArg("--query") && !hasArg("--stdin") && !hasArg("--query-file")) {
        auto searchFlagTakesValue = [](std::string_view tok) {
            if (tok.find('=') != std::string_view::npos)
                return false;
            static const std::array<std::string_view, 36> kValueFlags = {"-l",
                                                                         "--limit",
                                                                         "-t",
                                                                         "--type",
                                                                         "--similarity",
                                                                         "--path",
                                                                         "--include",
                                                                         "--collection",
                                                                         "--session",
                                                                         "--tags",
                                                                         "--tag",
                                                                         "--ext",
                                                                         "--extension",
                                                                         "--mime",
                                                                         "--mime-type",
                                                                         "--file-type",
                                                                         "--format",
                                                                         "--versions",
                                                                         "--versions-topk",
                                                                         "--versions-sort",
                                                                         "--worktree",
                                                                         "--hash",
                                                                         "--data-dir",
                                                                         "--storage",
                                                                         "--config",
                                                                         "--log-level",
                                                                         "--budget-chars",
                                                                         "-A",
                                                                         "-B",
                                                                         "-C",
                                                                         "--after",
                                                                         "--before",
                                                                         "--context",
                                                                         "--header-timeout",
                                                                         "--body-timeout",
                                                                         "--chunk-size"};
            if (tok.starts_with("--created-") || tok.starts_with("--modified-") ||
                tok.starts_with("--indexed-")) {
                return true;
            }
            return std::find(kValueFlags.begin(), kValueFlags.end(), tok) != kValueFlags.end();
        };
        for (int i = 2; i < argc; ++i) {
            if (argv[i] == nullptr)
                continue;
            const std::string_view token = argv[i];
            if (token == "--") {
                break;
            }
            if (isFlag(argv[i])) {
                if (searchFlagTakesValue(token)) {
                    ++i;
                }
                continue;
            }
            auto it =
                std::find(topLevelCommands.begin(), topLevelCommands.end(), std::string(token));
            if (it != topLevelCommands.end()) {
                needsSearchQueryRewrite = true;
                searchQueryIndex = i;
            }
            break;
        }
    }

    static const std::array<std::string_view, 15> kRepairAliases = {
        "orphans", "mime", "chunks", "embeddings", "fts5",     "optimize", "downloads", "path-tree",
        "refs",    "ref",  "stuck",  "graph",      "topology", "dedupe",   "all"};
    auto isRepairAlias = [](std::string_view tok) {
        for (auto alias : kRepairAliases)
            if (tok == alias)
                return true;
        return false;
    };

    if (argc > 1 && argv[1] && std::string_view(argv[1]) == "prune") {
        plan.argv.reserve(argCount + 1);
        plan.argv.push_back(argv[0]);
        plan.argv.push_back(const_cast<char*>(doctorStr.c_str()));
        plan.argv.push_back(const_cast<char*>(pruneStr.c_str()));
        for (int i = 2; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = static_cast<int>(plan.argv.size() - 1);
        plan.perfLabel = "prune_alias_rewrite";
    } else if (argc > 1 && std::string(argv[1]) == "repair-mime") {
        plan.argv.reserve(argCount + 1);
        plan.argv.push_back(argv[0]);
        plan.argv.push_back(const_cast<char*>(repairStr.c_str()));
        plan.argv.push_back(const_cast<char*>(mimeFlag.c_str()));
        for (int i = 2; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = static_cast<int>(plan.argv.size() - 1);
        plan.perfLabel = "alias_rewrite";
    } else if (argc > 2 && argv[1] && argv[2] && std::string_view(argv[1]) == "repair" &&
               !isFlag(argv[2]) && isRepairAlias(argv[2])) {
        static std::vector<std::string> repairAliasFlagStorage;
        repairAliasFlagStorage.emplace_back(std::string("--") + argv[2]);
        plan.argv.reserve(argCount + 1);
        plan.argv.push_back(argv[0]);
        plan.argv.push_back(const_cast<char*>(repairStr.c_str()));
        plan.argv.push_back(const_cast<char*>(repairAliasFlagStorage.back().c_str()));
        for (int i = 3; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = static_cast<int>(plan.argv.size() - 1);
        plan.perfLabel = "alias_rewrite";
    } else if (injectDaemonStatus && daemonCmdIndex > 0) {
        plan.argv.reserve(argCount + 2);
        for (int i = 0; i <= daemonCmdIndex; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(const_cast<char*>(statusStr.c_str()));
        for (int i = daemonCmdIndex + 1; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = static_cast<int>(plan.argv.size() - 1);
        plan.perfLabel = "daemon_status_injected";
    } else if (needsSearchQueryRewrite && searchQueryIndex > 0) {
        plan.argv.reserve(argCount + 2);
        for (int i = 0; i < searchQueryIndex; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(const_cast<char*>(queryFlag.c_str()));
        for (int i = searchQueryIndex; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = static_cast<int>(plan.argv.size() - 1);
        plan.perfLabel = "search_query_rewrite";
    } else {
        plan.argv.reserve(argCount + 1);
        for (int i = 0; i < argc; ++i)
            plan.argv.push_back(argv[i]);
        plan.argv.push_back(nullptr);
        plan.argc = argc;
        plan.perfLabel.clear();
    }

    return plan;
}

void YamsCLI::parseRunPlan(const RunParsePlan& plan) {
    const auto t0 = std::chrono::steady_clock::now();
    std::vector<std::string> ownedArgs;
    ownedArgs.reserve(static_cast<std::size_t>(plan.argc));
    for (int i = 0; i < plan.argc; ++i) {
        ownedArgs.emplace_back(plan.argv[i] ? plan.argv[i] : "");
    }

    std::vector<char*> mutableArgv;
    mutableArgv.reserve(ownedArgs.size() + 1);
    for (auto& arg : ownedArgs) {
        mutableArgv.push_back(arg.data());
    }
    mutableArgv.push_back(nullptr);

    app_->parse(plan.argc, mutableArgv.data());
    cli_perf_trace("cli.parse",
                   std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - t0),
                   plan.perfLabel.empty() ? std::string_view{} : std::string_view{plan.perfLabel});
}

void YamsCLI::applyParsedLogLevel() {
    auto parseLevel = [](const std::string& s) -> std::optional<spdlog::level::level_enum> {
        std::string v;
        v.reserve(s.size());
        for (char c : s)
            v.push_back(static_cast<char>(std::tolower(c)));
        if (v == "trace")
            return spdlog::level::trace;
        if (v == "debug")
            return spdlog::level::debug;
        if (v == "info")
            return spdlog::level::info;
        if (v == "warn" || v == "warning")
            return spdlog::level::warn;
        if (v == "error" || v == "err")
            return spdlog::level::err;
        if (v == "critical" || v == "crit")
            return spdlog::level::critical;
        if (v == "off" || v == "none" || v == "silent")
            return spdlog::level::off;
        return std::nullopt;
    };

    if (const auto envLvl = yams::config::getenv_copy("YAMS_LOG_LEVEL"); !envLvl.empty()) {
        if (auto lvl = parseLevel(envLvl)) {
            spdlog::set_level(*lvl);
        }
    } else if (verbose_) {
        spdlog::set_level(spdlog::level::debug);
    } else {
#ifdef NDEBUG
        auto null_sink = std::make_shared<spdlog::sinks::null_sink_mt>();
        auto null_logger = std::make_shared<spdlog::logger>("yams-cli-null", null_sink);
        spdlog::set_default_logger(null_logger);
        spdlog::set_level(spdlog::level::off);
#else
        spdlog::set_level(spdlog::level::warn);
#endif
    }
}

void YamsCLI::applyParsedDataDirPrecedence() {
    CliPerfTraceScope perfScope("cli.data_dir_resolve");
    yams::config::RuntimePathOverrides overrides;
    if (storageOpt_ && storageOpt_->count() > 0) {
        overrides.dataDir = dataPath_;
    }

    auto runtimePaths = yams::config::resolve_runtime_paths(overrides);
    if (!runtimePaths) {
        throw std::invalid_argument(runtimePaths.error().message);
    }
    dataPath_ = runtimePaths.value().dataDir.value;
    for (const auto& diagnostic : runtimePaths.value().diagnostics) {
        std::cerr << "Warning: " << diagnostic << '\n';
    }
}

void YamsCLI::runConfigMigrationPreflight(std::string_view subcmd, bool suppressStdout) {
    if (subcmd == "completion") {
        return;
    }
    CliPerfTraceScope perfScope("cli.config_migration_preflight");
    checkConfigMigration(suppressStdout);
}

int YamsCLI::runPendingCommand() {
    if (!pendingCommand_) {
        return 0;
    }

    std::promise<Result<void>> prom;
    auto fut = prom.get_future();
    const auto execStart = std::chrono::steady_clock::now();
    boost::asio::co_spawn(
        executor_,
        [this, &prom]() -> boost::asio::awaitable<void> {
            auto r = co_await pendingCommand_->executeAsync();
            prom.set_value(std::move(r));
            co_return;
        },
        boost::asio::detached);

    auto status = fut.wait_for(std::chrono::minutes(10));
    if (status != std::future_status::ready) {
        cli_perf_trace("cli.command_wait.timeout",
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - execStart));
        spdlog::error("Command timed out");
        std::cerr << formatErrorWithHint(ErrorCode::Timeout, "Command timed out") << "\n";
        return 1;
    }

    auto result = fut.get();
    cli_perf_trace("cli.command_wait.complete",
                   std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - execStart));
    if (!result) {
        printCommandError(result.error());
        return cliExitCode(result.error().code);
    }
    return 0;
}

void YamsCLI::printCommandError(const Error& error) const {
    const std::string cmdName = pendingCommand_ ? pendingCommand_->getName() : std::string{};
    if (errorHint_.empty()) {
        std::cerr << formatErrorWithHint(error.code, error.message, cmdName) << "\n";
    } else {
        std::cerr << "error: " << error.message << "\nhint: " << errorHint_ << "\n";
    }
}

int YamsCLI::run(int argc, char* argv[]) {
    const auto runStart = std::chrono::steady_clock::now();
    try {
        // Pre-scan for verbose help flags before CLI11 handles --help
        auto isFlag = [](const char* s) -> bool { return s && s[0] == '-'; };

        const auto kCommands = topLevelCommandNames();

        auto hasArg = [&](std::string_view needle) {
            for (int i = 1; i < argc; ++i) {
                if (argv[i] == nullptr)
                    continue;
                if (needle == argv[i])
                    return true;
            }
            return false;
        };

        // Determine potential subcommand (first non-flag token)
        std::string subcmd;
        if (argc > 1 && !isFlag(argv[1])) {
            subcmd = argv[1];
        }

        const bool helpAll = hasArg("--help-all");
        const bool helpFlag = hasArg("--help") || hasArg("-h");
        const bool verboseOpt = hasArg("--verbose"); // do not treat -v as help-verbose

#ifdef YAMS_HAVE_GENERATED_CLI_HELP
        auto printFullVerbose = [&]() { std::cout << yams::cli_help::VERBOSE << std::endl; };
        auto printCmdVerbose = [&](const std::string& cmd) {
            // Prefer per-command embedded constants when available; fallback to slicing from full
            // blob
            const char* sectionPtr = nullptr;
            if (cmd == "init")
                sectionPtr = yams::cli_help::CMD_INIT;
            else if (cmd == "add")
                sectionPtr = yams::cli_help::CMD_ADD;
            else if (cmd == "get")
                sectionPtr = yams::cli_help::CMD_GET;
            else if (cmd == "delete")
                sectionPtr = yams::cli_help::CMD_DELETE;
            else if (cmd == "list")
                sectionPtr = yams::cli_help::CMD_LIST;
            else if (cmd == "search")
                sectionPtr = yams::cli_help::CMD_SEARCH;
            else if (cmd == "config")
                sectionPtr = yams::cli_help::CMD_CONFIG;
            else if (cmd == "auth")
                sectionPtr = yams::cli_help::CMD_AUTH;
            else if (cmd == "stats")
                sectionPtr = yams::cli_help::CMD_STATS;
            else if (cmd == "serve")
                sectionPtr = yams::cli_help::CMD_SERVE;
            if (sectionPtr && sectionPtr[0] != '\0') {
                std::cout << sectionPtr << std::endl;
                return;
            }
            // Fallback to slicing from the full verbose blob
            std::string_view all{yams::cli_help::VERBOSE};
            std::string marker = "## " + cmd;
            size_t pos = all.find(marker);
            if (pos == std::string_view::npos) {
                marker = std::string("\n## ") + cmd;
                pos = all.find(marker);
                if (pos != std::string_view::npos) {
                    pos += 1;
                }
            }
            if (pos == std::string_view::npos) {
                printFullVerbose();
                return;
            }
            size_t next = all.find("\n## ", pos + 3);
            std::string_view section =
                (next == std::string_view::npos) ? all.substr(pos) : all.substr(pos, next - pos);
            std::cout << section << std::endl;
        };
#endif

        // Handle top-level verbose help
        if (helpAll || (helpFlag && verboseOpt && subcmd.empty())) {
#ifdef YAMS_HAVE_GENERATED_CLI_HELP
            printFullVerbose();
#else
            std::cout << "Verbose help not embedded. Run the command with --help.\n";
#endif
            return 0;
        }

        // Handle per-command verbose help: yams <cmd> --help --verbose
        if (!subcmd.empty() && helpFlag && verboseOpt) {
            bool known = std::find(kCommands.begin(), kCommands.end(), subcmd) != kCommands.end();
            if (known) {
#ifdef YAMS_HAVE_GENERATED_CLI_HELP
                printCmdVerbose(subcmd == "prune" ? "doctor" : subcmd);
#else
                std::cout << "Verbose help not embedded for command '" << subcmd << "'. Run 'yams "
                          << subcmd << " --help'.\n";
#endif
                return 0;
            }
        }

        if (argc <= 1) {
            registerCommandsForRun("");
            std::cerr << app_->help();
            return 2;
        }

        auto parsePlan = buildRunParsePlan(argc, argv, kCommands);
        if (parsePlan.argv.empty()) {
            parsePlan.argc = argc;
            parsePlan.argv.assign(argv, argv + argc);
        }

        const std::string_view routedSubcmd =
            parsePlan.argc > 1 && !isFlag(parsePlan.argv[1]) ? parsePlan.argv[1] : "";
        if (!routedSubcmd.empty() && !CommandRegistry::isRegisteredTopLevelCommand(routedSubcmd)) {
            std::cerr << "error: unknown command '" << routedSubcmd << "'\n";
            if (const auto suggestion = closestCommandName(routedSubcmd); !suggestion.empty()) {
                std::cerr << "hint: did you mean `yams " << suggestion << "`?\n";
            } else {
                std::cerr << "hint: run `yams --help` to list commands\n";
            }
            return 2;
        }
        // CLI11 runs command callbacks during parse, so check a callback-free
        // parse first: `daemon stop --nope` must fail before it stops anything.
        if (const auto extra = unrecognizedArguments(parsePlan, routedSubcmd); !extra.empty()) {
            return reportUnrecognizedArguments(extra, routedSubcmd);
        }

        registerCommandsForRun(routedSubcmd);
        parseRunPlan(parsePlan);

        // Backstop for anything the validation parse could not see.
        if (const auto extra = app_->remaining(true); !extra.empty()) {
            return reportUnrecognizedArguments(extra, routedSubcmd);
        }

        // Disallow multiple top-level subcommands (e.g., "yams search graph"),
        // which can accidentally treat query terms as commands.
        {
            std::vector<std::string> active;
            for (const auto* sub : app_->get_subcommands()) {
                if (sub && sub->count() > 0) {
                    active.push_back(sub->get_name());
                }
            }
            // Global options alone (`yams --json`) run nothing; that is a usage error.
            if (active.empty() && pendingCommand_ == nullptr) {
                std::cerr << app_->help();
                return 2;
            }
            if (active.size() > 1) {
                std::cerr << "error: several subcommands given: ";
                for (size_t i = 0; i < active.size(); ++i) {
                    if (i)
                        std::cerr << ", ";
                    std::cerr << active[i];
                }
                std::cerr << "\n";
                auto isSearch = std::find(active.begin(), active.end(), "search") != active.end();
                if (isSearch) {
                    for (const auto& name : active) {
                        if (name != "search") {
                            std::cerr << "hint: if '" << name
                                      << "' is your search term, use --query (e.g., "
                                         "`yams search --query "
                                      << name << "`).\n";
                            break;
                        }
                    }
                }
                return 2;
            }
        }

        bool jsonArgPresent = jsonOutput_;
        if (!jsonArgPresent) {
            for (int i = 1; i < argc; ++i) {
                if (argv[i] == nullptr) {
                    continue;
                }
                const std::string_view arg(argv[i]);
                if (arg == "--json" || arg == "--format=json" ||
                    (arg == "--format" && i + 1 < argc && argv[i + 1] != nullptr &&
                     std::string_view(argv[i + 1]) == "json")) {
                    jsonArgPresent = true;
                    break;
                }
            }
        }
        applyParsedLogLevel();
        applyParsedDataDirPrecedence();
        runConfigMigrationPreflight(routedSubcmd, jsonArgPresent);

        // Storage initialization is performed lazily by commands via ensureStorageInitialized()

        if (int pendingResult = runPendingCommand(); pendingResult != 0) {
            return pendingResult;
        }

        cli_perf_trace("cli.total", std::chrono::duration_cast<std::chrono::microseconds>(
                                        std::chrono::steady_clock::now() - runStart));
        return 0;
    } catch (const CLI::ParseError& e) {
        // --help and --version exit 0 through CLI11; RuntimeError carries a
        // command's own exit code and has already reported its error.
        if (e.get_exit_code() == static_cast<int>(CLI::ExitCodes::Success))
            return app_->exit(e);
        if (dynamic_cast<const CLI::RuntimeError*>(&e) != nullptr)
            return e.get_exit_code();
        // The first registered command, skipping values of global options
        // such as `--data-dir /tmp`.
        std::string command;
        for (int i = 1; i < argc; ++i) {
            if (argv[i] != nullptr && CommandRegistry::isRegisteredTopLevelCommand(argv[i])) {
                command = argv[i];
                break;
            }
        }
        std::cerr << "error: " << e.what() << "\nhint: run `yams "
                  << (command.empty() ? "" : command + " ") << "--help`\n";
        return 2;
    } catch (const std::exception& e) {
        std::cerr << "error: unexpected: " << e.what() << "\n";
        return 1;
    }
}

Result<RepoIndex> YamsCLI::readRepoIndex(const std::filesystem::path& root) {
    try {
        return readRepoIndex(readRepoFiles(root));
    } catch (const std::exception& error) {
        return Error{ErrorCode::IOError, error.what()};
    }
}

Result<RepoIndex> YamsCLI::readRepoIndex(const RepoFiles& files) {
    const auto& root = files.root;
    if (!std::filesystem::exists(dataPath_ / "yams.db"))
        return RepoIndex{};
    auto initialized = ensureMetadataInitialized();
    if (!initialized)
        return initialized.error();
    metadata::DocumentQueryOptions query;
    query.usePathLocations = true;
    query.currentPathsOnly = true;
    query.pathPrefix = root.generic_string();
    query.prefixIsDirectory = true;
    query.orderByIndexedDesc = true;
    // Explicit snapshots include formerly-untracked files even after they disappear.
    // Legacy imports are adopted only for exact Git-tracked paths, never arbitrary notes
    // under the same prefix. Location metadata remains authoritative for aliases.
    query.metadataFilters.emplace_back("repo_root", root.generic_string());
    const auto snapshotStart = std::chrono::steady_clock::now();
    // Only path, hash, size and index time are needed; the grep-candidate projection reads those
    // columns instead of hydrating full DocumentInfo rows.
    auto snapshots = metadataRepo_->queryDocumentsForGrepCandidates(query);
    cli_perf_trace("freshness.snapshot_query",
                   std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - snapshotStart));
    if (!snapshots)
        return snapshots.error();
    // The caller already listed the tracked files; listing them again ran git three more times.
    const std::set<RepoPath> legacyPaths(files.tracked.begin(), files.tracked.end());
    RepoIndex index;
    const auto include = [&](const auto& doc) {
        const auto path = std::filesystem::path(doc.filePath).lexically_normal();
        const auto indexed = doc.indexedTime;
        const auto found = index.find(path);
        if (found == index.end() || indexed > found->second.indexed ||
            (indexed == found->second.indexed && doc.id > found->second.documentId))
            index[path] = RepoIndexFile{doc.sha256Hash, indexed, doc.id, doc.fileSize};
    };
    for (const auto& doc : snapshots.value())
        include(doc);
    if (!legacyPaths.empty()) {
        query.metadataFilters.clear();
        const auto legacyStart = std::chrono::steady_clock::now();
        auto documents = metadataRepo_->queryDocumentsForGrepCandidates(query);
        cli_perf_trace("freshness.legacy_query",
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - legacyStart));
        if (!documents)
            return documents.error();
        for (const auto& doc : documents.value())
            if (legacyPaths.contains(RepoPath(doc.filePath).lexically_normal()))
                include(doc);
    }
    return index;
}

Result<RepoDiff> YamsCLI::repoFreshness(const RepoFiles& files) {
    auto index = readRepoIndex(files);
    if (!index)
        return index.error();
    try {
        auto hasher = crypto::createSHA256Hasher();
        const auto compareStart = std::chrono::steady_clock::now();
        auto diff = compareRepoIndex(files, index.value(),
                                     [&](const auto& path) { return hasher->hashFile(path); });
        cli_perf_trace("freshness.compare", std::chrono::duration_cast<std::chrono::microseconds>(
                                                std::chrono::steady_clock::now() - compareStart));
        return diff;
    } catch (const std::exception& error) {
        return Error{ErrorCode::IOError, error.what()};
    }
}

Result<void> YamsCLI::ensureMetadataInitialized() {
    if (metadataRepo_) {
        return Result<void>();
    }

    auto dbPath = dataPath_ / "yams.db";
    if (!std::filesystem::exists(dbPath)) {
        return Error{ErrorCode::NotInitialized, "Metadata database not found: " + dbPath.string()};
    }

    database_ = std::make_shared<metadata::Database>();
    auto dbResult = database_->open(dbPath.string(), metadata::ConnectionMode::ReadOnly);
    if (!dbResult) {
        return dbResult;
    }

    metadata::ConnectionPoolConfig poolConfig;
    poolConfig.maxConnections = 4;
    poolConfig.minConnections = 1;
    poolConfig.readOnly = true;
    poolConfig.connectTimeout = std::chrono::seconds(30);

    connectionPool_ = std::make_shared<metadata::ConnectionPool>(dbPath.string(), poolConfig);
    auto poolResult = connectionPool_->initialize();
    if (!poolResult) {
        return poolResult;
    }

    metadataRepo_ = std::make_shared<metadata::MetadataRepository>(*connectionPool_);
    return Result<void>();
}

Result<void> YamsCLI::ensureStorageInitialized() {
    if (contentStore_) {
        return Result<void>();
    }
    auto initResult = initializeStorage();
    if (!initResult) {
        // Use centralized error hints for actionable guidance
        auto hint = getErrorHint(initResult.error().code, initResult.error().message);
        std::string enhancedMessage = initResult.error().message;
        if (!hint.hint.empty()) {
            enhancedMessage += " (hint: " + hint.hint;
            if (!hint.command.empty()) {
                enhancedMessage += "; try '" + hint.command + "'";
            }
            enhancedMessage += ")";
        }
        return Error{initResult.error().code, enhancedMessage};
    }
    return Result<void>();
}

std::shared_ptr<vector::EmbeddingGenerator> YamsCLI::getEmbeddingGenerator() {
    if (embeddingGenerator_ && !embeddingGenerator_->isInitialized()) {
        // Lazy initialization on first actual use
        if (embeddingGenerator_->initialize()) {
            spdlog::info("Successfully initialized EmbeddingGenerator with backend: {}",
                         embeddingGenerator_->getModelInfo());
        } else {
            spdlog::warn("Failed to initialize EmbeddingGenerator on first use");
            embeddingGenerator_.reset();
        }
    }
    return embeddingGenerator_;
}

std::shared_ptr<daemon::IModelProvider> YamsCLI::getLocalModelProvider() {
    if (localModelProvider_ && localModelProvider_->isAvailable()) {
        return localModelProvider_;
    }

    std::string preferredModel = embeddingModelName_;
    if (preferredModel.empty()) {
        preferredModel = getEmbeddingPolicy().preferredModel;
    }

    auto tryAdoptProvider =
        [&](const fs::path& pluginPath) -> std::shared_ptr<daemon::IModelProvider> {
        yams::daemon::AbiPluginLoader loader;
        loader.setTrustFile(yams::config::get_daemon_plugin_trust_file());

        auto loadResult = loader.load(pluginPath);
        if (!loadResult) {
            spdlog::debug("Failed to load local provider plugin '{}': {}", pluginPath.string(),
                          loadResult.error().message);
            return nullptr;
        }

        const std::string pluginName = loadResult.value().name;
        auto ifaceRes = loader.getInterface(pluginName, YAMS_IFACE_MODEL_PROVIDER_V1,
                                            YAMS_IFACE_MODEL_PROVIDER_V1_VERSION);
        if (!ifaceRes) {
            ifaceRes = loader.getInterface(pluginName, YAMS_IFACE_MODEL_PROVIDER_V1, 3u);
        }
        if (!ifaceRes) {
            spdlog::debug("Plugin '{}' does not expose {}", pluginName,
                          YAMS_IFACE_MODEL_PROVIDER_V1);
            return nullptr;
        }

        auto* table = reinterpret_cast<yams_model_provider_v1*>(ifaceRes.value());
        if (!table || table->abi_version < 3u) {
            spdlog::debug("Plugin '{}' has unsupported model provider ABI", pluginName);
            return nullptr;
        }

        std::shared_ptr<void> keepalive;
        auto keepaliveRes = loader.acquireKeepAlive(pluginName);
        if (keepaliveRes) {
            keepalive = std::move(keepaliveRes.value());
        }

        auto provider =
            std::make_shared<yams::daemon::AbiModelProviderAdapter>(table, std::move(keepalive));
        if (!provider->isAvailable()) {
            spdlog::debug("Local model provider '{}' is not available", pluginName);
            return nullptr;
        }

        if (!preferredModel.empty()) {
            auto loadModelResult = provider->loadModel(preferredModel);
            if (!loadModelResult) {
                spdlog::warn("Local provider failed to load model '{}': {}", preferredModel,
                             loadModelResult.error().message);
            }
        }

        localModelProvider_ = provider;
        spdlog::info("Using local model provider plugin '{}'", pluginName);
        return provider;
    };

    if (auto resolved = yams::cli::plugin::resolvePlugin("onnx")) {
        if (auto provider = tryAdoptProvider(*resolved)) {
            return provider;
        }
    }

    for (const auto& dir : yams::cli::plugin::getPluginSearchDirs()) {
        std::error_code ec;
        if (!fs::exists(dir, ec) || !fs::is_directory(dir, ec)) {
            continue;
        }

        for (const auto& entry : fs::directory_iterator(dir, ec)) {
            if (!entry.is_regular_file(ec) ||
                !yams::cli::plugin::hasPluginExtension(entry.path())) {
                continue;
            }
            if (auto provider = tryAdoptProvider(entry.path())) {
                return provider;
            }
        }
    }

    return nullptr;
}

std::shared_ptr<app::services::AppContext> YamsCLI::getAppContext() {
    std::lock_guard<std::mutex> lock(appContextMutex_);

    if (!appContext_) {
        // Ensure storage is initialized before creating context
        auto initResult = ensureStorageInitialized();
        if (!initResult) {
            if (verbose_) {
                spdlog::error("Failed to initialize storage for AppContext: {}",
                              initResult.error().message);
            }
            return nullptr;
        }

        // Create the app context with all available components
        appContext_ = std::make_shared<app::services::AppContext>();
        appContext_->store = getContentStore();
        appContext_->metadataRepo = getMetadataRepository();
        if (appContext_->metadataRepo) {
            appContext_->metadataInsertWriter =
                std::make_shared<metadata::MetadataInsertWriter>(appContext_->metadataRepo);
        }
        appContext_->kgStore = getKnowledgeGraphStore(); // PBI-043: tree diff KG integration
        appContext_->workerExecutor = executor_;         // 066-59: Thread executor through services

        // CLI retrieval is always dispatched through daemon request handlers. Embedded/mobile
        // consumers compose their local SDK context separately.
        appContext_->searchEngine = nullptr;

        spdlog::debug("Created AppContext for services");
    }

    return appContext_;
}

Result<void> YamsCLI::initializeStorage() {
    try {
        // Validate dataPath_ is a reasonable filesystem path, not a CLI description
        // This guards against CLI11 option description leaks into the data path
        auto pathStr = dataPath_.string();
        bool looksLikeDescription =
            pathStr.find('(') != std::string::npos || // CLI descriptions often have parens
            pathStr.find('[') != std::string::npos || // [Deprecated] etc.
            pathStr.length() > 200 ||                 // Paths shouldn't be this long
            std::count(pathStr.begin(), pathStr.end(), ' ') > 3; // Too many spaces

        if (looksLikeDescription) {
            spdlog::error("Invalid data path (looks like CLI description): {}", pathStr);
            return Error{ErrorCode::InvalidArgument,
                         "Data path appears invalid: '" + pathStr.substr(0, 60) +
                             "...' - please set YAMS_DATA_DIR or use --data-dir"};
        }

        auto storageDecision =
            yams::storage::resolveStorageBootstrapDecision(getConfigPath(), dataPath_);
        if (!storageDecision) {
            return storageDecision.error();
        }

        if (storageDecision.value().activeDataDir != dataPath_) {
            setDataPath(storageDecision.value().activeDataDir);
        }

        if (storageDecision.value().fallbackTriggered) {
            spdlog::warn("Storage fallback activated (policy={}): {}. Using local data dir: {}",
                         yams::storage::toString(storageDecision.value().fallbackPolicy),
                         storageDecision.value().fallbackReason, dataPath_.string());
        } else if (storageDecision.value().activeEngine == "s3") {
            spdlog::info("Storage engine active: s3");
        }

        // Create data directory if it doesn't exist
        if (!std::filesystem::exists(dataPath_)) {
            yams::common::ensureDirectories(dataPath_);
        }

        // Initialize database and connection pool
        auto dbPath = dataPath_ / "yams.db";

        // Create separate database instance for SearchExecutor
        database_ = std::make_shared<metadata::Database>();
        auto dbResult = database_->open(dbPath.string(), metadata::ConnectionMode::Create);
        if (!dbResult) {
            return dbResult;
        }

        // Run migrations to create database schema
        metadata::MigrationManager migrationManager(*database_);

        // Initialize migration system (creates migration_history table)
        auto initResult = migrationManager.initialize();
        if (!initResult) {
            if (verbose_) {
                spdlog::error("Failed to initialize migration system: {}",
                              initResult.error().message);
            }
            return initResult;
        }

        // Register all migrations
        auto migrations = metadata::YamsMetadataMigrations::getAllMigrations();
        for (const auto& migration : migrations) {
            migrationManager.registerMigration(migration);
        }

        // Apply all migrations
        auto migrateResult = migrationManager.migrate();
        if (!migrateResult) {
            const std::string em = migrateResult.error().message;
            // Be tolerant to idempotent/constraint cases: proceed if schema already satisfies
            // constraints
            if (em.find("constraint failed") != std::string::npos ||
                em.find("already exists") != std::string::npos) {
                spdlog::warn("Proceeding despite migration warning: {}", em);
            } else {
                if (verbose_) {
                    spdlog::error("Failed to run database migrations: {}", em);
                }
                return migrateResult;
            }
        }

        // Create connection pool for MetadataRepository
        metadata::ConnectionPoolConfig poolConfig;
        poolConfig.maxConnections = 10;
        poolConfig.minConnections = 1;
        poolConfig.connectTimeout = std::chrono::seconds(30);

        connectionPool_ = std::make_shared<metadata::ConnectionPool>(dbPath.string(), poolConfig);
        auto poolResult = connectionPool_->initialize();
        if (!poolResult) {
            return poolResult;
        }

        // Initialize metadata repository
        metadataRepo_ = std::make_shared<metadata::MetadataRepository>(*connectionPool_);

        // Build content store
        api::ContentStoreBuilder builder;
        builder.withStoragePath(dataPath_ / "storage").withChunkSize(DEFAULT_CHUNK_SIZE);
        auto compressionConfig = loadCompressionConfig();

        if (storageDecision.value().storageEngineOverride) {
            builder.withStorageEngine(storageDecision.value().storageEngineOverride)
                .withCompression(compressionConfig.enable)
                .withCompressionType(compressionConfig.algorithm)
                .withCompressionLevel(compressionConfig.level)
                .withDeduplication(true)
                .withIntegrityChecks(true);
        } else {
            // Load compression settings from config
            builder.withCompression(compressionConfig.enable)
                .withCompressionType(compressionConfig.algorithm)
                .withCompressionLevel(compressionConfig.level)
                .withDeduplication(true)
                .withIntegrityChecks(true);
        }

        auto storeResult = builder.build();
        if (!storeResult) {
            return Error{storeResult.error().code, storeResult.error().message};
        }

        // Move the unique_ptr and convert to shared_ptr
        auto store =
            std::move(const_cast<std::unique_ptr<api::IContentStore>&>(storeResult.value()));
        contentStore_ = std::shared_ptr<api::IContentStore>(store.release());

        // Initialize Knowledge Graph store with defaults (local-first)
        {
            metadata::KnowledgeGraphStoreConfig kgCfg;
            kgCfg.enable_alias_fts = true; // use FTS5 if available, fallback is automatic
            kgCfg.enable_wal = true;       // align with DB mode

            auto kgStoreRes = metadata::makeSqliteKnowledgeGraphStore(dbPath.string(), kgCfg);
            if (!kgStoreRes) {
                spdlog::warn("KG store initialization failed: {}", kgStoreRes.error().message);
            } else {
                // Promote to shared_ptr for downstream composition in CLI.
                // Do not run kgStore_->healthCheck() eagerly here: it executes a full-DB
                // PRAGMA quick_check plus 6 full-table scans (tens of seconds on multi-GB
                // corpora and FTS5 lock contention with a running daemon). Deep integrity
                // validation belongs in explicit diagnostic paths (yams doctor / validateGraph).
                auto kgStoreUnique = std::move(kgStoreRes).value();
                kgStore_ = std::shared_ptr<metadata::KnowledgeGraphStore>(std::move(kgStoreUnique));
            }
        }

        // Initialize vector support (dimension detection, embedding generator, vector database)
        try {
            // Resolve embedding identity and persisted/configured dimension once for this CLI
            // storage lifecycle. Subsequent generator/model probes only fill unresolved fields.
            const auto& embeddingPolicy = getEmbeddingPolicy();
            size_t vectorDimension = embeddingPolicy.dimension.value_or(0);
            if (vectorDimension == 0) {
                try {
                    if (auto emb = getEmbeddingGenerator()) {
                        auto d = emb->getEmbeddingDimension();
                        if (d > 0)
                            vectorDimension = d;
                    }
                } catch (...) {
                    spdlog::debug("Unable to query the embedding generator dimension");
                }
            }

            // If still unknown, detect from preferred model or available models
            fs::path modelsPath = dataPath_ / "models";
            if (vectorDimension == 0 && fs::exists(modelsPath)) {
                // Check the lifecycle snapshot's preferred model first.
                const std::string& preferredModel = embeddingPolicy.preferredModel;

                // Try preferred model dimension from config.json or name heuristic
                if (!preferredModel.empty() && fs::exists(modelsPath / preferredModel)) {
                    if (auto cfgDim =
                            vector::dimres::dim_from_model_config(modelsPath / preferredModel)) {
                        vectorDimension = *cfgDim;
                        if (verbose_)
                            spdlog::info("Detected {} model from config, using {} dimensions",
                                         preferredModel, vectorDimension);
                    } else if (auto nameDim = vector::dimres::dim_from_model_name(preferredModel)) {
                        vectorDimension = *nameDim;
                        if (verbose_)
                            spdlog::info("Detected {} model from name, using {} dimensions",
                                         preferredModel, vectorDimension);
                    }
                }

                // Fallback: scan for any model with known dimension
                if (vectorDimension == 0) {
                    for (const auto& e : fs::directory_iterator(modelsPath)) {
                        if (!e.is_directory() || !fs::exists(e.path() / "model.onnx"))
                            continue;
                        std::string modelName = e.path().filename().string();
                        if (auto cfgDim = vector::dimres::dim_from_model_config(e.path())) {
                            vectorDimension = *cfgDim;
                            if (verbose_)
                                spdlog::info("Detected {} model from config, using {} dimensions",
                                             modelName, vectorDimension);
                            break;
                        } else if (auto nameDim = vector::dimres::dim_from_model_name(modelName)) {
                            vectorDimension = *nameDim;
                            if (verbose_)
                                spdlog::info("Detected {} model from name, using {} dimensions",
                                             modelName, vectorDimension);
                            break;
                        }
                    }
                }
            }

            // Track whether we're using a fallback dimension
            bool usingFallbackDimension = false;
            if (vectorDimension == 0) {
                vectorDimension = 384;
                usingFallbackDimension = true;
                spdlog::debug("Using fallback embedding dimension: 384 (will not create DB)");
            }

            // Initialize EmbeddingGenerator if models are available
            try {
                if (fs::exists(modelsPath)) {
                    // Configure embedding settings
                    vector::EmbeddingConfig embConfig;

                    // Check for specific models in priority order
                    std::string selectedModel;
                    // 1) Preferred model from the lifecycle snapshot.
                    if (!embeddingPolicy.preferredModel.empty() &&
                        fs::exists(modelsPath / embeddingPolicy.preferredModel / "model.onnx")) {
                        selectedModel = embeddingPolicy.preferredModel;
                    }

                    // 2) Known models (MiniLM/mpnet/nomic)
                    if (selectedModel.empty()) {
                        if (fs::exists(modelsPath / "nomic-embed-text-v1.5" / "model.onnx")) {
                            selectedModel = "nomic-embed-text-v1.5";
                        } else if (fs::exists(modelsPath / "nomic-embed-text-v1" / "model.onnx")) {
                            selectedModel = "nomic-embed-text-v1";
                        } else if (fs::exists(modelsPath / "all-MiniLM-L6-v2" / "model.onnx")) {
                            selectedModel = "all-MiniLM-L6-v2";
                        } else if (fs::exists(modelsPath / "all-mpnet-base-v2" / "model.onnx")) {
                            selectedModel = "all-mpnet-base-v2";
                        }
                    }

                    // 3) Any model directory containing model.onnx
                    if (selectedModel.empty()) {
                        for (const auto& e : fs::directory_iterator(modelsPath)) {
                            if (e.is_directory() && fs::exists(e.path() / "model.onnx")) {
                                selectedModel = e.path().filename().string();
                                break;
                            }
                        }
                    }

                    if (!selectedModel.empty()) {
                        embeddingModelName_ = selectedModel;
                        embConfig.model_path = (modelsPath / selectedModel / "model.onnx").string();
                        embConfig.model_name = selectedModel;
                        embConfig.batch_size = 32;
                        // Use centralized dimension detection: config.json -> model name ->
                        // fallback
                        if (auto cfgDim =
                                vector::dimres::dim_from_model_config(modelsPath / selectedModel)) {
                            embConfig.embedding_dim = *cfgDim;
                        } else if (auto nameDim =
                                       vector::dimres::dim_from_model_name(selectedModel)) {
                            embConfig.embedding_dim = *nameDim;
                        } else {
                            embConfig.embedding_dim =
                                vectorDimension; // Use already-resolved dimension
                        }
                        embConfig.max_sequence_length = 512;
                        embConfig.normalize_embeddings = true;

                        // Configure backend from the lifecycle snapshot. The model-free path
                        // normally has no ONNX model directory and is provided by the daemon.
                        embConfig.backend = embeddingPolicy.isTrainingFree
                                                ? vector::EmbeddingConfig::Backend::Simeon
                                                : vector::EmbeddingConfig::Backend::Daemon;
                        embConfig.backend_is_resolved = true;

                        // Additional daemon settings
                        embConfig.daemon_timeout = std::chrono::milliseconds(5000);
                        embConfig.daemon_max_retries = 3;
                        embConfig.daemon_auto_start = false;

                        spdlog::info("Creating EmbeddingGenerator with model: {} (daemon backend)",
                                     selectedModel);

                        embeddingGenerator_ =
                            std::make_shared<vector::EmbeddingGenerator>(embConfig);
                        spdlog::debug("Created EmbeddingGenerator (deferred init) with model: {}",
                                      selectedModel);
                    } else {
                        spdlog::debug("No embedding models found in {}", modelsPath.string());
                    }
                } else {
                    spdlog::debug("Models directory does not exist: {}", modelsPath.string());
                }
            } catch (const std::exception& e) {
                spdlog::warn("Exception while initializing EmbeddingGenerator: {}", e.what());
            }

            // Initialize vector database proactively using resolved dimension to avoid warnings
            // Do NOT create DB when using fallback dimension - let daemon create with correct dim
            try {
                vector::VectorDatabaseConfig vdbConfig;
                vdbConfig.database_path = (dataPath_ / "vectors.db").string();
                vdbConfig.embedding_dim = vectorDimension;
                // Only allow creation if we have a properly resolved dimension
                vdbConfig.create_if_missing = !usingFallbackDimension;

                auto vectorDb = std::make_shared<vector::VectorDatabase>(vdbConfig);
                if (vectorDb->initialize()) {
                    vectorDatabase_ = vectorDb;
                    if (verbose_) {
                        spdlog::info("Vector database initialized at: {}", vdbConfig.database_path);
                    }
                } else {
                    spdlog::debug("Vector database initialization deferred");
                }
            } catch (const std::exception& e) {
                spdlog::debug("Vector database initialization failed: {}", e.what());
            }

            // Check and trigger embedding repair if needed
            // This ensures embeddings are generated for existing documents
            if (contentStore_ && metadataRepo_) {
                try {
                    auto embeddingService = std::make_unique<vector::EmbeddingService>(
                        contentStore_, metadataRepo_, dataPath_, embeddingPolicy_);

                    if (embeddingService->isAvailable()) {
                        // Trigger repair thread if there are missing embeddings
                        embeddingService->triggerRepairIfNeeded();
                        if (verbose_) {
                            spdlog::info("Checking for missing embeddings...");
                        }
                    } else if (verbose_) {
                        spdlog::info("Embedding generation not available (no models found)");
                    }
                } catch (const std::exception& e) {
                    spdlog::debug("Failed to initialize embedding service: {}", e.what());
                }
            }

            if (verbose_) {
                spdlog::info(
                    "Vector support initialized - embeddings will be generated automatically");
            }
        } catch (const std::exception& e) {
            spdlog::warn("Failed to initialize vector support: {}", e.what());
            // Don't fail storage initialization if vector support fails
        }

        if (verbose_) {
            spdlog::info("Storage initialized at: {}", dataPath_.string());
        }

        return Result<void>();
    } catch (const std::exception& e) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to initialize storage: ") + e.what()};
    }
}

Result<std::unordered_map<std::string, std::vector<metadata::MetadataValueCount>>>
YamsCLI::fastMetadataValueCounts(const std::vector<std::string>& keys, int limit) {
    if (keys.empty()) {
        return std::unordered_map<std::string, std::vector<metadata::MetadataValueCount>>{};
    }

    try {
        // Validate dataPath_ is a reasonable filesystem path
        auto pathStr = dataPath_.string();
        bool looksLikeDescription =
            pathStr.find('(') != std::string::npos || pathStr.find('[') != std::string::npos ||
            pathStr.length() > 200 || std::count(pathStr.begin(), pathStr.end(), ' ') > 3;

        if (looksLikeDescription) {
            return Error{ErrorCode::InvalidArgument,
                         "Data path appears invalid: '" + pathStr.substr(0, 60) +
                             "...' - please set YAMS_DATA_DIR or use --data-dir"};
        }

        // Check database exists
        auto dbPath = dataPath_ / "yams.db";
        if (!std::filesystem::exists(dbPath)) {
            return Error{ErrorCode::NotFound,
                         "Database not found at " + dbPath.string() + ". Run 'yams init' first."};
        }

        // Open database directly (read-only, no pool needed)
        metadata::Database db;
        auto openResult = db.open(dbPath.string(), metadata::ConnectionMode::ReadOnly);
        if (!openResult) {
            return openResult.error();
        }

        // Query each key independently so `limit` applies per key (matching --metadata-values-limit
        // docs) instead of letting high-cardinality keys starve subsequent keys.
        std::string sql =
            "SELECT value, count FROM metadata_value_counts WHERE key = ? ORDER BY count DESC, "
            "value ASC";
        if (limit > 0) {
            sql += " LIMIT " + std::to_string(limit);
        }

        auto stmtResult = db.prepare(sql);
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto stmt = std::move(stmtResult).value();

        std::unordered_map<std::string, std::vector<metadata::MetadataValueCount>> result;
        for (const auto& key : keys) {
            stmt.reset();
            auto bindResult = stmt.bind(1, key);
            if (!bindResult) {
                return bindResult.error();
            }
            auto& bucket = result[key];
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }
                metadata::MetadataValueCount row;
                row.value = stmt.getString(0);
                row.count = stmt.getInt64(1);
                bucket.push_back(std::move(row));
            }
        }

        return result;
    } catch (const std::exception& e) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Fast metadata query failed: ") + e.what()};
    }
}

void YamsCLI::registerBuiltinCommands() {
    CommandRegistry::registerAllCommands(this);
}

bool YamsCLI::registerBuiltinCommandsFor(std::string_view commandName) {
    return CommandRegistry::registerMinimalCommandSet(this, commandName);
}

void YamsCLI::registerCommand(std::unique_ptr<ICommand> command) {
    // Set executor on the command before registration
    command->setExecutor(executor_);
    command->registerCommand(*app_, this);
    commands_.push_back(std::move(command));
}

std::filesystem::path YamsCLI::findMagicNumbersFile() {
    namespace fs = std::filesystem;

    std::vector<fs::path> searchPaths;

    // 1. Check the resolved runtime data root.
    if (auto runtimePaths = yams::config::resolve_runtime_paths(); runtimePaths) {
        searchPaths.push_back(runtimePaths.value().dataDir.value / "magic_numbers.json");
    }

    // 2. Check relative to executable location (for installed binaries)
    try {
// Get the path to the current executable
#ifdef __linux__
        char result[PATH_MAX]{};
        ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
        if (count != -1) {
            fs::path exePath(std::string(result, count));
            // Check ../share/yams/data relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "data" /
                                  "magic_numbers.json");
        }
#elif defined(__APPLE__)
        char path[1024]{};
        uint32_t size = sizeof(path);
        if (_NSGetExecutablePath(path, &size) == 0) {
            fs::path exePath(path);
            // Check ../share/yams/data relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "data" /
                                  "magic_numbers.json");
        }
#endif
    } catch (...) {
        spdlog::debug("Unable to inspect executable-relative magic-number paths");
    }

    // 3. Check relative to current working directory (development/testing)
    searchPaths.push_back("data/magic_numbers.json");
    searchPaths.push_back("../data/magic_numbers.json");
    searchPaths.push_back("../../data/magic_numbers.json");
    searchPaths.push_back("../../../data/magic_numbers.json");
    searchPaths.push_back("../../../../data/magic_numbers.json");

    // 4. Check common installation paths
    searchPaths.push_back("/usr/local/share/yams/data/magic_numbers.json");
    searchPaths.push_back("/usr/share/yams/data/magic_numbers.json");
    searchPaths.push_back("/opt/yams/share/data/magic_numbers.json");

    // 5. Check in user data directory
    searchPaths.push_back(yams::config::get_data_dir() / "data" / "magic_numbers.json");

    // Find the first existing file
    for (const auto& path : searchPaths) {
        if (fs::exists(path) && fs::is_regular_file(path)) {
            auto resolved = path.is_absolute() ? path : fs::absolute(path);
            spdlog::debug("Found magic_numbers.json at: {}", resolved.string());
            return resolved;
        }
    }

    spdlog::debug(
        "magic_numbers.json not found (using compiled-in patterns from magic_numbers.hpp)");
    return fs::path(); // Return empty path if not found
}

YamsCLI::CompressionConfig YamsCLI::loadCompressionConfig() const {
    CompressionConfig config;
    config.enable = true;      // Default
    config.algorithm = "zstd"; // Default
    config.level = 3;          // Default

    // Try to read from config file
    fs::path configPath = getConfigPath();
    if (!fs::exists(configPath)) {
        return config; // Return defaults
    }

    auto configMap = yams::config::parse_simple_toml(configPath);

    // Load compression enable flag
    if (configMap.find("compression.enable") != configMap.end()) {
        config.enable = (configMap["compression.enable"] == "true");
    }

    // Load algorithm
    if (configMap.find("compression.algorithm") != configMap.end()) {
        config.algorithm = configMap["compression.algorithm"];
    }

    // Load compression level based on algorithm
    if (config.algorithm == "zstd" && configMap.find("compression.zstd_level") != configMap.end()) {
        try {
            config.level = std::stoi(configMap["compression.zstd_level"]);
        } catch (...) {
            config.level = 3; // Default zstd level
        }
    } else if (config.algorithm == "lzma" &&
               configMap.find("compression.lzma_level") != configMap.end()) {
        try {
            config.level = std::stoi(configMap["compression.lzma_level"]);
        } catch (...) {
            config.level = 6; // Default lzma level
        }
    }

    spdlog::debug("Loaded compression config: enable={}, algorithm={}, level={}", config.enable,
                  config.algorithm, config.level);

    return config;
}

fs::path YamsCLI::getConfigPath() const {
    // Use platform-specific config path (XDG_CONFIG_HOME on Unix, APPDATA on Windows)
    return yams::config::get_config_path();
}

const daemon::ResolvedEmbeddingConfig& YamsCLI::getResolvedEmbeddingConfig() {
    return getEmbeddingPolicy();
}

const daemon::ResolvedEmbeddingConfig& YamsCLI::getEmbeddingPolicy() {
    if (!embeddingPolicy_) {
        daemon::DaemonConfig config;
        config.configFilePath = getConfigPath();
        embeddingPolicy_ = std::make_shared<const daemon::ResolvedEmbeddingConfig>(
            daemon::ConfigResolver::resolveEmbeddingConfig(config, dataPath_));
    }
    return *embeddingPolicy_;
}

void YamsCLI::checkConfigMigration(bool suppressStdout) {
    try {
        auto configPath = getConfigPath();
        config::ConfigMigrator migrator;

        auto needsResult = migrator.needsMigration(configPath);
        if (!needsResult) {
            if (verbose_) {
                spdlog::debug("Config migration check failed: {}", needsResult.error().message);
            }
            return;
        }

        if (needsResult.value()) {
            // In non-interactive mode (tests, CI, --json, or non-TTY stdin/stdout), never block
            // on stdin or pollute stdout with interactive migration prompts.
            const auto nonInteractive = yams::config::getenv_copy("YAMS_NON_INTERACTIVE");
            const bool quietNonInteractive =
                suppressStdout || jsonOutput_ || !ui::stdin_is_tty() || !ui::stdout_is_tty();
            bool autoMigrate = envValueTruthy(nonInteractive.c_str()) || quietNonInteractive;

            if (!autoMigrate) {
                std::cout << "\nConfiguration Migration Required\n";
                std::cout << "YAMS needs to update your configuration to version 3.\n";
                std::cout << "This will add new features and improve performance.\n\n";
                std::cout << "Proceed with migration? [Y/n]: ";
                std::cout.flush();

                std::string response;
                std::getline(std::cin, response);

                // Default to 'yes' if empty or starts with 'y'/'Y'
                autoMigrate = response.empty() || response[0] == 'y' || response[0] == 'Y';
            }

            if (autoMigrate) {
                auto migrateResult = migrator.migrateToLatest(configPath, true);
                if (quietNonInteractive) {
                    if (migrateResult) {
                        spdlog::debug("Configuration automatically migrated to v3: {}",
                                      configPath.string());
                    } else {
                        spdlog::warn("Automatic configuration migration failed: {}",
                                     migrateResult.error().message);
                    }
                } else if (migrateResult) {
                    std::cout << "✅ Configuration successfully migrated to v3\n\n";
                } else {
                    std::cout << "❌ Migration failed: " << migrateResult.error().message << "\n\n";
                }
            } else if (!quietNonInteractive) {
                std::cout << "Migration skipped. Some features may not work correctly.\n\n";
            }
        }
    } catch (const std::exception& e) {
        if (verbose_) {
            spdlog::debug("Config migration check error: {}", e.what());
        }
    }
}

} // namespace yams::cli
