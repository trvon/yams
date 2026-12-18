#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/plugin_helpers.h>
#include <yams/cli/plugin_util.h>
#include <yams/cli/result_helpers.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/plugins/plugin_installer.hpp>
#include <yams/plugins/plugin_repo_client.hpp>

namespace yams::cli {

class PluginCommand : public ICommand {
public:
    std::string getName() const override { return "plugin"; }
    std::string getDescription() const override {
        return "Manage plugins (list/scan/info/load/unload/trust)";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;
        auto register_subs = [this](CLI::App* plugin) {
            plugin->require_subcommand(1);

            // plugin search (catalog)
            auto* search =
                plugin->add_subcommand("search", "Search plugin catalog (local index.json)");
            search->add_option("--index", searchIndexPath_,
                               "Path to catalog JSON (default: docs/plugins/index.json)");
            search->callback([this]() {
                namespace fs = std::filesystem;
                fs::path idx = searchIndexPath_.empty() ? fs::path("docs/plugins/index.json")
                                                        : fs::path(searchIndexPath_);
                if (!fs::exists(idx)) {
                    failCommand(
                        Error{ErrorCode::FileNotFound, "Catalog not found: " + idx.string()},
                        "Plugin search");
                }
                try {
                    std::ifstream in(idx);
                    nlohmann::json j = nlohmann::json::parse(in);
                    auto arr = j.value("plugins", nlohmann::json::array());
                    if (cli_ && cli_->getJsonOutput()) {
                        std::cout << nlohmann::json{{"plugins", arr}}.dump(2) << "\n";
                        return;
                    }
                    std::cout << "Plugins (" << arr.size() << "):\n";
                    for (auto& it : arr) {
                        std::string name = it.value("name", "");
                        std::string transport = it.value("transport", "");
                        std::string repo = it.value("repo", "");
                        auto ifaces = it.value("interfaces", std::vector<std::string>{});
                        std::cout << "  - " << name << " [" << transport << "]";
                        if (!ifaces.empty()) {
                            std::cout << " interfaces=";
                            for (size_t i = 0; i < ifaces.size(); ++i) {
                                if (i)
                                    std::cout << ",";
                                std::cout << ifaces[i];
                            }
                        }
                        if (!repo.empty())
                            std::cout << " repo=" << repo;
                        std::cout << "\n";
                    }
                } catch (const CLI::RuntimeError&) {
                    throw;
                } catch (const std::exception& e) {
                    failCommand(Error{ErrorCode::InvalidData,
                                      "Failed to read catalog: " + std::string(e.what())},
                                "Plugin search");
                }
            });

            // plugin list
            auto* list = plugin->add_subcommand("list", "List loaded plugins and their interfaces");
            list->add_flag("-v,--verbose", verboseList_, "Show skipped plugins and reasons");
            list->callback([this]() { listPlugins(); });

            // plugin scan [--dir DIR] [TARGET]
            auto* scan =
                plugin->add_subcommand("scan", "Scan a directory or file for plugins (no init)");
            scan->add_option("--dir", scanDir_, "Directory to scan (default: search paths)");
            scan->add_option("target", scanTarget_, "Specific plugin file to scan (optional)");
            scan->callback([this]() { scanPlugins(scanDir_, scanTarget_); });

            // plugin info NAME
            auto* info = plugin->add_subcommand("info", "Show manifest/health for a plugin");
            info->add_option("name", infoName_, "Plugin name")->required();
            info->callback([this]() { showPluginInfo(infoName_); });

            // plugin health [NAME]
            auto* health = plugin->add_subcommand("health", "Show health status of loaded plugins");
            health->add_option("name", healthName_, "Plugin name (optional, shows all if omitted)");
            health->callback([this]() { showPluginHealth(healthName_); });

            // plugin load PATH|NAME [--config FILE] [--dry-run]
            auto* load = plugin->add_subcommand("load", "Load a plugin by path or name");
            load->add_option("path_or_name", loadArg_, "Plugin path or registered name")
                ->required();
            load->add_option("--config", configFile_,
                             "Configuration JSON/TOML for init (optional)");
            load->add_flag("--dry-run", dryRun_, "Scan only; do not initialize");
            load->callback([this]() { loadPlugin(loadArg_, configFile_, dryRun_); });

            // plugin unload NAME
            auto* unload = plugin->add_subcommand("unload", "Unload a plugin by name");
            unload->add_option("name", unloadName_, "Plugin name")->required();
            unload->callback([this]() { unloadPlugin(unloadName_); });

            // plugin trust (add/list/remove/reset/status)
            auto* trust = plugin->add_subcommand("trust", "Manage plugin trust policy");
            trust->require_subcommand(1);

            trust->add_subcommand("add", "Trust a plugin directory or file")
                ->add_option("path", trustPath_, "Path to trust")
                ->required();
            trust->get_subcommand("add")->callback([this]() { trustAdd(trustPath_); });

            trust->add_subcommand("list", "List trusted plugin paths")
                ->add_flag("--details", trustDetails_,
                           "Show trust file, defaults, strict mode, and effective roots");
            trust->get_subcommand("list")->callback([this]() { trustList(trustDetails_); });

            trust->add_subcommand("remove", "Remove a trusted plugin path")
                ->add_option("path", untrustPath_, "Path to remove")
                ->required();
            trust->get_subcommand("remove")->callback([this]() { trustRemove(untrustPath_); });

            trust->add_subcommand("reset", "Remove all persisted trusted plugin paths")
                ->callback([this]() { trustReset(); });

            trust->add_subcommand("status", "Show trust/discovery defaults and overrides")
                ->callback([this]() { trustStatus(); });

            // plugin install
            auto* install =
                plugin->add_subcommand("install", "Install plugin from repository or URL");
            install->add_option("source", installSrc_, "Plugin name[@version] or URL")->required();
            install->add_option("--dir", installDir_,
                                "Installation directory (default: ~/.local/lib/yams/plugins)");
            install->add_flag("--force,-f", installForce_, "Force reinstall if already installed");
            install->add_flag("--no-trust", installNoTrust_, "Don't add to trust list");
            install->add_flag("--no-load", installNoLoad_, "Don't load plugin after install");
            install->add_flag("--dry-run", installDryRun_, "Preview only, don't install");
            install->add_option("--checksum", installChecksum_,
                                "Expected sha256:<hex> digest of the plugin archive (required "
                                "for URL installs or when the repository publishes none; must "
                                "match the repository's when both exist)");
            install->callback([this]() { installPlugin(); });

            // plugin repo (remote repository commands)
            auto* repo = plugin->add_subcommand("repo", "Query plugin repository");
            repo->require_subcommand(1);

            // plugin repo list
            auto* repoList = repo->add_subcommand("list", "List available plugins in repository");
            repoList->add_option("--filter", repoFilter_, "Filter plugins by name or interface");
            repoList->callback([this]() { repoListPlugins(); });

            // plugin repo info
            auto* repoInfo = repo->add_subcommand("info", "Show plugin details from repository");
            repoInfo->add_option("name", repoPluginName_, "Plugin name")->required();
            repoInfo->add_option("--version", repoVersion_, "Specific version (default: latest)");
            repoInfo->callback([this]() { repoShowInfo(); });

            // plugin repo versions
            auto* repoVersions = repo->add_subcommand("versions", "List available versions");
            repoVersions->add_option("name", repoPluginName_, "Plugin name")->required();
            repoVersions->callback([this]() { repoShowVersions(); });

            // plugin uninstall
            auto* uninstall = plugin->add_subcommand("uninstall", "Uninstall a plugin");
            uninstall->add_option("name", uninstallName_, "Plugin name")->required();
            uninstall->add_flag("--keep-trust", uninstallKeepTrust_, "Keep in trust list");
            uninstall->callback([this]() { uninstallPlugin(); });

            // plugin update
            auto* update = plugin->add_subcommand("update", "Update plugins to latest version");
            update->add_option("name", updateName_, "Plugin name (empty = check all)");
            update->add_flag("--all,-a", updateAll_, "Update all installed plugins");
            update->add_option("--checksum", updateChecksum_,
                               "Expected sha256:<hex> digest of the new archive (single named "
                               "plugin only; required when the repository publishes none; must "
                               "match the repository's when both exist)");
            update->callback([this]() { updatePlugins(); });
        };

        auto* plugin = app.add_subcommand(getName(), getDescription());
        plugin->alias("plugins");
        register_subs(plugin);
    }

    Result<void> execute() override { return Result<void>(); }

private:
    void listPlugins();
    void showPluginInfo(const std::string& name);
    void showPluginHealth(const std::string& name);
    void scanPlugins(const std::string& dir, const std::string& target);
    void loadPlugin(const std::string& arg, const std::string& cfg, bool dryRun);
    Result<void> autoLoadInstalledPlugin(const std::filesystem::path& pluginPath);
    void unloadPlugin(const std::string& name);
    void trustList(bool details = false);
    void trustAdd(const std::string& path);
    void trustRemove(const std::string& path);
    void trustReset();
    void trustStatus();

    // New install/repo methods
    void installPlugin();
    void uninstallPlugin();
    void updatePlugins();
    void repoListPlugins();
    void repoShowInfo();
    void repoShowVersions();

    YamsCLI* cli_{nullptr};
    // Persistent option storage to avoid dangling references in callbacks
    std::string searchIndexPath_;
    std::string scanDir_;
    std::string scanTarget_;
    std::string infoName_;
    std::string healthName_;
    std::string loadArg_;
    std::string configFile_;
    bool dryRun_{false};
    std::string unloadName_;
    std::string trustPath_;
    std::string untrustPath_;
    bool trustDetails_{false};
    std::string installSrc_;
    bool verboseList_{false};

    // Install options
    std::string installDir_;
    bool installForce_{false};
    bool installNoTrust_{false};
    bool installNoLoad_{false};
    bool installDryRun_{false};
    std::string installChecksum_;

    // Repo options
    std::string repoFilter_;
    std::string repoPluginName_;
    std::string repoVersion_;

    // Uninstall options
    std::string uninstallName_;
    bool uninstallKeepTrust_{false};

    // Update options
    std::string updateName_;
    bool updateAll_{false};
    std::string updateChecksum_;
};

// Factory
std::unique_ptr<ICommand> createPluginCommand() {
    return std::make_unique<PluginCommand>();
}

} // namespace yams::cli

namespace yams::cli {

namespace {

[[noreturn]] void failDaemonAcquire(const char* actionLabel, const yams::Error& err) {
    if (yams::cli::is_transport_failure(err)) {
        yams::cli::failCommand(err, actionLabel);
    }
    yams::cli::failCommand(err, "Failed to acquire daemon client");
}

} // namespace

void PluginCommand::listPlugins() {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.enableChunkedResponses = false;
        cfg.requestTimeout = std::chrono::milliseconds(5000); // Fast timeout for simple list
        cfg.autoStart = false;
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin list", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;

        // Simple case: just get status with provider list (fast path)
        yams::daemon::StatusRequest sreq;
        sreq.detailed = true; // Need providers list
        auto sres = yams::cli::run_result<StatusResponse>(client.call(sreq),
                                                          std::chrono::milliseconds(5000));
        if (!sres) {
            failCommand(sres.error(), "Plugin list");
        }

        const bool jsonOut = cli_ && cli_->getJsonOutput();
        const auto& st = sres.value();
        if (st.providers.empty()) {
            if (jsonOut) {
                nlohmann::json out = {{"plugins", nlohmann::json::array()}};
                if (verboseList_ && !st.skippedPlugins.empty()) {
                    nlohmann::json skipped = nlohmann::json::array();
                    for (const auto& sp : st.skippedPlugins) {
                        skipped.push_back({{"path", sp.path}, {"reason", sp.reason}});
                    }
                    out["skipped"] = std::move(skipped);
                }
                std::cout << out.dump(2) << "\n";
            } else {
                std::cout << "Loaded plugins (0):\n";
                if (verboseList_ && !st.skippedPlugins.empty()) {
                    std::cout << "\nSkipped plugins (" << st.skippedPlugins.size() << "):\n";
                    for (const auto& sp : st.skippedPlugins) {
                        std::cout << "  - " << sp.path << ": " << sp.reason << "\n";
                    }
                }
            }
            return;
        }

        // Build interface map only when verbose (requires slower GetStats call)
        std::map<std::string, std::vector<std::string>> ifaceMap;
        if (verboseList_) {
            GetStatsRequest greq;
            greq.detailed = true;
            auto gres = yams::cli::run_result<GetStatsResponse>(client.call(greq),
                                                                std::chrono::milliseconds(10000));
            if (gres) {
                auto it = gres.value().additionalStats.find("plugins_json");
                if (it != gres.value().additionalStats.end()) {
                    try {
                        nlohmann::json pj = nlohmann::json::parse(it->second, nullptr, false);
                        if (!pj.is_discarded()) {
                            for (const auto& rec : pj) {
                                auto name = rec.value("name", std::string{});
                                if (!name.empty() && rec.contains("interfaces")) {
                                    std::vector<std::string> v;
                                    for (const auto& s : rec["interfaces"]) {
                                        if (s.is_string())
                                            v.push_back(s.get<std::string>());
                                    }
                                    if (!v.empty())
                                        ifaceMap[name] = std::move(v);
                                }
                            }
                        }
                    } catch (const std::exception& e) {
                        spdlog::debug("Failed to parse plugin interface stats JSON: {}", e.what());
                    }
                }
            }
        }

        if (jsonOut) {
            nlohmann::json plugins = nlohmann::json::array();
            for (const auto& p : st.providers) {
                nlohmann::json rec = {
                    {"name", p.name},
                    {"ready", p.ready},
                    {"degraded", p.degraded},
                    {"provider", p.isProvider},
                    {"models_loaded", p.modelsLoaded},
                };
                if (!p.error.empty()) {
                    rec["error"] = p.error;
                }
                if (auto itf = ifaceMap.find(p.name);
                    itf != ifaceMap.end() && !itf->second.empty()) {
                    rec["interfaces"] = itf->second;
                }
                plugins.push_back(std::move(rec));
            }
            nlohmann::json out = {{"plugins", std::move(plugins)}};
            if (verboseList_ && !st.skippedPlugins.empty()) {
                nlohmann::json skipped = nlohmann::json::array();
                for (const auto& sp : st.skippedPlugins) {
                    skipped.push_back({{"path", sp.path}, {"reason", sp.reason}});
                }
                out["skipped"] = std::move(skipped);
            }
            std::cout << out.dump(2) << "\n";
            return;
        }

        std::cout << "Loaded plugins (" << st.providers.size() << "):\n";
        for (const auto& p : st.providers) {
            std::cout << "  - " << p.name;
            if (verboseList_) {
                if (p.isProvider)
                    std::cout << " [provider]";
                if (!p.ready)
                    std::cout << " [not-ready]";
                if (p.degraded)
                    std::cout << " [degraded]";
                if (p.modelsLoaded > 0)
                    std::cout << " models=" << p.modelsLoaded;
                if (!p.error.empty())
                    std::cout << " error=\"" << p.error << "\"";
                auto itf = ifaceMap.find(p.name);
                if (itf != ifaceMap.end() && !itf->second.empty()) {
                    std::cout << " interfaces=";
                    for (size_t i = 0; i < itf->second.size(); ++i) {
                        if (i)
                            std::cout << ",";
                        std::cout << itf->second[i];
                    }
                }
            }
            std::cout << "\n";
        }

        // When verbose, show skipped plugin diagnostics if present
        if (verboseList_ && !st.skippedPlugins.empty()) {
            std::cout << "\nSkipped plugins (" << st.skippedPlugins.size() << "):\n";
            for (const auto& sp : st.skippedPlugins) {
                std::cout << "  - " << sp.path << ": " << sp.reason << "\n";
            }
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin list");
    }
}

void PluginCommand::showPluginInfo(const std::string& name) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.enableChunkedResponses = false;
        cfg.requestTimeout = std::chrono::milliseconds(10000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin info", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;

        // First try StatusResponse which has typed provider info
        StatusRequest sreq;
        sreq.detailed = true;
        auto sres = yams::cli::run_result<StatusResponse>(client.call(sreq),
                                                          std::chrono::milliseconds(10000));

        // Also get stats for extended plugin info (interfaces, path, etc.)
        GetStatsRequest greq;
        greq.detailed = true;
        auto gres = yams::cli::run_result<GetStatsResponse>(client.call(greq),
                                                            std::chrono::milliseconds(10000));
        if (!sres && !gres) {
            failCommand(sres.error(), "Plugin info");
        }

        // Build combined info from both sources
        nlohmann::json pluginInfo;
        bool found = false;

        // Check StatusResponse.providers first (authoritative for loaded plugins)
        if (sres && !sres.value().providers.empty()) {
            for (const auto& p : sres.value().providers) {
                if (p.name == name) {
                    found = true;
                    pluginInfo["name"] = p.name;
                    pluginInfo["ready"] = p.ready;
                    pluginInfo["degraded"] = p.degraded;
                    if (!p.error.empty())
                        pluginInfo["error"] = p.error;
                    if (p.isProvider) {
                        pluginInfo["provider"] = true;
                        pluginInfo["models_loaded"] = p.modelsLoaded;
                    }
                    if (!p.interfaces.empty()) {
                        pluginInfo["interfaces"] = p.interfaces;
                    }
                    if (!p.capabilities.empty()) {
                        pluginInfo["capabilities"] = p.capabilities;
                    }
                    break;
                }
            }
        }

        // Enrich with plugins_json data (has path, interfaces, type)
        if (gres) {
            auto it = gres.value().additionalStats.find("plugins_json");
            if (it != gres.value().additionalStats.end()) {
                nlohmann::json pj = nlohmann::json::parse(it->second, nullptr, false);
                if (!pj.is_discarded()) {
                    for (const auto& rec : pj) {
                        if (rec.value("name", std::string()) == name) {
                            if (!found) {
                                // Use plugins_json as primary source if not in providers
                                pluginInfo = rec;
                                found = true;
                            } else {
                                // Merge additional fields from plugins_json
                                if (rec.contains("path"))
                                    pluginInfo["path"] = rec["path"];
                                if (rec.contains("type"))
                                    pluginInfo["type"] = rec["type"];
                                if (rec.contains("interfaces"))
                                    pluginInfo["interfaces"] = rec["interfaces"];
                            }
                            break;
                        }
                    }
                }
            }
        }

        if (found) {
            std::cout << pluginInfo.dump(2) << "\n";
        } else {
            if (sres) {
                plugin::print_loaded_plugins_hint(sres.value().providers, std::cerr);
            }
            failCommand(Error{ErrorCode::NotFound, "Plugin not found: " + name}, "Plugin info");
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin info");
    }
}

void PluginCommand::showPluginHealth(const std::string& name) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.enableChunkedResponses = false;
        // Use shorter timeout for health check - it uses cached daemon metrics
        cfg.requestTimeout = std::chrono::milliseconds(5000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin health", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;

        // Get StatusResponse which has typed provider info (uses cached metrics - non-blocking)
        StatusRequest sreq;
        sreq.detailed = true;
        auto sres = yams::cli::run_result<StatusResponse>(client.call(sreq),
                                                          std::chrono::milliseconds(5000));
        if (!sres) {
            failCommand(sres.error(), "Plugin health");
        }

        const bool jsonOut = cli_ && cli_->getJsonOutput();
        const auto& status = sres.value();
        if (status.providers.empty()) {
            if (!name.empty()) {
                failCommand(Error{ErrorCode::NotFound, "Plugin not found: " + name},
                            "Plugin health");
            }
            if (jsonOut) {
                std::cout << nlohmann::json{{"plugins", nlohmann::json::array()}}.dump(2) << "\n";
            } else {
                std::cout << "No plugins loaded.\n";
            }
            return;
        }

        // Also get stats for extended plugin info (interfaces, type) - uses cached metrics
        GetStatsRequest greq;
        greq.detailed = true;
        auto gres = yams::cli::run_result<GetStatsResponse>(client.call(greq),
                                                            std::chrono::milliseconds(5000));

        // Build interface map from plugins_json
        std::map<std::string, std::vector<std::string>> ifaceMap;
        std::map<std::string, std::string> typeMap;
        if (gres) {
            auto it = gres.value().additionalStats.find("plugins_json");
            if (it != gres.value().additionalStats.end()) {
                nlohmann::json pj = nlohmann::json::parse(it->second, nullptr, false);
                if (!pj.is_discarded()) {
                    for (const auto& rec : pj) {
                        auto pname = rec.value("name", std::string{});
                        if (!pname.empty()) {
                            if (rec.contains("interfaces")) {
                                std::vector<std::string> v;
                                for (const auto& s : rec["interfaces"]) {
                                    if (s.is_string())
                                        v.push_back(s.get<std::string>());
                                }
                                if (!v.empty())
                                    ifaceMap[pname] = std::move(v);
                            }
                            if (rec.contains("type"))
                                typeMap[pname] = rec["type"].get<std::string>();
                        }
                    }
                }
            }
        }

        bool found = false;
        nlohmann::json healthJson = nlohmann::json::array();
        for (const auto& p : status.providers) {
            // Filter by name if provided
            if (!name.empty() && p.name != name)
                continue;

            found = true;
            if (jsonOut) {
                nlohmann::json rec = {
                    {"name", p.name},
                    {"status",
                     (p.ready && !p.degraded) ? "OK" : (p.degraded ? "DEGRADED" : "NOT_READY")},
                    {"ready", p.ready},
                    {"degraded", p.degraded},
                };
                if (auto tit = typeMap.find(p.name); tit != typeMap.end()) {
                    rec["type"] = tit->second;
                }
                if (p.isProvider) {
                    rec["role"] = "model_provider";
                    rec["models_loaded"] = p.modelsLoaded;
                }
                if (auto iit = ifaceMap.find(p.name);
                    iit != ifaceMap.end() && !iit->second.empty()) {
                    rec["interfaces"] = iit->second;
                }
                if (!p.error.empty()) {
                    rec["error"] = p.error;
                }
                healthJson.push_back(std::move(rec));
                continue;
            }
            std::cout << "Plugin: " << p.name << "\n";

            // Status indicator
            if (p.ready && !p.degraded) {
                std::cout << "  Status: OK\n";
            } else if (p.degraded) {
                std::cout << "  Status: DEGRADED\n";
            } else {
                std::cout << "  Status: NOT READY\n";
            }

            // Plugin type
            auto tit = typeMap.find(p.name);
            if (tit != typeMap.end()) {
                std::cout << "  Type: " << tit->second << "\n";
            }

            // Role
            if (p.isProvider) {
                std::cout << "  Role: model_provider\n";
                std::cout << "  Models loaded: " << p.modelsLoaded << "\n";
            }

            // Interfaces
            auto iit = ifaceMap.find(p.name);
            if (iit != ifaceMap.end() && !iit->second.empty()) {
                std::cout << "  Interfaces: ";
                for (size_t i = 0; i < iit->second.size(); ++i) {
                    if (i)
                        std::cout << ", ";
                    std::cout << iit->second[i];
                }
                std::cout << "\n";
            }

            // Error
            if (!p.error.empty()) {
                std::cout << "  Error: " << p.error << "\n";
            }

            std::cout << "\n";
        }

        if (jsonOut && (found || name.empty())) {
            std::cout << nlohmann::json{{"plugins", std::move(healthJson)}}.dump(2) << "\n";
            return;
        }

        if (!found && !name.empty()) {
            plugin::print_loaded_plugins_hint(status.providers, std::cerr);
            failCommand(Error{ErrorCode::NotFound, "Plugin not found: " + name}, "Plugin health");
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin health");
    }
}

} // namespace yams::cli

namespace yams::cli {

void PluginCommand::scanPlugins(const std::string& dir, const std::string& target) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin scan", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginScanRequest req;
        req.dir = dir;
        req.target = target;
        auto res = yams::cli::run_result<yams::daemon::PluginScanResponse>(
            client.call(req), std::chrono::milliseconds(15000));
        if (!res) {
            failCommand(res.error(), "Plugin scan");
        }
        const auto& r = res.value();
        if (cli_ && cli_->getJsonOutput()) {
            nlohmann::json plugins = nlohmann::json::array();
            for (const auto& pr : r.plugins) {
                nlohmann::json rec = {
                    {"name", pr.name},
                    {"version", pr.version},
                    {"abi_version", pr.abiVersion},
                    {"path", pr.path},
                };
                if (!pr.interfaces.empty()) {
                    rec["interfaces"] = pr.interfaces;
                }
                plugins.push_back(std::move(rec));
            }
            std::cout << nlohmann::json{{"plugins", std::move(plugins)}}.dump(2) << "\n";
            return;
        }
        std::cout << "Discovered plugins (" << r.plugins.size() << "):\n";
        for (const auto& pr : r.plugins) {
            std::cout << "  - " << pr.name << " v" << pr.version << " (ABI " << pr.abiVersion
                      << ")\n";
            std::cout << "    path: " << pr.path << "\n";
            if (!pr.interfaces.empty()) {
                std::cout << "    interfaces: ";
                for (size_t i = 0; i < pr.interfaces.size(); ++i) {
                    if (i)
                        std::cout << ", ";
                    std::cout << pr.interfaces[i];
                }
                std::cout << "\n";
            }
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin scan");
    }
}

Result<void> PluginCommand::autoLoadInstalledPlugin(const std::filesystem::path& pluginPath) {
    using namespace yams::daemon;

    ClientConfig cfg;
    if (cli_->hasExplicitDataDir()) {
        cfg.dataDir = cli_->getDataPath();
    }
    cfg.requestTimeout = std::chrono::milliseconds(20000);
    auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
        cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
    if (!leaseRes) {
        return leaseRes.error();
    }

    auto leaseHandle = std::move(leaseRes.value());
    auto& client = **leaseHandle;
    PluginLoadRequest req;
    req.pathOrName = pluginPath.string();
    req.dryRun = false;

    auto res = yams::cli::run_result<PluginLoadResponse>(client.call(req),
                                                         std::chrono::milliseconds(20000));
    if (!res) {
        return res.error();
    }
    if (!res.value().loaded) {
        return Error{ErrorCode::Unknown, res.value().message.empty()
                                             ? "Plugin install completed but daemon did not "
                                               "load the plugin"
                                             : res.value().message};
    }
    return {};
}

void PluginCommand::loadPlugin(const std::string& arg, const std::string& cfgJson, bool dryRun) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(20000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin load", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginLoadRequest req;
        req.pathOrName = arg;
        req.configJson = cfgJson;
        req.dryRun = dryRun;
        auto res = yams::cli::run_result<PluginLoadResponse>(client.call(req),
                                                             std::chrono::milliseconds(20000));
        if (!res) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(res.error(), statusFetcher, "Plugin load");
        }
        const auto& r = res.value();
        std::cout << (r.loaded ? "Loaded" : "Scanned") << ": " << r.record.name << " v"
                  << r.record.version << " (ABI " << r.record.abiVersion << ")\n";
        if (!r.message.empty())
            std::cout << "  note: " << r.message << "\n";
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin load");
    }
}

void PluginCommand::unloadPlugin(const std::string& name) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(10000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin unload", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginUnloadRequest req;
        req.name = name;
        auto res = yams::cli::run_result<SuccessResponse>(client.call(req),
                                                          std::chrono::milliseconds(10000));
        if (!res) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(res.error(), statusFetcher, "Plugin unload");
        }
        std::cout << "Unloaded: " << name << "\n";
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin unload");
    }
}

void PluginCommand::trustList(bool details) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin trust list", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginTrustListRequest req;
        auto res = yams::cli::run_result<PluginTrustListResponse>(client.call(req),
                                                                  std::chrono::milliseconds(15000));
        if (!res) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(res.error(), statusFetcher, "Plugin trust list");
        }
        const auto& r = res.value();
        const bool jsonOut = cli_ && cli_->getJsonOutput();
        if (jsonOut) {
            nlohmann::json out = {{"paths", r.paths}};
            if (details) {
                bool strictMode = false;
                auto cfgMap = yams::config::parse_simple_toml(yams::config::get_config_path());
                if (auto it = cfgMap.find("daemon.plugin_dir_strict"); it != cfgMap.end()) {
                    strictMode = yams::config::parse_bool(it->second, strictMode);
                }
                strictMode =
                    yams::config::read_env_bool("YAMS_PLUGIN_DIR_STRICT").valueOr(strictMode);

                std::vector<std::filesystem::path> defaultRoots;
                if (!strictMode) {
#ifdef _WIN32
                    defaultRoots.push_back(yams::config::get_data_dir() / "plugins");
#else
                    if (auto home = yams::config::getenv_optional("HOME")) {
                        defaultRoots.push_back(std::filesystem::path(*home) / ".local" / "lib" /
                                               "yams" / "plugins");
                    }
#ifdef __APPLE__
                    defaultRoots.push_back(std::filesystem::path("/opt/homebrew/lib/yams/plugins"));
#endif
                    defaultRoots.push_back(std::filesystem::path("/usr/local/lib/yams/plugins"));
                    defaultRoots.push_back(std::filesystem::path("/usr/lib/yams/plugins"));
#endif
#ifdef YAMS_INSTALL_PREFIX
                    defaultRoots.push_back(std::filesystem::path(YAMS_INSTALL_PREFIX) / "lib" /
                                           "yams" / "plugins");
#endif
                }
                defaultRoots = plugin::dedupePluginRoots(std::move(defaultRoots));
                nlohmann::json rootsJson = nlohmann::json::array();
                for (const auto& p : defaultRoots) {
                    rootsJson.push_back(p.string());
                }
                out["trust_file"] = yams::config::get_daemon_plugin_trust_file().string();
                out["legacy_trust_file"] = yams::config::get_legacy_plugin_trust_file().string();
                out["strict_mode"] = strictMode;
                out["default_roots"] = std::move(rootsJson);
            }
            std::cout << out.dump(2) << "\n";
            return;
        }
        std::cout << "Trusted plugin paths (" << r.paths.size() << "):\n";
        for (const auto& p : r.paths)
            std::cout << "  - " << p << "\n";

        if (details) {
            std::cout << "\nTrust file: " << yams::config::get_daemon_plugin_trust_file().string()
                      << "\n";
            std::cout << "Legacy trust file: "
                      << yams::config::get_legacy_plugin_trust_file().string() << "\n";

            bool strictMode = false;
            auto cfgMap = yams::config::parse_simple_toml(yams::config::get_config_path());
            if (auto it = cfgMap.find("daemon.plugin_dir_strict"); it != cfgMap.end()) {
                strictMode = yams::config::parse_bool(it->second, strictMode);
            }
            strictMode = yams::config::read_env_bool("YAMS_PLUGIN_DIR_STRICT").valueOr(strictMode);

            std::vector<std::filesystem::path> defaultRoots;
            if (!strictMode) {
#ifdef _WIN32
                defaultRoots.push_back(yams::config::get_data_dir() / "plugins");
#else
                if (auto home = yams::config::getenv_optional("HOME")) {
                    defaultRoots.push_back(std::filesystem::path(*home) / ".local" / "lib" /
                                           "yams" / "plugins");
                }
#ifdef __APPLE__
                defaultRoots.push_back(std::filesystem::path("/opt/homebrew/lib/yams/plugins"));
#endif
                defaultRoots.push_back(std::filesystem::path("/usr/local/lib/yams/plugins"));
                defaultRoots.push_back(std::filesystem::path("/usr/lib/yams/plugins"));
#endif
#ifdef YAMS_INSTALL_PREFIX
                defaultRoots.push_back(std::filesystem::path(YAMS_INSTALL_PREFIX) / "lib" / "yams" /
                                       "plugins");
#endif
            }
            defaultRoots = plugin::dedupePluginRoots(std::move(defaultRoots));

            std::cout << "Strict plugin-dir mode: " << (strictMode ? "on" : "off") << "\n";
            std::cout << "Default plugin roots (" << defaultRoots.size() << "):\n";
            for (const auto& p : defaultRoots) {
                std::cout << "  - " << p.string() << "\n";
            }
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin trust list");
    }
}

void PluginCommand::trustAdd(const std::string& path) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin trust add", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginTrustAddRequest req;
        req.path = path;
        auto res = yams::cli::run_result<SuccessResponse>(client.call(req),
                                                          std::chrono::milliseconds(15000));
        if (!res) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(res.error(), statusFetcher, "Plugin trust add");
        }
        std::cout << "Trusted: " << path
                  << " (scan/load queued in background; run 'yams plugin list' shortly)\n";
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin trust add");
    }
}

void PluginCommand::trustRemove(const std::string& path) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin trust remove", leaseRes.error());
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginTrustRemoveRequest req;
        req.path = path;
        auto res = yams::cli::run_result<SuccessResponse>(client.call(req),
                                                          std::chrono::milliseconds(15000));
        if (!res) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(res.error(), statusFetcher, "Plugin trust remove");
        }
        std::cout << "Untrusted: " << path << "\n";
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin trust remove");
    }
}

void PluginCommand::trustReset() {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            failDaemonAcquire("Plugin trust reset", leaseRes.error());
        }

        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;

        PluginTrustListRequest listReq;
        auto listRes = yams::cli::run_result<PluginTrustListResponse>(
            client.call(listReq), std::chrono::milliseconds(15000));
        if (!listRes) {
            auto statusFetcher = [&]() -> plugin::StatusResult {
                return yams::cli::run_result<yams::daemon::StatusResponse>(
                    client.status(), std::chrono::milliseconds(5000));
            };
            plugin::handle_plugin_rpc_error(listRes.error(), statusFetcher, "Plugin trust reset");
        }

        const auto& paths = listRes.value().paths;
        if (paths.empty()) {
            std::cout << "Trust list is already empty.\n";
            return;
        }

        std::size_t removed = 0;
        std::vector<std::string> failed;
        std::optional<Error> lastError;
        for (const auto& path : paths) {
            PluginTrustRemoveRequest req;
            req.path = path;
            auto rmRes = yams::cli::run_result<SuccessResponse>(client.call(req),
                                                                std::chrono::milliseconds(15000));
            if (rmRes) {
                ++removed;
            } else {
                failed.push_back(path);
                lastError = rmRes.error();
            }
        }

        std::cout << "Trust reset complete: removed " << removed << " path(s).\n";
        std::cout << "Note: default plugin roots may still be scanned unless strict mode is enabled"
                  << " (YAMS_PLUGIN_DIR_STRICT=1 or daemon.plugin_dir_strict=true).\n";
        if (!failed.empty()) {
            std::cerr << "Failed to remove " << failed.size() << " path(s):\n";
            for (const auto& p : failed) {
                std::cerr << "  - " << p << "\n";
            }
            failCommand(Error{lastError ? lastError->code : ErrorCode::InternalError,
                              "Failed to remove " + std::to_string(failed.size()) +
                                  " path(s); last error: " +
                                  (lastError ? lastError->message : std::string("unknown"))},
                        "Plugin trust reset");
        }
    } catch (const CLI::RuntimeError&) {
        throw;
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin trust reset");
    }
}

void PluginCommand::trustStatus() {
    using namespace yams::daemon;

    auto splitEnvPaths = [](const char* raw) {
        std::vector<std::string> out;
        if (!raw || !*raw) {
            return out;
        }
        std::string cur;
        for (char ch : std::string(raw)) {
            if (ch == ':' || ch == ';') {
                if (!cur.empty()) {
                    out.push_back(cur);
                    cur.clear();
                }
                continue;
            }
            cur.push_back(ch);
        }
        if (!cur.empty()) {
            out.push_back(cur);
        }
        return out;
    };

    auto cfgMap = yams::config::parse_simple_toml(yams::config::get_config_path());
    bool strictMode = false;
    if (auto it = cfgMap.find("daemon.plugin_dir_strict"); it != cfgMap.end()) {
        strictMode = yams::config::parse_bool(it->second, strictMode);
    }
    strictMode = yams::config::read_env_bool("YAMS_PLUGIN_DIR_STRICT").valueOr(strictMode);

    std::vector<std::filesystem::path> defaultRoots;
    if (!strictMode) {
#ifdef _WIN32
        defaultRoots.push_back(yams::config::get_data_dir() / "plugins");
#else
        if (auto home = yams::config::getenv_optional("HOME")) {
            defaultRoots.push_back(std::filesystem::path(*home) / ".local" / "lib" / "yams" /
                                   "plugins");
        }
#ifdef __APPLE__
        defaultRoots.push_back(std::filesystem::path("/opt/homebrew/lib/yams/plugins"));
#endif
        defaultRoots.push_back(std::filesystem::path("/usr/local/lib/yams/plugins"));
        defaultRoots.push_back(std::filesystem::path("/usr/lib/yams/plugins"));
#endif
#ifdef YAMS_INSTALL_PREFIX
        defaultRoots.push_back(std::filesystem::path(YAMS_INSTALL_PREFIX) / "lib" / "yams" /
                               "plugins");
#endif
    }
    defaultRoots = plugin::dedupePluginRoots(std::move(defaultRoots));

    std::set<std::string> effectiveRoots;
    for (const auto& p : defaultRoots) {
        effectiveRoots.insert(p.string());
    }

    std::vector<std::string> trustedPaths;
    try {
        ClientConfig cfg;
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
        if (leaseRes) {
            auto leaseHandle = std::move(leaseRes.value());
            auto& client = **leaseHandle;
            PluginTrustListRequest req;
            auto res = yams::cli::run_result<PluginTrustListResponse>(
                client.call(req), std::chrono::milliseconds(15000));
            if (res) {
                trustedPaths = res.value().paths;
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Failed to query plugin trust list for status: {}", e.what());
    }

    for (const auto& p : trustedPaths) {
        effectiveRoots.insert(p);
    }

    const auto envPluginDir = yams::config::getenv_optional("YAMS_PLUGIN_DIR");
    auto envPluginDirs = splitEnvPaths(envPluginDir ? envPluginDir->c_str() : nullptr);
    for (const auto& p : envPluginDirs) {
        effectiveRoots.insert(p);
    }

    std::cout << "Plugin trust/discovery status\n";
    std::cout << "Trust file: " << yams::config::get_daemon_plugin_trust_file().string() << "\n";
    std::cout << "Legacy trust file: " << yams::config::get_legacy_plugin_trust_file().string()
              << "\n";
    std::cout << "Strict plugin-dir mode: " << (strictMode ? "on" : "off") << "\n";

    const auto envPluginDirStrict = yams::config::getenv_optional("YAMS_PLUGIN_DIR_STRICT");
    const auto envDisableAbiPlugins = yams::config::getenv_optional("YAMS_DISABLE_ABI_PLUGINS");

    std::cout << "\nEnvironment overrides:\n";
    std::cout << "  YAMS_PLUGIN_DIR=" << (envPluginDir ? *envPluginDir : "(unset)") << "\n";
    std::cout << "  YAMS_PLUGIN_DIR_STRICT="
              << (envPluginDirStrict ? *envPluginDirStrict : "(unset)") << "\n";
    std::cout << "  YAMS_DISABLE_ABI_PLUGINS="
              << (envDisableAbiPlugins ? *envDisableAbiPlugins : "(unset)") << "\n";

    std::cout << "\nDefault plugin roots (" << defaultRoots.size() << "):\n";
    for (const auto& p : defaultRoots) {
        std::cout << "  - " << p.string() << "\n";
    }

    std::cout << "\nPersisted trusted roots (" << trustedPaths.size() << "):\n";
    for (const auto& p : trustedPaths) {
        std::cout << "  - " << p << "\n";
    }

    std::cout << "\nEffective scan roots (" << effectiveRoots.size() << "):\n";
    for (const auto& p : effectiveRoots) {
        std::cout << "  - " << p << "\n";
    }

    if (auto it = cfgMap.find("daemon.plugin_name_policy"); it != cfgMap.end()) {
        std::cout << "\nplugin_name_policy: " << it->second << "\n";
    }
}

void PluginCommand::installPlugin() {
    using namespace yams::plugins;

    try {
        // Create repository client and installer
        auto repoClient = makePluginRepoClient();
        auto installer = makePluginInstaller(
            std::shared_ptr<IPluginRepoClient>(repoClient.release()),
            installDir_.empty() ? std::filesystem::path{} : std::filesystem::path(installDir_));

        InstallOptions options;
        options.force = installForce_;
        options.autoTrust = !installNoTrust_;
        options.autoLoad = !installNoLoad_;
        options.dryRun = installDryRun_;
        if (!installChecksum_.empty()) {
            options.checksum = installChecksum_;
        }
        if (options.autoLoad) {
            options.loadAfterInstall = [this](const InstallResult& installResult) {
                return autoLoadInstalledPlugin(installResult.installedPath);
            };
        }

        // Progress callback
        options.onProgress = [](const InstallProgress& progress) {
            const char* stageNames[] = {"Querying",   "Downloading", "Verifying", "Extracting",
                                        "Installing", "Trusting",    "Loading",   "Complete"};
            int stageIdx = static_cast<int>(progress.stage);
            if (stageIdx >= 0 && stageIdx < 8) {
                std::cout << "\r[" << stageNames[stageIdx] << "] " << progress.message;
                if (progress.totalBytes > 0) {
                    std::cout << " (" << (progress.bytesDownloaded / 1024) << "/"
                              << (progress.totalBytes / 1024) << " KB)";
                }
                std::cout << std::flush;
                if (progress.stage == InstallProgress::Stage::Complete) {
                    std::cout << "\n";
                }
            }
        };

        auto result = installer->install(installSrc_, options);
        if (!result) {
            std::cout << "\n" << std::flush;
            failCommand(result.error(), "Installation");
        }

        const auto& r = result.value();
        if (installDryRun_) {
            std::cout << "\nDry run: would install " << r.pluginName << " v" << r.version << "\n";
            std::cout << "  Path: " << r.installedPath.string() << "\n";
            if (r.checksumRequired) {
                std::cout << "  Checksum: none published; the install will be refused unless "
                             "--checksum sha256:<hex> is supplied\n";
            } else {
                std::cout << "  Checksum: " << r.checksum << " (verified on install)\n";
            }
            return;
        }
        std::cout << "\nInstalled: " << r.pluginName << " v" << r.version << "\n";
        std::cout << "  Path: " << r.installedPath.string() << "\n";
        std::cout << "  Size: " << ui::format_bytes(r.sizeBytes) << "\n";
        std::cout << "  Checksum: " << r.checksum << "\n";
        if (r.wasUpgrade) {
            std::cout << "  Upgraded from: v" << r.previousVersion << "\n";
        }
        std::cout << "  Elapsed: " << r.elapsed.count() << " ms\n";

        if (!installNoLoad_) {
            if (r.autoLoadSucceeded) {
                std::cout << "  Load: auto-loaded into daemon\n";
            } else if (r.autoLoadAttempted) {
                std::cout << "  Load warning: " << r.autoLoadMessage << "\n";
                std::cout << "\nTo load the plugin, run: yams plugin load " << r.pluginName << "\n";
            }
        }
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Installation");
    }
}

void PluginCommand::uninstallPlugin() {
    using namespace yams::plugins;

    try {
        auto repoClient = makePluginRepoClient();
        auto installer =
            makePluginInstaller(std::shared_ptr<IPluginRepoClient>(repoClient.release()));

        auto result = installer->uninstall(uninstallName_, !uninstallKeepTrust_);
        exitOnError(result, "Uninstall");

        std::cout << "Uninstalled: " << uninstallName_ << "\n";
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Uninstall");
    }
}

void PluginCommand::updatePlugins() {
    using namespace yams::plugins;

    if (!updateChecksum_.empty() && (updateAll_ || updateName_.empty())) {
        failCommand(Error{ErrorCode::InvalidArgument,
                          "--checksum applies to one archive; name a single plugin and omit --all"},
                    "Update");
    }

    try {
        auto repoClient = makePluginRepoClient();
        auto installer =
            makePluginInstaller(std::shared_ptr<IPluginRepoClient>(repoClient.release()));

        // Check for updates
        auto updates = installer->checkUpdates(updateAll_ ? "" : updateName_);
        exitOnError(updates, "Failed to check for updates");

        if (updates.value().empty()) {
            std::cout << "All plugins are up to date.\n";
            return;
        }

        std::cout << "Available updates:\n";
        for (const auto& [name, version] : updates.value()) {
            auto currentVer = installer->installedVersion(name);
            std::string current =
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                (currentVer && currentVer.value()) ? *currentVer.value() : "unknown";
            std::cout << "  " << name << ": " << current << " -> " << version << "\n";
        }

        if (!updateAll_ && updateName_.empty()) {
            std::cout
                << "\nRun 'yams plugin update <name>' or 'yams plugin update --all' to update.\n";
            return;
        }

        // Perform updates
        size_t failed = 0;
        std::optional<Error> lastError;
        for (const auto& [name, version] : updates.value()) {
            std::cout << "\nUpdating " << name << " to v" << version << "...\n";

            InstallOptions options;
            options.force = true;
            options.version = version;
            if (!updateChecksum_.empty()) {
                options.checksum = updateChecksum_;
            }

            auto result = installer->install(name, options);
            if (!result) {
                std::cerr << "  Failed: " << result.error().message << "\n";
                ++failed;
                lastError = result.error();
            } else {
                std::cout << "  Updated successfully.\n";
            }
        }
        if (lastError) {
            failCommand(Error{lastError->code,
                              std::to_string(failed) +
                                  " plugin update(s) failed; last error: " + lastError->message},
                        "Update");
        }
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Update");
    }
}

void PluginCommand::repoListPlugins() {
    using namespace yams::plugins;

    try {
        auto repoClient = makePluginRepoClient();
        auto result = repoClient->list(repoFilter_);
        exitOnError(result, "Failed to list plugins");

        const auto& plugins = result.value();
        if (plugins.empty()) {
            std::cout << "No plugins found.\n";
            return;
        }

        std::cout << "Available plugins (" << plugins.size() << "):\n";
        for (const auto& p : plugins) {
            std::cout << "  " << p.name;
            if (!p.latestVersion.empty()) {
                std::cout << " v" << p.latestVersion;
            }
            if (!p.description.empty()) {
                std::cout << " - " << p.description;
            }
            if (!p.interfaces.empty()) {
                std::cout << "\n    interfaces: ";
                for (size_t i = 0; i < p.interfaces.size(); ++i) {
                    if (i)
                        std::cout << ", ";
                    std::cout << p.interfaces[i];
                }
            }
            if (p.downloads > 0) {
                std::cout << " [" << p.downloads << " downloads]";
            }
            std::cout << "\n";
        }
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin repository");
    }
}

void PluginCommand::repoShowInfo() {
    using namespace yams::plugins;

    try {
        auto repoClient = makePluginRepoClient();
        std::optional<std::string> version =
            repoVersion_.empty() ? std::nullopt : std::make_optional(repoVersion_);
        auto result = repoClient->get(repoPluginName_, version);
        exitOnError(result, "Failed to get plugin info");

        const auto& info = result.value();
        std::cout << "Plugin: " << info.name << "\n";
        std::cout << "  Version: " << info.version << "\n";
        if (!info.description.empty())
            std::cout << "  Description: " << info.description << "\n";
        if (!info.author.empty())
            std::cout << "  Author: " << info.author << "\n";
        if (!info.license.empty())
            std::cout << "  License: " << info.license << "\n";
        if (!info.interfaces.empty()) {
            std::cout << "  Interfaces: ";
            for (size_t i = 0; i < info.interfaces.size(); ++i) {
                if (i)
                    std::cout << ", ";
                std::cout << info.interfaces[i];
            }
            std::cout << "\n";
        }
        if (!info.platform.empty())
            std::cout << "  Platform: " << info.platform << "\n";
        if (!info.arch.empty())
            std::cout << "  Architecture: " << info.arch << "\n";
        std::cout << "  ABI Version: " << info.abiVersion << "\n";
        if (info.sizeBytes > 0)
            std::cout << "  Size: " << ui::format_bytes(info.sizeBytes) << "\n";
        if (!info.checksum.empty())
            std::cout << "  Checksum: " << info.checksum << "\n";
        if (!info.downloadUrl.empty())
            std::cout << "  Download URL: " << info.downloadUrl << "\n";
        if (info.downloads > 0)
            std::cout << "  Downloads: " << info.downloads << "\n";
        if (!info.publishedAt.empty())
            std::cout << "  Published: " << info.publishedAt << "\n";
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin repository");
    }
}

void PluginCommand::repoShowVersions() {
    using namespace yams::plugins;

    try {
        auto repoClient = makePluginRepoClient();
        auto result = repoClient->versions(repoPluginName_);
        exitOnError(result, "Failed to get versions");

        const auto& versions = result.value();
        if (versions.empty()) {
            std::cout << "No versions found for " << repoPluginName_ << ".\n";
            return;
        }

        std::cout << "Available versions for " << repoPluginName_ << ":\n";
        for (const auto& v : versions) {
            std::cout << "  " << v << "\n";
        }
    } catch (const CLI::RuntimeError&) {
        throw; // failCommand: propagate the exit code
    } catch (const std::exception& e) {
        failCommand(Error{ErrorCode::InternalError, e.what()}, "Plugin repository");
    }
}

} // namespace yams::cli
