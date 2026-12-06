#include <yams/cli/daemon_helpers.h>
#include <yams/cli/doctor/plugin_trust.h>
#include <yams/cli/plugin_util.h>
#include <yams/cli/result_helpers.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/daemon_client.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <system_error>

namespace yams::cli::doctor {

std::set<std::filesystem::path> PluginTrust::readTrusted() {
    return plugin::readTrustedRoots();
}

bool PluginTrust::resolveStrictPluginDirMode() {
    bool strictMode = false;
    try {
        auto cfg = yams::config::parse_simple_toml(yams::config::get_config_path());
        if (auto it = cfg.find("daemon.plugin_dir_strict"); it != cfg.end()) {
            strictMode = yams::config::parse_bool(it->second, strictMode);
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
    if (const auto envStrict = yams::config::getenv_optional("YAMS_PLUGIN_DIR_STRICT")) {
        strictMode = yams::config::parse_bool(*envStrict, strictMode);
    }
    return strictMode;
}

std::vector<std::filesystem::path>
PluginTrust::dedupeRoots(const std::vector<std::filesystem::path>& roots) {
    std::set<std::string> seen;
    std::vector<std::filesystem::path> unique;
    unique.reserve(roots.size());
    for (const auto& p : roots) {
        auto key = p.lexically_normal().string();
        if (seen.insert(key).second) {
            unique.push_back(p);
        }
    }
    return unique;
}

std::vector<std::filesystem::path> PluginTrust::getDefaultPluginRoots(bool strictMode) {
    if (strictMode) {
        return {};
    }
    return dedupeRoots(plugin::getPluginSearchDirs());
}

std::optional<std::vector<std::filesystem::path>>
PluginTrust::fetchTrustedRootsFromDaemon(YamsCLI* cli) {
    using namespace yams::daemon;
    try {
        ClientConfig cfg;
        if (cli && cli->hasExplicitDataDir()) {
            cfg.dataDir = cli->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(5000);
        auto leaseRes = yams::cli::acquire_cli_daemon_client_shared(cfg);
        if (!leaseRes) {
            return std::nullopt;
        }
        auto leaseHandle = std::move(leaseRes.value());
        auto& client = **leaseHandle;
        PluginTrustListRequest req;
        auto res = yams::cli::run_result<PluginTrustListResponse>(client.call(req),
                                                                  std::chrono::milliseconds(5000));
        if (!res) {
            return std::nullopt;
        }
        std::vector<std::filesystem::path> out;
        out.reserve(res.value().paths.size());
        for (const auto& p : res.value().paths) {
            out.emplace_back(p);
        }
        return out;
    } catch (...) {
        return std::nullopt;
    }
}

std::vector<TrustedRootCheck>
PluginTrust::assessTrustedRoots(const std::vector<std::filesystem::path>& trustedRoots,
                                bool strictMode,
                                const std::vector<std::filesystem::path>& defaultRoots) {
    namespace fs = std::filesystem;
    std::vector<TrustedRootCheck> checks;
    checks.reserve(trustedRoots.size());

    std::set<fs::path> defaultRootSet(defaultRoots.begin(), defaultRoots.end());
    std::error_code tempEc;
    fs::path tempRoot = fs::temp_directory_path(tempEc);
    std::set<fs::path> tempSet;
    if (!tempEc) {
        tempSet.insert(tempRoot);
    }

    for (const auto& root : trustedRoots) {
        TrustedRootCheck check;
        check.path = root;

        std::error_code ec;
        auto canonical = fs::weakly_canonical(root, ec);
        if (ec) {
            canonical = root.lexically_normal();
        }

        if (!fs::exists(root, ec) || ec) {
            check.issues.push_back("missing");
        }

        if (!tempSet.empty() && plugin::isPathTrusted(canonical, tempSet)) {
            check.issues.push_back("temporary-path");
        }

        {
            auto normalized = canonical.lexically_normal().string();
            std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            std::replace(normalized.begin(), normalized.end(), '\\', '/');
            if (normalized.find("/build/") != std::string::npos ||
                normalized.find("/builddir") != std::string::npos ||
                normalized.find("/cmake-build") != std::string::npos) {
                check.issues.push_back("build-artifact-path");
            }
        }

        if (!strictMode && !defaultRootSet.empty() &&
            plugin::isPathTrusted(canonical, defaultRootSet)) {
            check.issues.push_back("covered-by-default-root");
        }

        checks.push_back(std::move(check));
    }

    return checks;
}

bool PluginTrust::isTrustedPath(const std::filesystem::path& p,
                                const std::set<std::filesystem::path>& roots) {
    return plugin::isPathTrusted(p, roots);
}

std::optional<std::filesystem::path> PluginTrust::resolveByName(const std::string& name) {
    namespace fs = std::filesystem;
    std::error_code ec;

    for (const auto& dir : plugin::getPluginSearchDirs()) {
        if (!fs::exists(dir, ec) || !fs::is_directory(dir, ec)) {
            continue;
        }

        for (const auto& entry : fs::directory_iterator(dir, ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }

            const auto& path = entry.path();
            if (!plugin::hasPluginExtension(path)) {
                continue;
            }

            const std::string stem = path.stem().string();
            const std::string filename = path.filename().string();
            if (stem == name || filename == name || filename.find(name) != std::string::npos) {
                return path;
            }
        }
    }

    return std::nullopt;
}

std::optional<std::string> PluginTrust::findOnnxPlugin(const daemon::StatusResponse* daemonStatus) {
    namespace fs = std::filesystem;

    auto toLower = [](std::string s) {
        std::transform(s.begin(), s.end(), s.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return s;
    };

    if (daemonStatus) {
        for (const auto& provider : daemonStatus->providers) {
            const std::string lowerName = toLower(provider.name);
            if ((lowerName.find("onnx") != std::string::npos ||
                 lowerName.find("abimodelprovider") != std::string::npos) &&
                provider.ready && !provider.degraded) {
                return "daemon:" + provider.name;
            }
        }
    }

    const bool strictMode = resolveStrictPluginDirMode();
    std::vector<fs::path> roots;
    const auto trusted = readTrusted();
    roots.assign(trusted.begin(), trusted.end());
    if (!strictMode) {
        const auto defaults = getDefaultPluginRoots(false);
        roots.insert(roots.end(), defaults.begin(), defaults.end());
    }
    roots = dedupeRoots(roots);

    std::error_code ec;
    for (const auto& root : roots) {
        if (!fs::exists(root, ec) || ec) {
            continue;
        }
        if (fs::is_regular_file(root, ec)) {
            if (plugin::hasPluginExtension(root) &&
                toLower(root.filename().string()).find("yams_onnx_plugin") != std::string::npos) {
                return root.string();
            }
            continue;
        }
        if (!fs::is_directory(root, ec)) {
            continue;
        }
        for (const auto& entry : fs::directory_iterator(root, ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            const auto& path = entry.path();
            if (!plugin::hasPluginExtension(path)) {
                continue;
            }
            if (toLower(path.filename().string()).find("yams_onnx_plugin") != std::string::npos) {
                return path.string();
            }
        }
    }

    return std::nullopt;
}

} // namespace yams::cli::doctor
