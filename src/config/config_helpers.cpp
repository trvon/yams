#include <algorithm>
#include <array>
#include <charconv>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>

// pi-lens-ignore: fatal error
#include <spdlog/spdlog.h>

#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/detail/config_parse_utils.h>

#ifdef _WIN32
#if defined(__has_include)
#if __has_include(<process.h>)
#include <process.h>
#endif
#else
#include <process.h>
#endif
#include <shlobj.h>
#include <windows.h>
#else
#include <unistd.h> // For geteuid(), getpid(), getuid()
#if defined(__APPLE__)
#include <crt_externs.h>
#else
extern char** environ;
#endif
#endif

namespace yams::config {
namespace {

std::mutex& processEnvironmentMutex() {
    // Environment reads occur from process-lifetime singleton teardown paths. Keep this boundary
    // alive until process exit rather than depending on cross-translation-unit destruction order.
    static auto* mutex = new std::mutex();
    return *mutex;
}

struct EnvironmentLeaseRecord {
    std::string installedValue;
    std::optional<std::string> previousValue;
    std::optional<std::uint64_t> parent;
};

struct EnvironmentOwnershipState {
    std::optional<std::uint64_t> currentLease;
    std::unordered_map<std::uint64_t, EnvironmentLeaseRecord> leases;
};

unsigned char foldEnvironmentKeyByte(unsigned char byte) noexcept {
#ifdef _WIN32
    if (byte >= static_cast<unsigned char>('a') && byte <= static_cast<unsigned char>('z')) {
        return static_cast<unsigned char>(byte - static_cast<unsigned char>('a') +
                                          static_cast<unsigned char>('A'));
    }
#endif
    return byte;
}

struct EnvironmentKeyHash {
    using is_transparent = void;

    std::size_t operator()(std::string_view key) const noexcept {
#ifdef _WIN32
        constexpr std::size_t kOffsetBasis = sizeof(std::size_t) == 8
                                                 ? std::size_t{1469598103934665603ULL}
                                                 : std::size_t{2166136261U};
        constexpr std::size_t kPrime =
            sizeof(std::size_t) == 8 ? std::size_t{1099511628211ULL} : std::size_t{16777619U};
        std::size_t hash = kOffsetBasis;
        for (const unsigned char byte : key) {
            hash ^= foldEnvironmentKeyByte(byte);
            hash *= kPrime;
        }
        return hash;
#else
        return std::hash<std::string_view>{}(key);
#endif
    }
};

struct EnvironmentKeyEqual {
    using is_transparent = void;

    bool operator()(std::string_view left, std::string_view right) const noexcept {
        if (left.size() != right.size()) {
            return false;
        }
        return std::equal(left.begin(), left.end(), right.begin(), [](char lhs, char rhs) {
            return foldEnvironmentKeyByte(static_cast<unsigned char>(lhs)) ==
                   foldEnvironmentKeyByte(static_cast<unsigned char>(rhs));
        });
    }
};

using EnvironmentOwnershipMap = std::unordered_map<std::string, EnvironmentOwnershipState,
                                                   EnvironmentKeyHash, EnvironmentKeyEqual>;

EnvironmentOwnershipMap& processEnvironmentOwnership() {
    static auto* ownership = new EnvironmentOwnershipMap();
    return *ownership;
}

#ifdef _WIN32
using ExplicitEmptyEnvironmentSet =
    std::unordered_set<std::string, EnvironmentKeyHash, EnvironmentKeyEqual>;

ExplicitEmptyEnvironmentSet& explicitEmptyEnvironmentKeys() {
    static auto* keys = new ExplicitEmptyEnvironmentSet();
    return *keys;
}
#endif

std::uint64_t& processEnvironmentLeaseGeneration() {
    static auto* generation = new std::uint64_t{0};
    return *generation;
}

std::optional<std::size_t>& ownedLeaseFailureCountdown() {
    static auto* countdown = new std::optional<std::size_t>();
    return *countdown;
}

bool& ownedLeaseRestoreFailurePending() {
    static auto* pending = new bool{false};
    return *pending;
}

std::optional<std::string> environmentValueLocked(const char* key) {
#ifdef _WIN32
    // The CRT environment cannot hold an explicitly empty value: _putenv_s("KEY", "") removes
    // the variable, so std::getenv cannot distinguish empty from unset. Read through the Win32
    // environment instead. Win32 also collapses an explicit empty assignment to deletion, so
    // values written through this boundary use a process-local overlay to preserve that
    // distinction.
    DWORD required = GetEnvironmentVariableA(key, nullptr, 0);
    if (required == 0) {
        return explicitEmptyEnvironmentKeys().contains(key)
                   ? std::optional<std::string>{std::string{}}
                   : std::nullopt;
    }
    explicitEmptyEnvironmentKeys().erase(key);
    std::string buffer;
    for (;;) {
        buffer.resize(required);
        SetLastError(ERROR_SUCCESS);
        const DWORD copied = GetEnvironmentVariableA(key, buffer.data(), required);
        if (copied == 0) {
            if (GetLastError() == ERROR_ENVVAR_NOT_FOUND) {
                return std::nullopt;
            }
            buffer.clear();
            return buffer; // explicitly empty value
        }
        if (copied < required) {
            buffer.resize(copied);
            return buffer;
        }
        required = copied; // value grew between probe and copy — retry with the reported size
    }
#else
    // NOLINTNEXTLINE(concurrency-mt-unsafe): caller holds processEnvironmentMutex().
    const char* raw = std::getenv(key);
    if (raw == nullptr) {
        return std::nullopt;
    }
    return std::string{raw};
#endif
}

bool mutateEnvironmentLocked(const char* key, const char* value) noexcept {
#ifdef _WIN32
    // Authoritative Win32 write: SetEnvironmentVariableA distinguishes NULL (remove) from ""
    // (set empty), which the CRT environment cannot represent.
    if (!SetEnvironmentVariableA(key, value)) {
        return false;
    }
    if (value != nullptr && *value == '\0') {
        explicitEmptyEnvironmentKeys().insert(key);
    } else {
        explicitEmptyEnvironmentKeys().erase(key);
    }
    // Best-effort CRT sync so legacy std::getenv readers (e.g. sandbox_detection,
    // file_type_detector) stay coherent for representable values. _putenv_s removes on "" and
    // returns EINVAL on NULL, so empty and unset both collapse to removal in the CRT table —
    // matching those readers' treat-empty-as-unset semantics.
    (void)_putenv_s(key, value != nullptr ? value : "");
    return true;
#else
    if (value != nullptr) {
        // NOLINTNEXTLINE(concurrency-mt-unsafe): caller holds processEnvironmentMutex().
        return ::setenv(key, value, 1) == 0;
    }
    // NOLINTNEXTLINE(concurrency-mt-unsafe): caller holds processEnvironmentMutex().
    return ::unsetenv(key) == 0;
#endif
}

void warnEnvironmentOnce(const std::string& message) {
    static auto* warningMutex = new std::mutex();
    static auto* warnings = new std::unordered_set<std::string>();
    bool firstOccurrence = false;
    {
        std::lock_guard lock(*warningMutex);
        firstOccurrence = warnings->insert(message).second;
    }
    if (firstOccurrence) {
        spdlog::warn("{}", message);
    }
}

std::size_t findFlatTomlComment(std::string_view value) {
    char activeQuote = '\0';
    bool escaped = false;
    for (std::size_t i = 0; i < value.size(); ++i) {
        const char current = value[i];
        if (activeQuote == '"' && escaped) {
            escaped = false;
            continue;
        }
        if (activeQuote == '"' && current == '\\') {
            escaped = true;
            continue;
        }
        if (activeQuote != '\0') {
            if (current == activeQuote) {
                activeQuote = '\0';
            }
            continue;
        }
        if (current == '"' || current == '\'') {
            activeQuote = current;
        } else if (current == '#') {
            return i;
        }
    }
    return std::string_view::npos;
}

template <typename T, typename Parser>
ParsedEnvironmentValue<T> readTypedEnvironment(std::string_view key, std::string_view expected,
                                               Parser&& parser) {
    ParsedEnvironmentValue<T> result;
    const auto raw = getenv_optional(key);
    if (!raw || detail::trimView(*raw).empty()) {
        return result;
    }

    result.present = true;
    result.raw = *raw;
    result.value = parser(*raw);
    if (!result.value) {
        warnEnvironmentOnce("Ignoring invalid environment " + std::string(key) + "='" +
                            yams::common::sanitizeForTerminal(*raw) + "'; expected " +
                            std::string(expected));
    }
    return result;
}

} // namespace

std::optional<std::string> getenv_optional(std::string_view key) {
    const std::string name(key);
    std::lock_guard lock(processEnvironmentMutex());
    return environmentValueLocked(name.c_str());
}

std::optional<std::string> getenv_nonempty(std::string_view key) {
    const auto value = getenv_optional(key);
    return value && !value->empty() ? value : std::nullopt;
}

std::map<std::string, std::string> snapshot_environment_prefix(std::string_view prefix) {
    std::map<std::string, std::string> snapshot;
    std::lock_guard lock(processEnvironmentMutex());
    const auto append = [&](std::string_view entry) {
        const auto separator = entry.find('=');
        if (separator == std::string_view::npos) {
            return;
        }
        const auto name = entry.substr(0, separator);
        if (name.starts_with(prefix)) {
            snapshot.emplace(name, entry.substr(separator + 1));
        }
    };

#ifdef _WIN32
    char* environment = GetEnvironmentStringsA();
    if (environment == nullptr) {
        return snapshot;
    }
    for (const char* entry = environment; *entry != '\0'; entry += std::strlen(entry) + 1) {
        append(entry);
    }
    FreeEnvironmentStringsA(environment);
    for (const auto& name : explicitEmptyEnvironmentKeys()) {
        if (name.starts_with(prefix)) {
            snapshot.emplace(name, std::string{});
        }
    }
#else
#ifdef __APPLE__
    char** environment = *_NSGetEnviron();
#else
    char** environment = ::environ;
#endif
    if (environment != nullptr) {
        for (char** entry = environment; *entry != nullptr; ++entry) {
            append(*entry);
        }
    }
#endif
    return snapshot;
}

bool set_environment(const char* key, const char* value) noexcept {
    if (key == nullptr || *key == '\0') {
        return false;
    }
    try {
        std::lock_guard lock(processEnvironmentMutex());
        auto& ownership = processEnvironmentOwnership()[key];
        if (!mutateEnvironmentLocked(key, value)) {
            return false;
        }
        ownership.currentLease.reset();
        ownership.leases.clear();
        return true;
    } catch (...) {
        return false;
    }
}

std::optional<std::uint64_t> set_environment_owned(const char* key, const char* value) noexcept {
    if (key == nullptr || *key == '\0' || value == nullptr) {
        return std::nullopt;
    }
    try {
        std::lock_guard lock(processEnvironmentMutex());
        auto& failureCountdown = ownedLeaseFailureCountdown();
        if (failureCountdown) {
            if (*failureCountdown == 0) {
                failureCountdown.reset();
                return std::nullopt;
            }
            --*failureCountdown;
        }
        auto& ownership = processEnvironmentOwnership()[key];
        auto& generation = processEnvironmentLeaseGeneration();
        if (generation == std::numeric_limits<std::uint64_t>::max()) {
            return std::nullopt;
        }

        const auto previousValue = environmentValueLocked(key);
        auto parent = ownership.currentLease;
        if (parent) {
            const auto active = ownership.leases.find(*parent);
            if (active == ownership.leases.end() || !previousValue ||
                *previousValue != active->second.installedValue) {
                // A writer bypassed the shared boundary. Do not let an older lease later
                // overwrite that value after this new lease restores it.
                ownership.currentLease.reset();
                ownership.leases.clear();
                parent.reset();
            }
        }

        const auto token = generation + 1;
        const auto [lease, inserted] = ownership.leases.emplace(
            token, EnvironmentLeaseRecord{
                       .installedValue = value, .previousValue = previousValue, .parent = parent});
        if (!inserted) {
            return std::nullopt;
        }
        if (!mutateEnvironmentLocked(key, value)) {
            ownership.leases.erase(lease);
            return std::nullopt;
        }
        generation = token;
        ownership.currentLease = token;
        return token;
    } catch (...) {
        return std::nullopt;
    }
}

EnvironmentRestoreResult restore_environment_if_owned(const char* key,
                                                      std::uint64_t installedGeneration) noexcept {
    if (key == nullptr || *key == '\0') {
        return EnvironmentRestoreResult::Error;
    }
    try {
        std::lock_guard lock(processEnvironmentMutex());
        const auto state = processEnvironmentOwnership().find(std::string_view{key});
        if (state == processEnvironmentOwnership().end()) {
            return EnvironmentRestoreResult::OwnershipLost;
        }
        auto& ownership = state->second;
        const auto lease = ownership.leases.find(installedGeneration);
        if (lease == ownership.leases.end()) {
            return EnvironmentRestoreResult::OwnershipLost;
        }
        if (ownedLeaseRestoreFailurePending()) {
            ownedLeaseRestoreFailurePending() = false;
            ownership.currentLease.reset();
            ownership.leases.clear();
            return EnvironmentRestoreResult::Error;
        }
        if (ownership.currentLease != installedGeneration) {
            const auto child =
                std::find_if(ownership.leases.begin(), ownership.leases.end(),
                             [installedGeneration](const auto& candidate) {
                                 return candidate.second.parent == installedGeneration;
                             });
            if (child == ownership.leases.end()) {
                ownership.leases.erase(lease);
                return EnvironmentRestoreResult::OwnershipLost;
            }
            child->second.previousValue.swap(lease->second.previousValue);
            child->second.parent = lease->second.parent;
            ownership.leases.erase(lease);
            return EnvironmentRestoreResult::Released;
        }

        const auto currentValue = environmentValueLocked(key);
        if (!currentValue || *currentValue != lease->second.installedValue) {
            ownership.currentLease.reset();
            ownership.leases.clear();
            return EnvironmentRestoreResult::OwnershipLost;
        }
        if (!mutateEnvironmentLocked(key, lease->second.previousValue
                                              ? lease->second.previousValue->c_str()
                                              : nullptr)) {
            ownership.currentLease.reset();
            ownership.leases.clear();
            return EnvironmentRestoreResult::Error;
        }
        ownership.currentLease = lease->second.parent;
        ownership.leases.erase(lease);
        return EnvironmentRestoreResult::Restored;
    } catch (...) {
        return EnvironmentRestoreResult::Error;
    }
}

void testing_fail_owned_environment_lease_after(std::size_t successfulLeases) noexcept {
    try {
        std::lock_guard lock(processEnvironmentMutex());
        ownedLeaseFailureCountdown() = successfulLeases;
    } catch (...) {
        return;
    }
}

void testing_fail_owned_environment_restore_once() noexcept {
    try {
        std::lock_guard lock(processEnvironmentMutex());
        ownedLeaseRestoreFailurePending() = true;
    } catch (...) {
        return;
    }
}

std::string getenv_copy(const char* key) {
    const auto value = getenv_nonempty(key);
    return value.value_or(std::string{});
}

ParsedEnvironmentValue<bool> read_env_bool(std::string_view key) {
    return readTypedEnvironment<bool>(
        key, "one of 1/0, true/false, yes/no, on/off",
        [](std::string_view raw) { return detail::parseTomlBool(detail::trimView(raw)); });
}

ParsedEnvironmentValue<std::size_t> read_env_size(std::string_view key) {
    return readTypedEnvironment<std::size_t>(
        key, "a non-negative integer",
        [](std::string_view raw) { return detail::parseUnsignedIntegral<std::size_t>(raw); });
}

ParsedEnvironmentValue<int> read_env_int(std::string_view key) {
    return readTypedEnvironment<int>(key, "an integer", [](std::string_view raw) {
        return detail::parseSignedIntegral<int>(raw);
    });
}

ParsedEnvironmentValue<std::uint32_t> read_env_u32(std::string_view key) {
    return readTypedEnvironment<std::uint32_t>(key, "a uint32 integer", [](std::string_view raw) {
        return detail::parseUnsignedIntegral<std::uint32_t>(raw);
    });
}

ParsedEnvironmentValue<float> read_env_float(std::string_view key) {
    return readTypedEnvironment<float>(key, "a finite number", [](std::string_view raw) {
        const auto parsed = detail::parseDouble(raw);
        if (!parsed || *parsed > std::numeric_limits<float>::max() ||
            *parsed < std::numeric_limits<float>::lowest()) {
            return std::optional<float>{};
        }
        return std::optional<float>{static_cast<float>(*parsed)};
    });
}

ParsedEnvironmentValue<double> read_env_double(std::string_view key) {
    return readTypedEnvironment<double>(key, "a finite number", detail::parseDouble);
}

ParsedEnvironmentValue<std::chrono::milliseconds> read_env_milliseconds(std::string_view key) {
    return readTypedEnvironment<std::chrono::milliseconds>(
        key, "a non-negative integer number of milliseconds", [](std::string_view raw) {
            const auto parsed = detail::parseUnsignedIntegral<std::chrono::milliseconds::rep>(raw);
            return parsed ? std::optional{std::chrono::milliseconds{*parsed}}
                          : std::optional<std::chrono::milliseconds>{};
        });
}

VectorEnvironmentPolicy resolve_vector_environment(bool configuredEnabled) {
    constexpr std::array<std::string_view, 3> kDisableAliases{
        "YAMS_DISABLE_VECTORS", "YAMS_DISABLE_VECTOR", "YAMS_DISABLE_VECTOR_DB"};

    VectorEnvironmentPolicy policy;
    policy.enabled = configuredEnabled;
    bool sawFalse = false;
    for (const auto alias : kDisableAliases) {
        const auto parsed = read_env_bool(alias);
        if (parsed.invalid()) {
            policy.diagnostics.push_back("Ignoring invalid vector-disable alias " +
                                         std::string(alias) + "='" +
                                         yams::common::sanitizeForTerminal(parsed.raw) + "'");
            continue;
        }
        if (!parsed.value) {
            continue;
        }
        if (*parsed.value) {
            policy.disableSources.emplace_back(alias);
        } else {
            sawFalse = true;
        }
    }

    if (!policy.disableSources.empty()) {
        policy.enabled = false;
        if (sawFalse) {
            const std::string diagnostic =
                "Conflicting vector-disable aliases; a valid disable=true value wins";
            policy.diagnostics.push_back(diagnostic);
            warnEnvironmentOnce(diagnostic);
        }
    }
    return policy;
}

std::filesystem::path expand_tilde(const std::string& path) {
    if (!path.empty() && path[0] == '~') {
        if (const auto home = getenv_copy("HOME"); !home.empty()) {
            // path may be "~" (bare home) or "~/..." (relative to home).
            // path.substr(2) would throw std::out_of_range for a bare "~".
            if (path.size() >= 2 && (path[1] == '/' || path[1] == '\\')) {
                return std::filesystem::path(home) / path.substr(2);
            }
            if (path.size() == 1) {
                return std::filesystem::path(home);
            }
            // "~user" (non-home-directory tilde expansion) — not expanded.
        }
    }
    return path;
}

// Platform-specific directory helpers
std::filesystem::path get_config_dir() {
#ifdef _WIN32
    // Windows: Use APPDATA (roaming) for config that should sync
    if (const auto appData = getenv_copy("APPDATA"); !appData.empty()) {
        return std::filesystem::path(appData) / "yams";
    }
    // Fallback to USERPROFILE
    if (const auto userProfile = getenv_copy("USERPROFILE"); !userProfile.empty()) {
        return std::filesystem::path(userProfile) / "AppData" / "Roaming" / "yams";
    }
#else
    // Unix: Follow XDG Base Directory Specification
    if (const auto xdgConfig = getenv_copy("XDG_CONFIG_HOME"); !xdgConfig.empty()) {
        return std::filesystem::path(xdgConfig) / "yams";
    }
    if (const auto home = getenv_copy("HOME"); !home.empty()) {
        return std::filesystem::path(home) / ".config" / "yams";
    }
#endif
    // Last resort: current directory
    return std::filesystem::current_path() / ".yams";
}

static std::filesystem::path get_platform_data_dir() {
#ifdef _WIN32
    if (const auto localAppData = getenv_copy("LOCALAPPDATA"); !localAppData.empty()) {
        return std::filesystem::path(localAppData) / "yams";
    }
    if (const auto userProfile = getenv_copy("USERPROFILE"); !userProfile.empty()) {
        return std::filesystem::path(userProfile) / "AppData" / "Local" / "yams";
    }
#else
    if (const auto xdgData = getenv_copy("XDG_DATA_HOME"); !xdgData.empty()) {
        return std::filesystem::path(xdgData) / "yams";
    }
    if (const auto home = getenv_copy("HOME"); !home.empty()) {
        return std::filesystem::path(home) / ".local" / "share" / "yams";
    }
#endif
    return std::filesystem::current_path() / "yams_data";
}

std::filesystem::path get_data_dir() {
    auto resolved = resolve_runtime_paths();
    if (resolved) {
        return resolved.value().dataDir.value;
    }
    throw std::invalid_argument(resolved.error().message);
}

std::filesystem::path get_cache_dir() {
#ifdef _WIN32
    // Windows: Use LOCALAPPDATA\yams\cache
    if (const auto localAppData = getenv_copy("LOCALAPPDATA"); !localAppData.empty()) {
        return std::filesystem::path(localAppData) / "yams" / "cache";
    }
    // Fallback to USERPROFILE
    if (const auto userProfile = getenv_copy("USERPROFILE"); !userProfile.empty()) {
        return std::filesystem::path(userProfile) / "AppData" / "Local" / "yams" / "cache";
    }
#else
    // Unix: Follow XDG Base Directory Specification
    if (const auto xdgCache = getenv_copy("XDG_CACHE_HOME"); !xdgCache.empty()) {
        return std::filesystem::path(xdgCache) / "yams";
    }
    if (const auto home = getenv_copy("HOME"); !home.empty()) {
        return std::filesystem::path(home) / ".cache" / "yams";
    }
#endif
    // Last resort
    return std::filesystem::temp_directory_path() / "yams-cache";
}

std::filesystem::path get_runtime_dir() {
#ifdef _WIN32
    // Windows: Use LOCALAPPDATA for runtime (sockets, PIDs)
    // Note: Windows doesn't have XDG_RUNTIME_DIR equivalent, so we use LOCALAPPDATA
    if (const auto localAppData = getenv_copy("LOCALAPPDATA"); !localAppData.empty()) {
        return std::filesystem::path(localAppData) / "yams";
    }
    // Fallback to USERPROFILE
    if (const auto userProfile = getenv_copy("USERPROFILE"); !userProfile.empty()) {
        return std::filesystem::path(userProfile) / "AppData" / "Local" / "yams";
    }
#else
    // Unix: Use XDG_RUNTIME_DIR (typically /run/user/$UID)
    if (const auto xdgRuntime = getenv_copy("XDG_RUNTIME_DIR"); !xdgRuntime.empty()) {
        return std::filesystem::path(xdgRuntime) / "yams";
    }
    // Fallback to /tmp with user-specific subdirectory
    std::string tmpDir = "/tmp/yams-" + std::to_string(getuid());
    return std::filesystem::path(tmpDir);
#endif
    // Last resort
    return std::filesystem::temp_directory_path() / "yams-runtime";
}

std::filesystem::path get_state_dir() {
#ifdef _WIN32
    if (const auto localAppData = getenv_copy("LOCALAPPDATA"); !localAppData.empty()) {
        return std::filesystem::path(localAppData) / "yams" / "state";
    }
    if (const auto userProfile = getenv_copy("USERPROFILE"); !userProfile.empty()) {
        return std::filesystem::path(userProfile) / "AppData" / "Local" / "yams" / "state";
    }
#else
    if (const auto xdgState = getenv_copy("XDG_STATE_HOME"); !xdgState.empty()) {
        return std::filesystem::path(xdgState) / "yams";
    }
    if (const auto home = getenv_copy("HOME"); !home.empty()) {
        return std::filesystem::path(home) / ".local" / "state" / "yams";
    }
#endif
    return std::filesystem::temp_directory_path() / "yams-state";
}

namespace {

bool can_write_to_directory(const std::filesystem::path& dir) {
    namespace fs = std::filesystem;
    if (!fs::exists(dir)) {
        return false;
    }
#ifdef _WIN32
    const auto pid = _getpid();
    const auto testFile = dir / (".yams-test-" + std::to_string(pid));
    std::ofstream test(testFile);
    if (!test.good()) {
        return false;
    }
    test.close();
    std::error_code ec;
    fs::remove(testFile, ec);
    return true;
#else
    return ::access(dir.c_str(), W_OK | X_OK) == 0;
#endif
}

std::filesystem::path
resolve_default_socket_path(const std::optional<std::filesystem::path>& runtimeOverride) {
    namespace fs = std::filesystem;
    if (runtimeOverride && !runtimeOverride->empty()) {
        return *runtimeOverride / "yams-daemon.sock";
    }
#ifdef _WIN32
    if (const auto localAppData = getenv_copy("LOCALAPPDATA"); !localAppData.empty()) {
        const auto runtimeDir = fs::path(localAppData) / "yams";
        std::error_code error;
        yams::common::ensureDirectories(runtimeDir, error);
        if (!error && can_write_to_directory(runtimeDir)) {
            return runtimeDir / "yams-daemon.sock";
        }
    }
    return fs::temp_directory_path() / "yams-daemon.sock";
#else
    if (geteuid() == 0) {
        return fs::path("/var/run/yams-daemon.sock");
    }
    if (const auto xdgRuntime = getenv_copy("XDG_RUNTIME_DIR"); !xdgRuntime.empty()) {
        const fs::path runtimeDir(xdgRuntime);
        if (can_write_to_directory(runtimeDir)) {
            return runtimeDir / "yams-daemon.sock";
        }
    }
    return fs::path("/tmp") /
           ("yams-daemon-" + std::to_string(static_cast<unsigned long long>(getuid())) + ".sock");
#endif
}

std::filesystem::path
resolve_default_pid_path(const std::optional<std::filesystem::path>& runtimeOverride) {
    namespace fs = std::filesystem;
    if (runtimeOverride && !runtimeOverride->empty()) {
        return *runtimeOverride / "yams-daemon.pid";
    }
#ifdef _WIN32
    if (auto runtimeDir = get_daemon_runtime_dir();
        !runtimeDir.empty() && can_write_to_directory(runtimeDir)) {
        return runtimeDir / "yams-daemon.pid";
    }
    return fs::temp_directory_path() / "yams-daemon.pid";
#else
    if (geteuid() == 0) {
        return fs::path("/var/run/yams-daemon.pid");
    }
    if (auto runtimeDir = get_daemon_runtime_dir();
        !runtimeDir.empty() && can_write_to_directory(runtimeDir)) {
        return runtimeDir / "yams-daemon.pid";
    }
    return fs::path("/tmp") /
           ("yams-daemon-" + std::to_string(static_cast<unsigned long long>(getuid())) + ".pid");
#endif
}

} // namespace

std::filesystem::path get_daemon_runtime_dir() {
    auto runtimeDir = get_runtime_dir();
    std::error_code ec;
    yams::common::ensureDirectories(runtimeDir, ec);
    return runtimeDir;
}

std::filesystem::path get_daemon_status_file() {
    return get_daemon_runtime_dir() / "yams-daemon.status.json";
}

std::filesystem::path resolve_daemon_pid_file_path() {
    auto resolved = resolve_runtime_paths();
    if (resolved) {
        return resolved.value().pidFile.value;
    }
    throw std::invalid_argument(resolved.error().message);
}

std::filesystem::path get_daemon_plugin_trust_file() {
    if (const auto env = getenv_copy("YAMS_PLUGIN_TRUST_FILE"); !env.empty()) {
        return std::filesystem::path(env);
    }

    auto dataDir = resolve_data_dir_from_config();
    if (dataDir.empty()) {
        dataDir = get_data_dir();
    }
    return dataDir / "plugins.trust";
}

std::filesystem::path get_legacy_plugin_trust_file() {
    return get_config_dir() / "plugins_trust.txt";
}

std::string parse_config_value(const std::filesystem::path& config_path, const std::string& section,
                               const std::string& key) {
    const auto values = parse_simple_toml_cached(config_path);
    const auto qualifiedKey = section.empty() ? key : section + "." + key;
    if (const auto it = values->find(qualifiedKey); it != values->end()) {
        return it->second;
    }
    return {};
}

std::filesystem::path get_config_path(const std::string& override_path) {
    if (!override_path.empty()) {
        return std::filesystem::path(override_path);
    }
    // Compatibility override retained for ConfigResolver callers and older harnesses. A stale
    // compatibility path falls through to the canonical path instead of masking it.
    if (const auto compatibilityEnv = getenv_copy("YAMS_CONFIG_PATH"); !compatibilityEnv.empty()) {
        const auto compatibilityPath = expand_tilde(compatibilityEnv);
        std::error_code error;
        if (std::filesystem::exists(compatibilityPath, error) && !error) {
            return compatibilityPath;
        }
    }
    if (const auto configEnv = getenv_copy("YAMS_CONFIG"); !configEnv.empty()) {
        return expand_tilde(configEnv);
    }
    return get_config_dir() / "config.toml";
}

// Helper to look up a path-specific key from a parsed FlatTomlMap with tilde expansion.
static std::filesystem::path lookup_config_path_value(const FlatTomlMap& values,
                                                      std::string_view fullKey) {
    if (const auto it = values.find(fullKey); it != values.end() && !it->second.empty()) {
        return expand_tilde(it->second);
    }
    return {};
}

namespace {

bool paths_equal(const std::filesystem::path& lhs, const std::filesystem::path& rhs) {
    return lhs.lexically_normal() == rhs.lexically_normal();
}

ResolvedRuntimePath make_resolved_path(std::filesystem::path value, RuntimePathSource source,
                                       std::string sourceName) {
    return ResolvedRuntimePath{std::move(value), source, std::move(sourceName)};
}

std::string alias_conflict_message(std::string_view firstName,
                                   const std::filesystem::path& firstValue,
                                   std::string_view secondName,
                                   const std::filesystem::path& secondValue) {
    return "Conflicting runtime path aliases " + std::string(firstName) + "='" +
           firstValue.string() + "' and " + std::string(secondName) + "='" + secondValue.string() +
           "'";
}

} // namespace

Result<ResolvedRuntimePaths> resolve_runtime_paths(const RuntimePathOverrides& overrides) {
    ResolvedRuntimePaths resolved;

    if (overrides.configFile && !overrides.configFile->empty()) {
        resolved.configFile = make_resolved_path(expand_tilde(overrides.configFile->string()),
                                                 RuntimePathSource::Explicit, "explicit config");
    } else {
        const auto compatibilityConfig = getenv_copy("YAMS_CONFIG_PATH");
        const auto canonicalConfig = getenv_copy("YAMS_CONFIG");
        std::error_code compatibilityError;
        const bool compatibilityActive =
            !compatibilityConfig.empty() &&
            std::filesystem::exists(expand_tilde(compatibilityConfig), compatibilityError) &&
            !compatibilityError;
        const auto configSource = compatibilityActive || !canonicalConfig.empty()
                                      ? RuntimePathSource::Environment
                                      : RuntimePathSource::PlatformDefault;
        const auto configSourceName =
            compatibilityActive
                ? "YAMS_CONFIG_PATH"
                : (!canonicalConfig.empty() ? "YAMS_CONFIG" : "platform config default");
        const auto configPath = compatibilityActive
                                    ? expand_tilde(compatibilityConfig)
                                    : (!canonicalConfig.empty() ? expand_tilde(canonicalConfig)
                                                                : get_config_dir() / "config.toml");
        resolved.configFile = make_resolved_path(configPath, configSource, configSourceName);
    }

    const auto configValues = parse_simple_toml_cached(resolved.configFile.value);

    std::vector<std::pair<std::string, std::filesystem::path>> configuredDataPaths;
    const auto addConfiguredDataPath = [&](std::string section, std::string key) {
        const std::string qualified = section + "." + key;
        if (auto value = lookup_config_path_value(*configValues, qualified); !value.empty()) {
            configuredDataPaths.emplace_back(qualified, std::move(value));
        }
    };
    addConfiguredDataPath("core", "data_dir");
    addConfiguredDataPath("daemon", "data_dir");
    addConfiguredDataPath("daemon", "storage");
    addConfiguredDataPath("daemon", "storage_path");

    const auto explicitData = overrides.dataDir && !overrides.dataDir->empty();
    if (configuredDataPaths.size() > 1) {
        const auto& [firstName, firstValue] = configuredDataPaths.front();
        for (auto it = std::next(configuredDataPaths.begin()); it != configuredDataPaths.end();
             ++it) {
            if (!paths_equal(firstValue, it->second)) {
                const auto message =
                    alias_conflict_message(firstName, firstValue, it->first, it->second);
                if (!explicitData) {
                    return Error{ErrorCode::InvalidData, message};
                }
                resolved.diagnostics.push_back(message + " (ignored by explicit data path)");
            }
        }
    }

    const auto legacyStorage = getenv_copy("YAMS_STORAGE");
    const auto canonicalData = getenv_copy("YAMS_DATA_DIR");
    const bool dataEnvConflict = !legacyStorage.empty() && !canonicalData.empty() &&
                                 !paths_equal(legacyStorage, canonicalData);
    const bool configuredData = !configuredDataPaths.empty();
    if (dataEnvConflict) {
        const auto message =
            alias_conflict_message("YAMS_STORAGE", legacyStorage, "YAMS_DATA_DIR", canonicalData);
        if (!explicitData && !configuredData) {
            return Error{ErrorCode::InvalidData, message};
        }
        resolved.diagnostics.push_back(message + " (ignored by higher-precedence data path)");
    }

    if (explicitData) {
        resolved.dataDir = make_resolved_path(expand_tilde(overrides.dataDir->string()),
                                              RuntimePathSource::Explicit, "explicit data path");
    } else if (configuredData) {
        resolved.dataDir =
            make_resolved_path(configuredDataPaths.front().second, RuntimePathSource::ConfigFile,
                               configuredDataPaths.front().first);
    } else if (!canonicalData.empty()) {
        resolved.dataDir = make_resolved_path(expand_tilde(canonicalData),
                                              RuntimePathSource::Environment, "YAMS_DATA_DIR");
    } else if (!legacyStorage.empty()) {
        resolved.dataDir = make_resolved_path(expand_tilde(legacyStorage),
                                              RuntimePathSource::Environment, "YAMS_STORAGE");
    } else {
        resolved.dataDir = make_resolved_path(
            get_platform_data_dir(), RuntimePathSource::PlatformDefault, "platform data default");
    }

    const auto explicitRuntime = overrides.runtimeDir && !overrides.runtimeDir->empty();
    if (explicitRuntime) {
        resolved.runtimeDir =
            make_resolved_path(expand_tilde(overrides.runtimeDir->string()),
                               RuntimePathSource::Explicit, "explicit runtime path");
    } else {
        resolved.runtimeDir = make_resolved_path(
            get_runtime_dir(), RuntimePathSource::PlatformDefault, "platform runtime default");
    }

    const auto canonicalSocket = getenv_copy("YAMS_DAEMON_SOCKET");
    const auto compatibilitySocket = getenv_copy("YAMS_DAEMON_SOCKET_PATH");
    const bool explicitSocket = overrides.socketPath && !overrides.socketPath->empty();
    if (!canonicalSocket.empty() && !compatibilitySocket.empty() &&
        !paths_equal(canonicalSocket, compatibilitySocket)) {
        const auto message = alias_conflict_message("YAMS_DAEMON_SOCKET", canonicalSocket,
                                                    "YAMS_DAEMON_SOCKET_PATH", compatibilitySocket);
        if (!explicitSocket) {
            return Error{ErrorCode::InvalidData, message};
        }
        resolved.diagnostics.push_back(message + " (ignored by explicit socket path)");
    }

    if (explicitSocket) {
        resolved.socketPath =
            make_resolved_path(expand_tilde(overrides.socketPath->string()),
                               RuntimePathSource::Explicit, "explicit socket path");
    } else if (!canonicalSocket.empty()) {
        resolved.socketPath = make_resolved_path(
            expand_tilde(canonicalSocket), RuntimePathSource::Environment, "YAMS_DAEMON_SOCKET");
    } else if (!compatibilitySocket.empty()) {
        resolved.socketPath =
            make_resolved_path(expand_tilde(compatibilitySocket), RuntimePathSource::Environment,
                               "YAMS_DAEMON_SOCKET_PATH");
    } else if (auto configured = lookup_config_path_value(*configValues, "daemon.socket_path");
               !configured.empty()) {
        resolved.socketPath = make_resolved_path(
            std::move(configured), RuntimePathSource::ConfigFile, "daemon.socket_path");
    } else {
        resolved.socketPath = make_resolved_path(
            resolve_default_socket_path(explicitRuntime ? std::optional{resolved.runtimeDir.value}
                                                        : std::nullopt),
            RuntimePathSource::PlatformDefault, "platform socket default");
    }

    const bool explicitPid = overrides.pidFile && !overrides.pidFile->empty();
    if (explicitPid) {
        resolved.pidFile = make_resolved_path(expand_tilde(overrides.pidFile->string()),
                                              RuntimePathSource::Explicit, "explicit PID path");
    } else if (auto configured = lookup_config_path_value(*configValues, "daemon.pid_file");
               !configured.empty()) {
        resolved.pidFile = make_resolved_path(std::move(configured), RuntimePathSource::ConfigFile,
                                              "daemon.pid_file");
    } else {
        resolved.pidFile = make_resolved_path(
            resolve_default_pid_path(explicitRuntime ? std::optional{resolved.runtimeDir.value}
                                                     : std::nullopt),
            RuntimePathSource::PlatformDefault, "platform PID default");
    }

    return resolved;
}

ResolvedRuntimePaths resolve_shared_runtime_paths() {
    ResolvedRuntimePaths resolved;
    resolved.configFile =
        make_resolved_path(get_config_dir() / "config.toml", RuntimePathSource::PlatformDefault,
                           "platform config default");
    const auto configValues = parse_simple_toml_cached(resolved.configFile.value);

    resolved.dataDir = make_resolved_path(
        get_platform_data_dir(), RuntimePathSource::PlatformDefault, "platform data default");
    for (std::string_view qualified :
         {"core.data_dir", "daemon.data_dir", "daemon.storage", "daemon.storage_path"}) {
        if (auto value = lookup_config_path_value(*configValues, qualified); !value.empty()) {
            resolved.dataDir = make_resolved_path(std::move(value), RuntimePathSource::ConfigFile,
                                                  std::string(qualified));
            break;
        }
    }

    resolved.runtimeDir = make_resolved_path(get_runtime_dir(), RuntimePathSource::PlatformDefault,
                                             "platform runtime default");

    if (auto socket = lookup_config_path_value(*configValues, "daemon.socket_path");
        !socket.empty()) {
        resolved.socketPath = make_resolved_path(std::move(socket), RuntimePathSource::ConfigFile,
                                                 "daemon.socket_path");
    } else {
        resolved.socketPath =
            make_resolved_path(resolve_default_socket_path(std::nullopt),
                               RuntimePathSource::PlatformDefault, "platform socket default");
    }

    if (auto pid = lookup_config_path_value(*configValues, "daemon.pid_file"); !pid.empty()) {
        resolved.pidFile =
            make_resolved_path(std::move(pid), RuntimePathSource::ConfigFile, "daemon.pid_file");
    } else {
        resolved.pidFile =
            make_resolved_path(resolve_default_pid_path(std::nullopt),
                               RuntimePathSource::PlatformDefault, "platform PID default");
    }
    return resolved;
}

std::filesystem::path resolve_socket_path_from_config() {
    auto resolved = resolve_runtime_paths();
    if (resolved) {
        return resolved.value().socketPath.value;
    }
    throw std::invalid_argument(resolved.error().message);
}

std::filesystem::path resolve_pid_file_from_config() {
    auto resolved = resolve_runtime_paths();
    if (resolved) {
        return resolved.value().pidFile.value;
    }
    throw std::invalid_argument(resolved.error().message);
}

std::filesystem::path resolve_data_dir_from_config() {
    auto resolved = resolve_runtime_paths();
    if (resolved) {
        return resolved.value().dataDir.value;
    }
    throw std::invalid_argument(resolved.error().message);
}

std::string resolve_daemon_mode_from_config() {
    if (const auto env = getenv_copy("YAMS_EMBEDDED"); !env.empty()) {
        std::string value = env;
        trim(value);
        if (!value.empty()) {
            return value;
        }
    }

    const std::filesystem::path config_path = get_config_path();

    if (!config_path.empty()) {
        auto value = parse_config_value(config_path, "daemon", "mode");
        trim(value);
        return value;
    }

    return {};
}

std::vector<std::filesystem::path> parse_path_list(const std::string& raw) {
    std::vector<std::filesystem::path> out;
    if (raw.empty())
        return out;

    std::string s = raw;
    trim(s);
    if (s.empty())
        return out;

    // Strip surrounding brackets for TOML arrays
    if (s.front() == '[' && s.back() == ']') {
        s = s.substr(1, s.size() - 2);
    }

    char activeQuote = '\0';
    bool escaped = false;
    std::string item;
    const auto appendItem = [&] {
        trim(item);
        item = unquote_toml_value(item);
        if (!item.empty()) {
            out.emplace_back(expand_tilde(item));
        }
        item.clear();
    };
    for (const char current : s) {
        if (activeQuote == '"' && escaped) {
            item.push_back(current);
            escaped = false;
            continue;
        }
        if (activeQuote == '"' && current == '\\') {
            item.push_back(current);
            escaped = true;
            continue;
        }
        if (activeQuote != '\0') {
            item.push_back(current);
            if (current == activeQuote) {
                activeQuote = '\0';
            }
            continue;
        }
        if (current == '"' || current == '\'') {
            activeQuote = current;
            item.push_back(current);
        } else if (current == ',') {
            appendItem();
        } else {
            item.push_back(current);
        }
    }
    appendItem();

    return out;
}

// ============================================================================
// Full TOML config parsing and writing utilities
// ============================================================================

namespace {

struct CachedTomlEntry {
    std::uintmax_t fileSize{0};
    std::filesystem::file_time_type mtime{};
    std::shared_ptr<const FlatTomlMap> values;
};

std::mutex& tomlCacheMutex() {
    static auto* m = new std::mutex();
    return *m;
}

std::unordered_map<std::string, CachedTomlEntry>& tomlCacheMap() {
    static auto* cache = new std::unordered_map<std::string, CachedTomlEntry>();
    return *cache;
}

std::shared_ptr<const FlatTomlMap> emptyFlatMap() {
    static const auto kEmpty = std::make_shared<const FlatTomlMap>();
    return kEmpty;
}

FlatTomlMap readFlatConfigFromDisk(const std::filesystem::path& path) {
    FlatTomlMap config;
    std::ifstream file(path);
    if (!file) {
        return config;
    }

    std::string line;
    std::string currentSection;

    while (std::getline(file, line)) {
        trim(line);
        if (line.empty() || line[0] == '#') {
            continue;
        }
        if (line[0] == '[') {
            if (const size_t end = line.find(']'); end != std::string::npos) {
                currentSection = line.substr(1, end - 1);
                trim(currentSection);
                if (!currentSection.empty()) {
                    currentSection += ".";
                }
            }
            continue;
        }
        if (const size_t eq = line.find('='); eq != std::string::npos) {
            std::string key = line.substr(0, eq);
            std::string value = line.substr(eq + 1);
            trim(key);
            trim(value);
            if (const auto comment = findFlatTomlComment(value);
                comment != std::string_view::npos) {
                value.resize(comment);
                trim(value);
            }
            value = unquote_toml_value(std::move(value));
            config[currentSection + key] = std::move(value);
        }
    }
    return config;
}

} // namespace

void invalidate_toml_cache(const std::filesystem::path& path) noexcept {
    if (path.empty()) {
        return;
    }
    try {
        const std::string key = path.lexically_normal().string();
        std::lock_guard lock(tomlCacheMutex());
        tomlCacheMap().erase(key);
    } catch (...) {
    }
}

std::shared_ptr<const FlatTomlMap> parse_simple_toml_cached(const std::filesystem::path& path) {
    if (path.empty()) {
        return emptyFlatMap();
    }
    std::error_code ec;
    const auto preSize = std::filesystem::file_size(path, ec);
    if (ec) {
        invalidate_toml_cache(path);
        return emptyFlatMap();
    }
    const auto preMtime = std::filesystem::last_write_time(path, ec);
    if (ec) {
        invalidate_toml_cache(path);
        return emptyFlatMap();
    }

    const std::string cacheKey = path.lexically_normal().string();
    {
        std::lock_guard lock(tomlCacheMutex());
        auto& cache = tomlCacheMap();
        if (const auto it = cache.find(cacheKey);
            it != cache.end() && it->second.fileSize == preSize && it->second.mtime == preMtime &&
            it->second.values) {
            return it->second.values;
        }
    }

    auto parsed = std::make_shared<FlatTomlMap>(readFlatConfigFromDisk(path));

    // Post-read stat check prevents caching newly-written content under stale (size, mtime).
    std::error_code postEc;
    const auto postSize = std::filesystem::file_size(path, postEc);
    const auto postMtime =
        postEc ? std::filesystem::file_time_type{} : std::filesystem::last_write_time(path, postEc);
    if (!postEc && postSize == preSize && postMtime == preMtime) {
        std::lock_guard lock(tomlCacheMutex());
        auto& cache = tomlCacheMap();
        if (cache.size() >= 64) {
            cache.clear();
        }
        cache[cacheKey] = CachedTomlEntry{preSize, preMtime, parsed};
    }
    return parsed;
}

std::map<std::string, std::string> parse_simple_toml(const std::filesystem::path& path) {
    const auto cached = parse_simple_toml_cached(path);
    return std::map<std::string, std::string>(cached->begin(), cached->end());
}

DimensionConfig read_dimension_config(const std::filesystem::path& config_path) {
    DimensionConfig result{};
    const auto config = parse_simple_toml_cached(config_path);
    if (config->empty()) {
        return result;
    }

    if (const auto it = config->find("embeddings.embedding_dim"); it != config->end()) {
        result.embeddings = detail::parseUnsignedIntegral<size_t>(it->second);
    }
    if (const auto it = config->find("vector_database.embedding_dim"); it != config->end()) {
        result.vectorDb = detail::parseUnsignedIntegral<size_t>(it->second);
    }
    if (const auto it = config->find("vector_index.dimension"); it != config->end()) {
        result.index = detail::parseUnsignedIntegral<size_t>(it->second);
    }
    // Also check for typo variant
    if (!result.index) {
        if (const auto it = config->find("vector_index.dimenions"); it != config->end()) {
            result.index = detail::parseUnsignedIntegral<size_t>(it->second);
        }
    }

    return result;
}

bool write_dimension_config(const std::filesystem::path& config_path, size_t dim) {
    std::map<std::string, std::string> values;
    values["embeddings.embedding_dim"] = std::to_string(dim);
    values["vector_database.embedding_dim"] = std::to_string(dim);
    values["vector_index.dimension"] = std::to_string(dim);
    return write_config_values(config_path, values);
}

bool write_config_value(const std::filesystem::path& config_path, const std::string& key,
                        const std::string& value) {
    std::map<std::string, std::string> values;
    values[key] = value;
    return write_config_values(config_path, values);
}

namespace {

bool isDecimalInteger(std::string_view v) noexcept {
    if (v.empty()) {
        return false;
    }
    std::string_view digits = v;
    if (digits.front() == '-') {
        digits.remove_prefix(1);
    }
    if (digits.empty()) {
        return false;
    }
    for (const char c : digits) {
        if (c < '0' || c > '9') {
            return false;
        }
    }
    if (digits.size() > 1 && digits.front() == '0') {
        return false;
    }
    return detail::parseSignedIntegral<std::int64_t>(v).has_value();
}

bool isDecimalFloat(std::string_view v) {
    if (v.empty()) {
        return false;
    }
    std::size_t idx = 0;
    if (v[idx] == '-') {
        ++idx;
    }
    if (idx >= v.size()) {
        return false;
    }
    const std::size_t intStart = idx;
    while (idx < v.size() && v[idx] >= '0' && v[idx] <= '9') {
        ++idx;
    }
    const std::size_t intLen = idx - intStart;
    if (intLen == 0 || (intLen > 1 && v[intStart] == '0')) {
        return false;
    }
    if (idx >= v.size() || v[idx] != '.') {
        return false;
    }
    ++idx;
    const std::size_t fracStart = idx;
    while (idx < v.size() && v[idx] >= '0' && v[idx] <= '9') {
        ++idx;
    }
    if (idx == fracStart) {
        return false;
    }
    if (idx < v.size() && (v[idx] == 'e' || v[idx] == 'E')) {
        ++idx;
        if (idx < v.size() && (v[idx] == '+' || v[idx] == '-')) {
            ++idx;
        }
        const std::size_t expStart = idx;
        while (idx < v.size() && v[idx] >= '0' && v[idx] <= '9') {
            ++idx;
        }
        if (idx == expStart) {
            return false;
        }
    }
    if (idx != v.size()) {
        return false;
    }
    return detail::parseDouble(v).has_value();
}

bool isBalancedArray(std::string_view v) noexcept {
    if (v.size() < 2 || v.front() != '[' || v.back() != ']') {
        return false;
    }
    int depth = 0;
    char activeQuote = '\0';
    bool escaped = false;
    for (std::size_t i = 0; i < v.size(); ++i) {
        const char c = v[i];
        if (c == '\n' || c == '\r') {
            return false;
        }
        if (activeQuote == '"' && escaped) {
            escaped = false;
            continue;
        }
        if (activeQuote == '"' && c == '\\') {
            escaped = true;
            continue;
        }
        if (activeQuote != '\0') {
            if (c == activeQuote) {
                activeQuote = '\0';
            }
            continue;
        }
        if (c == '#') {
            return false;
        }
        if (c == '"' || c == '\'') {
            activeQuote = c;
            continue;
        }
        if (c == '[') {
            ++depth;
        } else if (c == ']') {
            --depth;
            if (depth < 0 || (depth == 0 && i + 1 < v.size())) {
                return false;
            }
        }
    }
    return activeQuote == '\0' && !escaped && depth == 0;
}

std::string formatConfigValue(std::string_view value) {
    if (value == "true" || value == "false" || isDecimalInteger(value) || isDecimalFloat(value) ||
        isBalancedArray(value)) {
        return std::string(value);
    }

    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('"');
    for (const char c : value) {
        switch (c) {
            case '\\':
                out += R"(\\)";
                break;
            case '"':
                out += R"(\")";
                break;
            case '\n':
                out += R"(\n)";
                break;
            case '\r':
                out += R"(\r)";
                break;
            case '\t':
                out += R"(\t)";
                break;
            default:
                out.push_back(c);
                break;
        }
    }
    out.push_back('"');
    return out;
}

int arrayBracketDelta(std::string_view text) noexcept {
    int delta = 0;
    char activeQuote = '\0';
    bool escaped = false;
    for (const char c : text) {
        if (activeQuote == '"' && escaped) {
            escaped = false;
            continue;
        }
        if (activeQuote == '"' && c == '\\') {
            escaped = true;
            continue;
        }
        if (activeQuote != '\0') {
            if (c == activeQuote) {
                activeQuote = '\0';
            }
            continue;
        }
        if (c == '"' || c == '\'') {
            activeQuote = c;
        } else if (c == '[') {
            ++delta;
        } else if (c == ']') {
            --delta;
        }
    }
    return delta;
}

std::vector<std::string> splitLinesPreserve(std::string_view text) {
    std::vector<std::string> lines;
    std::size_t pos = 0;
    while (pos < text.size()) {
        const std::size_t nl = text.find('\n', pos);
        if (nl == std::string_view::npos) {
            std::string_view line = text.substr(pos);
            if (!line.empty() && line.back() == '\r') {
                line.remove_suffix(1);
            }
            lines.emplace_back(line);
            break;
        }
        std::string_view line = text.substr(pos, nl - pos);
        if (!line.empty() && line.back() == '\r') {
            line.remove_suffix(1);
        }
        lines.emplace_back(line);
        pos = nl + 1;
    }
    return lines;
}

std::string updateConfigContent(std::string_view existing,
                                const std::map<std::string, std::string>& updates) {
    const auto lines = splitLinesPreserve(existing);
    std::vector<std::string> outLines;
    outLines.reserve(lines.size() + updates.size());

    std::string currentSection;
    std::size_t topLevelInsertPos = 0;
    bool seenAnySection = false;
    std::map<std::string, std::size_t> sectionInsertPos;
    std::set<std::string> appliedKeys;

    for (std::size_t i = 0; i < lines.size(); ++i) {
        const std::string_view line = lines[i];
        const std::string_view trimmed = detail::trimView(line);

        if (trimmed.empty() || trimmed.front() == '#') {
            outLines.emplace_back(line);
            continue;
        }

        if (trimmed.front() == '[') {
            const std::size_t commentPos = findFlatTomlComment(trimmed);
            const std::string_view headerPart =
                (commentPos == std::string_view::npos) ? trimmed : trimmed.substr(0, commentPos);
            const std::size_t closeBracket = headerPart.find(']');
            if (closeBracket != std::string_view::npos) {
                currentSection =
                    std::string(detail::trimView(headerPart.substr(1, closeBracket - 1)));
                seenAnySection = true;
                outLines.emplace_back(line);
                sectionInsertPos[currentSection] = outLines.size();
                continue;
            }
        }

        const std::size_t commentPos = findFlatTomlComment(line);
        const std::string_view codePart =
            (commentPos == std::string_view::npos) ? line : line.substr(0, commentPos);
        const std::string_view commentPart =
            (commentPos == std::string_view::npos) ? std::string_view{} : line.substr(commentPos);

        const std::size_t eqPos = codePart.find('=');
        if (eqPos == std::string_view::npos) {
            outLines.emplace_back(line);
            continue;
        }

        const std::string_view rawKey = detail::trimView(codePart.substr(0, eqPos));
        const std::string_view valPart = detail::trimView(codePart.substr(eqPos + 1));

        std::size_t endLine = i;
        if (!valPart.empty() && valPart.front() == '[') {
            int depth = arrayBracketDelta(valPart);
            while (depth > 0 && endLine + 1 < lines.size()) {
                ++endLine;
                const std::string_view nextLine = lines[endLine];
                const std::size_t nextComment = findFlatTomlComment(nextLine);
                const std::string_view nextCode = (nextComment == std::string_view::npos)
                                                      ? nextLine
                                                      : nextLine.substr(0, nextComment);
                depth += arrayBracketDelta(nextCode);
            }
        }

        const std::string fullKey = currentSection.empty()
                                        ? std::string(rawKey)
                                        : (currentSection + "." + std::string(rawKey));
        auto updIt = updates.find(fullKey);
        if (updIt != updates.end()) {
            const std::size_t indentEnd = line.find_first_not_of(" \t");
            const std::string_view indent = (indentEnd == std::string_view::npos)
                                                ? std::string_view{}
                                                : line.substr(0, indentEnd);

            std::string replacement;
            replacement.reserve(indent.size() + rawKey.size() + updIt->second.size() +
                                commentPart.size() + 8);
            replacement.append(indent);
            replacement.append(rawKey);
            replacement.append(" = ");
            replacement.append(formatConfigValue(updIt->second));
            if (!commentPart.empty()) {
                replacement.push_back(' ');
                replacement.append(commentPart);
            }
            outLines.push_back(std::move(replacement));
            appliedKeys.insert(fullKey);
        } else {
            for (std::size_t k = i; k <= endLine; ++k) {
                outLines.emplace_back(lines[k]);
            }
        }

        if (seenAnySection) {
            sectionInsertPos[currentSection] = outLines.size();
        } else {
            topLevelInsertPos = outLines.size();
        }
        i = endLine;
    }

    // Collect keys that did not match an existing active key line.
    std::vector<std::string> newTopLevel;
    std::map<std::size_t, std::vector<std::string>> existingSectionInserts;
    std::map<std::string, std::vector<std::string>> newSectionInserts;

    for (const auto& [fullKey, val] : updates) {
        if (appliedKeys.contains(fullKey)) {
            continue;
        }
        const std::size_t dot = fullKey.rfind('.');
        if (dot == std::string::npos) {
            newTopLevel.push_back(fullKey + " = " + formatConfigValue(val));
            continue;
        }
        const std::string section = fullKey.substr(0, dot);
        const std::string subkey = fullKey.substr(dot + 1);
        std::string entry = subkey + " = " + formatConfigValue(val);
        if (auto posIt = sectionInsertPos.find(section); posIt != sectionInsertPos.end()) {
            existingSectionInserts[posIt->second].push_back(std::move(entry));
        } else {
            newSectionInserts[section].push_back(std::move(entry));
        }
    }

    std::vector<std::string> finalLines;
    finalLines.reserve(outLines.size() + updates.size() * 2);

    auto emitTopLevel = [&]() {
        for (auto& l : newTopLevel) {
            finalLines.push_back(std::move(l));
        }
    };

    if (topLevelInsertPos == 0 && !newTopLevel.empty()) {
        emitTopLevel();
        if (!outLines.empty() && !outLines.front().empty()) {
            finalLines.emplace_back();
        }
    }

    for (std::size_t idx = 0; idx < outLines.size(); ++idx) {
        finalLines.push_back(std::move(outLines[idx]));
        const std::size_t after = idx + 1;
        if (topLevelInsertPos != 0 && after == topLevelInsertPos && !newTopLevel.empty()) {
            emitTopLevel();
        }
        if (auto it = existingSectionInserts.find(after); it != existingSectionInserts.end()) {
            for (auto& l : it->second) {
                finalLines.push_back(std::move(l));
            }
        }
    }

    for (const auto& [section, entries] : newSectionInserts) {
        if (!finalLines.empty() && !finalLines.back().empty()) {
            finalLines.emplace_back();
        }
        finalLines.push_back("[" + section + "]");
        for (const auto& entry : entries) {
            finalLines.push_back(entry);
        }
    }

    std::string result;
    for (const auto& l : finalLines) {
        result.append(l);
        result.push_back('\n');
    }
    return result;
}

} // namespace

bool write_config_values(const std::filesystem::path& config_path,
                         const std::map<std::string, std::string>& values) {
    try {
        if (config_path.empty() || config_path.filename().empty()) {
            return false;
        }
        std::error_code ec;
        if (std::filesystem::is_directory(config_path, ec)) {
            return false;
        }
        if (!config_path.parent_path().empty() &&
            !yams::common::ensureDirectories(config_path.parent_path())) {
            return false;
        }

        std::string existing;
        if (std::filesystem::exists(config_path, ec) && !ec) {
            std::ifstream in(config_path, std::ios::binary);
            if (!in) {
                return false;
            }
            existing.assign((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
            if (in.bad()) {
                return false;
            }
        }

        const std::string updated = updateConfigContent(existing, values);
        yams::common::AtomicWriteOptions opts;
        opts.restrictiveMode = true;
        opts.preservePermissions = true;
        opts.fsyncFile = true;
        const bool ok =
            yams::common::atomicWriteFile(config_path, std::string_view(updated), opts).has_value();
        invalidate_toml_cache(config_path);
        return ok;
    } catch (...) {
        return false;
    }
}

} // namespace yams::config
