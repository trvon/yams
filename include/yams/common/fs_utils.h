// yams/common/fs_utils.h - Consolidated filesystem utilities
#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <yams/core/types.h>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#endif

namespace yams::common {

/// Lexical containment only; callers must resolve symlinks when that matters.
[[nodiscard]] inline bool isLexicallyContained(const std::filesystem::path& path,
                                               const std::filesystem::path& root) {
    if (path.empty() || root.empty())
        return false;
    // On Windows a root-directory-only path is not absolute; reject this mismatch
    // symmetrically rather than relying on lexically_relative's asymmetric rule.
    if (path.has_root_directory() != root.has_root_directory())
        return false;
    const auto relative = path.lexically_normal().lexically_relative(root.lexically_normal());
    // Empty means incompatible roots (or absolute versus relative), not equality.
    return !relative.empty() && (relative == "." || *relative.begin() != "..");
}

/**
 * macOS mounts /var and /tmp as symlinks into /private, so a document can be indexed under
 * either spelling. Everything that compares, displays, or expands stored paths goes through
 * this one table; the helpers are purely lexical and never touch the filesystem.
 */
namespace path_alias {

struct AliasPair {
    std::string_view shortForm;
    std::string_view privateForm;
};

inline constexpr AliasPair kAliases[] = {
    {"/var", "/private/var"},
    {"/tmp", "/private/tmp"},
};

/// True when `path` is exactly `root` or lives under it as a whole component.
[[nodiscard]] inline bool hasRoot(std::string_view path, std::string_view root) noexcept {
    return path.size() >= root.size() && path.compare(0, root.size(), root) == 0 &&
           (path.size() == root.size() || path[root.size()] == '/');
}

/// The other spelling of `path` (/var/x <-> /private/var/x), or empty when it has none.
[[nodiscard]] inline std::string otherSpelling(std::string_view path) {
    for (const auto& alias : kAliases) {
        if (hasRoot(path, alias.privateForm)) {
            return std::string(alias.shortForm) +
                   std::string(path.substr(alias.privateForm.size()));
        }
        if (hasRoot(path, alias.shortForm)) {
            return std::string(alias.privateForm) +
                   std::string(path.substr(alias.shortForm.size()));
        }
    }
    return {};
}

/// The /private spelling, used when comparing paths. Identity for anything else.
[[nodiscard]] inline std::string canonicalSpelling(std::string path) {
    for (const auto& alias : kAliases) {
        if (hasRoot(path, alias.shortForm)) {
            return std::string(alias.privateForm) + path.substr(alias.shortForm.size());
        }
    }
    return path;
}

/// The short spelling, used when showing a path back to the operator. Identity otherwise.
[[nodiscard]] inline std::string displaySpelling(std::string path) {
    for (const auto& alias : kAliases) {
        if (hasRoot(path, alias.privateForm)) {
            return std::string(alias.shortForm) + path.substr(alias.privateForm.size());
        }
    }
    return path;
}

} // namespace path_alias

/// Canonical (/private) spelling on macOS; identity on every other platform.
[[nodiscard]] inline std::string canonicalizeMacPathAlias(std::string path) {
#if defined(__APPLE__)
    return path_alias::canonicalSpelling(std::move(path));
#else
    return path;
#endif
}

/// Display (short) spelling on macOS; identity on every other platform.
[[nodiscard]] inline std::string displayMacPathAlias(std::string path) {
#if defined(__APPLE__)
    return path_alias::displaySpelling(std::move(path));
#else
    return path;
#endif
}

/// On macOS, append the other spelling of every pattern that has one (deduplicated), so a
/// pattern written as /var/... also matches documents stored as /private/var/... and vice
/// versa. No-op on every other platform.
inline void appendMacPathAliases(std::vector<std::string>& patterns) {
#if defined(__APPLE__)
    const std::size_t original = patterns.size();
    for (std::size_t i = 0; i < original; ++i) {
        std::string alias = path_alias::otherSpelling(patterns[i]);
        if (alias.empty())
            continue;
        bool seen = false;
        for (const auto& existing : patterns) {
            if (existing == alias) {
                seen = true;
                break;
            }
        }
        if (!seen)
            patterns.push_back(std::move(alias));
    }
#else
    (void)patterns;
#endif
}

/**
 * Ensure parent directories exist for the given path.
 *
 * @param path The path whose parent should exist
 * @return true if directories exist or were created, false on error
 *
 * @note Uses std::error_code for non-throwing operation.
 *       Silently succeeds if directories already exist.
 *       Callers who need error details can use the overload with std::error_code&.
 */
inline bool ensureDirectories(const std::filesystem::path& path) noexcept {
    std::error_code ec;
    std::filesystem::create_directories(path, ec);
    return !ec;
}

/**
 * Ensure parent directories exist for the given path, returning error info.
 *
 * @param path The path whose parent should exist
 * @param[out] error Set to error code on failure
 * @return true if directories exist or were created
 */
inline bool ensureDirectories(const std::filesystem::path& path, std::error_code& error) noexcept {
    std::filesystem::create_directories(path, error);
    return !error;
}

/**
 * Normalize a filesystem path for consistent comparison.
 *
 * Converts backslashes to forward slashes and collapses consecutive slashes.
 *
 * @param path The path to normalize (any type convertible to string_view)
 * @return Normalized path string
 */
template <typename T>
[[nodiscard]] inline std::string normalizePath(T&& path)
requires std::constructible_from<std::string_view, T>
{
    std::string_view sv{std::forward<T>(path)};
    std::string out;
    out.reserve(sv.size());
    char prev = 0;
    for (char c : sv) {
        char d = (c == '\\') ? '/' : c;
        if (d == '/' && prev == '/') {
            continue; // collapse consecutive slashes
        }
        out.push_back(d);
        prev = d;
    }
    // Strip trailing slash (except for root "/")
    if (out.size() > 1 && out.back() == '/') {
        out.pop_back();
    }
    return out;
}

/**
 * Canonicalize a filesystem path for identity and containment comparisons.
 *
 * Resolves existing symlinks when possible (for example /var -> /private/var on macOS) and
 * otherwise falls back to lexical normalization.
 */
[[nodiscard]] inline std::string canonicalizePathForComparison(std::string_view path) {
    std::filesystem::path normalized = std::filesystem::path(path).lexically_normal();
    std::error_code error;
    auto canonical = std::filesystem::weakly_canonical(normalized, error);
    if (!error && !canonical.empty()) {
        normalized = std::move(canonical);
    }
    return normalized.generic_string();
}

/**
 * Create a new directory with a unique name. The directory did not exist before the call.
 *
 * @param prefix Prefix for the directory name (default: "yams_")
 * @param parent Existing directory to create it in (default: the system temp directory)
 * @return Path to created directory, or empty path on failure
 */
[[nodiscard]] inline std::filesystem::path
createTempDirectory(std::string_view prefix = "yams_", const std::filesystem::path& parent = {}) {
    std::error_code ec;
    auto tempPath = parent.empty() ? std::filesystem::temp_directory_path(ec) : parent;
    if (ec) {
        return {};
    }

    // The directory must be new: create_directory() returns false without an error when the
    // path already exists, which would hand two callers the same directory. Treat that as a
    // collision and retry with another suffix.
    static std::atomic<std::uint64_t> counter{0};
    constexpr int kAttempts = 16;
    for (int attempt = 0; attempt < kAttempts; ++attempt) {
        const auto uniqueId = static_cast<std::uint64_t>(
                                  std::chrono::steady_clock::now().time_since_epoch().count()) ^
                              (counter.fetch_add(1, std::memory_order_relaxed) << 48U);
        auto path = tempPath / (std::string{prefix} + std::to_string(uniqueId));
        if (std::filesystem::create_directory(path, ec)) {
            return path;
        }
        if (ec && ec != std::errc::file_exists) {
            return {};
        }
        ec.clear();
    }
    return {};
}

/**
 * Check if a path exists and is a directory.
 *
 * @param path The path to check
 * @return true if path exists and is a directory
 */
[[nodiscard]] inline bool isDirectory(const std::filesystem::path& path) noexcept {
    std::error_code ec;
    return std::filesystem::is_directory(path, ec) && !ec;
}

/**
 * Check if a path exists.
 *
 * @param path The path to check
 * @return true if path exists
 */
[[nodiscard]] inline bool exists(const std::filesystem::path& path) noexcept {
    std::error_code ec;
    return std::filesystem::exists(path, ec) && !ec;
}

/**
 * Find the nearest ancestor containing a .git directory or worktree marker.
 *
 * @return The repository root, or an empty path when no marker is found.
 */
[[nodiscard]] inline std::filesystem::path findGitRoot(const std::filesystem::path& start) {
    std::error_code error;
    auto current = std::filesystem::absolute(start, error);
    if (error) {
        current = start;
    }

    while (!current.empty()) {
        if (std::filesystem::exists(current / ".git", error)) {
            return current;
        }
        const auto parent = current.parent_path();
        if (parent == current) {
            break;
        }
        current = parent;
    }
    return {};
}

struct AtomicWriteOptions {
    bool restrictiveMode = true;
    bool preservePermissions = false;
    bool fsyncFile = true;
};

namespace detail {

[[nodiscard]] inline std::string randomTempSuffixHex() {
    static constexpr char kHex[] = "0123456789abcdef";
    static std::atomic<std::uint64_t> counter{0};

    std::array<std::uint8_t, 8> buf{};
    std::uint64_t mixed =
        static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count()) ^
        (counter.fetch_add(1, std::memory_order_relaxed) * 0x9e3779b97f4a7c15ULL);
    try {
        std::random_device rd;
        const std::uint64_t r0 = static_cast<std::uint64_t>(rd());
        const std::uint64_t r1 = static_cast<std::uint64_t>(rd());
        mixed ^= (r0 << 32) ^ r1;
    } catch (...) {
        // Fallback to clock + atomic counter entropy if std::random_device is unavailable.
    }
    for (std::size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<std::uint8_t>((mixed >> (i * 8)) & 0xFFu);
    }

    std::string hex;
    hex.reserve(buf.size() * 2);
    for (const std::uint8_t b : buf) {
        hex.push_back(kHex[b >> 4]);
        hex.push_back(kHex[b & 0x0Fu]);
    }
    return hex;
}

} // namespace detail

#ifdef _WIN32
namespace detail {
[[nodiscard]] inline bool moveFileReplaceWithRetryWin32(const wchar_t* src, const wchar_t* dst,
                                                        DWORD& lastError) noexcept {
    constexpr int kMaxRetries = 16;
    DWORD backoffMs = 1;
    for (int attempt = 0; attempt <= kMaxRetries; ++attempt) {
        if (::MoveFileExW(src, dst, MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
            lastError = ERROR_SUCCESS;
            return true;
        }
        lastError = ::GetLastError();
        if (lastError != ERROR_ACCESS_DENIED && lastError != ERROR_SHARING_VIOLATION &&
            lastError != ERROR_LOCK_VIOLATION) {
            return false;
        }
        if (attempt < kMaxRetries) {
            ::Sleep(backoffMs);
            backoffMs = (backoffMs < 5) ? (backoffMs * 2) : 5;
        }
    }
    return false;
}
} // namespace detail
#endif

/**
 * Atomically write `bytes` to `destPath` using a sibling temporary file and atomic rename.
 *
 * POSIX: O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, full write loop handling EINTR,
 * optional fchmod/fsync, and atomic rename(2) (symlink-safe).
 * Windows: CreateFileW(CREATE_NEW), WriteFile, FlushFileBuffers, and
 * MoveFileExW(MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH).
 */
[[nodiscard]] inline Result<void> atomicWriteFile(const std::filesystem::path& destPath,
                                                  std::span<const std::uint8_t> bytes,
                                                  AtomicWriteOptions opts = {}) {
    if (destPath.empty() || destPath.filename().empty()) {
        return Error{ErrorCode::InvalidPath, "Destination path is empty"};
    }

    const std::filesystem::path parent = destPath.parent_path();
    if (!parent.empty()) {
        std::error_code existsEc;
        if (!std::filesystem::exists(parent, existsEc) || existsEc) {
            std::error_code dirEc;
            std::filesystem::create_directories(parent, dirEc);
            if (dirEc) {
                return Error{ErrorCode::IOError,
                             "Failed to create parent directory: " + dirEc.message()};
            }
        }
    }

    const std::string baseName = destPath.filename().string();
    constexpr int kMaxAttempts = 16;

#ifdef _WIN32
    const auto toWin32LongPath = [](const std::filesystem::path& p) -> std::wstring {
        std::wstring w = p.lexically_normal().wstring();
        std::replace(w.begin(), w.end(), L'/', L'\\');
        constexpr std::size_t kWin32SafePathLen = 248;
        if (w.size() < kWin32SafePathLen || w.starts_with(LR"(\\?\)")) {
            return w;
        }
        if (w.starts_with(LR"(\\)")) {
            return std::wstring(LR"(\\?\UNC\)") + w.substr(2);
        }
        if (w.size() >= 3 && ((w[0] >= L'A' && w[0] <= L'Z') || (w[0] >= L'a' && w[0] <= L'z')) &&
            w[1] == L':' && w[2] == L'\\') {
            return std::wstring(LR"(\\?\)") + w;
        }
        return w;
    };

    struct HandleGuard {
        HANDLE h{INVALID_HANDLE_VALUE};
        ~HandleGuard() noexcept { close(); }
        bool close() noexcept {
            if (h != INVALID_HANDLE_VALUE) {
                const BOOL ok = CloseHandle(h);
                h = INVALID_HANDLE_VALUE;
                return ok != 0;
            }
            return true;
        }
    };

    struct TempPathGuard {
        std::wstring path;
        bool active{false};
        ~TempPathGuard() noexcept {
            if (active && !path.empty()) {
                DeleteFileW(path.c_str());
            }
        }
        void release() noexcept { active = false; }
    };

    HandleGuard handleGuard;
    TempPathGuard tempGuard;
    DWORD lastErr = 0;
    for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
        const auto candidate = (parent.empty() ? std::filesystem::path{} : parent) /
                               ("." + baseName + ".tmp." + detail::randomTempSuffixHex());
        const std::wstring candidateW = toWin32LongPath(candidate);
        HANDLE h = CreateFileW(candidateW.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_NEW,
                               FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h != INVALID_HANDLE_VALUE) {
            handleGuard.h = h;
            tempGuard.path = candidateW;
            tempGuard.active = true;
            break;
        }
        lastErr = GetLastError();
        if (lastErr != ERROR_FILE_EXISTS && lastErr != ERROR_ALREADY_EXISTS) {
            return Error{ErrorCode::IOError,
                         "CreateFileW failed for temp file (err=" + std::to_string(lastErr) + ")"};
        }
    }
    if (!tempGuard.active) {
        return Error{ErrorCode::IOError, "Failed to allocate unique temp file after retries"};
    }

    std::size_t offset = 0;
    while (offset < bytes.size()) {
        const std::size_t remaining = bytes.size() - offset;
        const DWORD chunk =
            static_cast<DWORD>(std::min<std::size_t>(remaining, std::numeric_limits<DWORD>::max()));
        DWORD written = 0;
        if (!WriteFile(handleGuard.h, bytes.data() + offset, chunk, &written, nullptr) ||
            written == 0) {
            return Error{ErrorCode::WriteError,
                         "WriteFile failed (err=" + std::to_string(GetLastError()) + ")"};
        }
        offset += static_cast<std::size_t>(written);
    }

    if (opts.fsyncFile && !FlushFileBuffers(handleGuard.h)) {
        return Error{ErrorCode::IOError,
                     "FlushFileBuffers failed (err=" + std::to_string(GetLastError()) + ")"};
    }
    if (!handleGuard.close()) {
        return Error{ErrorCode::IOError,
                     "CloseHandle failed (err=" + std::to_string(GetLastError()) + ")"};
    }

    const std::wstring destW = toWin32LongPath(destPath);
    DWORD lastErr = ERROR_SUCCESS;
    if (!detail::moveFileReplaceWithRetryWin32(tempGuard.path.c_str(), destW.c_str(), lastErr)) {
        return Error{ErrorCode::IOError,
                     "MoveFileExW failed (err=" + std::to_string(lastErr) + ")"};
    }
    tempGuard.release();
    return {};
#else
    struct FdGuard {
        int fd{-1};
        ~FdGuard() noexcept {
            if (fd >= 0) {
                ::close(fd);
            }
        }
        int close() noexcept {
            if (fd < 0) {
                return 0;
            }
            const int rc = ::close(fd);
            fd = -1;
            return rc;
        }
    };

    struct TempPathGuard {
        std::filesystem::path path;
        bool active{false};
        ~TempPathGuard() noexcept {
            if (active && !path.empty()) {
                ::unlink(path.c_str());
            }
        }
        void release() noexcept { active = false; }
    };

    bool hasExistingMode = false;
    mode_t existingMode = 0600;
    if (opts.preservePermissions) {
        struct stat st{};
        if (::lstat(destPath.c_str(), &st) == 0 && S_ISREG(st.st_mode)) {
            hasExistingMode = true;
            existingMode = st.st_mode & 07777;
        }
    }

    const mode_t createMode =
        opts.restrictiveMode ? static_cast<mode_t>(0600) : static_cast<mode_t>(0644);
    FdGuard fdGuard;
    TempPathGuard tempGuard;
    int lastErrno = 0;

    for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
        const auto candidate = (parent.empty() ? std::filesystem::path{} : parent) /
                               ("." + baseName + ".tmp." + detail::randomTempSuffixHex());
        const int fd = ::open(candidate.c_str(),
                              O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, createMode);
        if (fd >= 0) {
            fdGuard.fd = fd;
            tempGuard.path = candidate;
            tempGuard.active = true;
            break;
        }
        lastErrno = errno;
        if (lastErrno != EEXIST) {
            return Error{ErrorCode::IOError,
                         std::string("open() failed for temp file: ") + std::strerror(lastErrno)};
        }
    }
    if (!tempGuard.active) {
        return Error{ErrorCode::IOError, "Failed to allocate unique temp file after retries"};
    }

    std::size_t offset = 0;
    while (offset < bytes.size()) {
        const ssize_t written = ::write(fdGuard.fd, bytes.data() + offset, bytes.size() - offset);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Error{ErrorCode::WriteError,
                         std::string("write() failed: ") + std::strerror(errno)};
        }
        if (written == 0) {
            return Error{ErrorCode::WriteError, "write() returned 0 bytes"};
        }
        offset += static_cast<std::size_t>(written);
    }

    if (opts.preservePermissions && hasExistingMode) {
        if (::fchmod(fdGuard.fd, existingMode) != 0) {
            return Error{ErrorCode::IOError,
                         std::string("fchmod() failed: ") + std::strerror(errno)};
        }
    }

    if (opts.fsyncFile) {
        while (::fsync(fdGuard.fd) != 0) {
            if (errno == EINTR) {
                continue;
            }
            return Error{ErrorCode::IOError,
                         std::string("fsync() failed: ") + std::strerror(errno)};
        }
    }

    if (fdGuard.close() != 0) {
        return Error{ErrorCode::IOError, std::string("close() failed: ") + std::strerror(errno)};
    }

    if (::rename(tempGuard.path.c_str(), destPath.c_str()) != 0) {
        return Error{ErrorCode::IOError, std::string("rename() failed: ") + std::strerror(errno)};
    }
    tempGuard.release();
    return {};
#endif
}

/// Read a bounded regular file without following symlinks and enforcing safe ownership/permissions.
/// On POSIX, requires an effective-user-owned regular file with no group/other bits when
/// `ownerOnlyRead` is true (mode mask `0077`) or no group/other write bits when false (`0022`).
[[nodiscard]] inline Result<std::string> readProtectedFile(const std::filesystem::path& path,
                                                           std::size_t maxBytes,
                                                           std::string_view label,
                                                           bool ownerOnlyRead) {
    if (path.empty()) {
        return Error{ErrorCode::NotFound, std::string(label) + " path is empty"};
    }
#ifndef _WIN32
    int flags = O_RDONLY;
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    const std::string pathStr = path.string();
    const int fd = ::open(pathStr.c_str(), flags);
    if (fd < 0) {
        const int openErr = errno;
        if (openErr == ENOENT) {
            return Error{ErrorCode::NotFound, std::string(label) + " not found: " + pathStr};
        }
        if (openErr == ELOOP) {
            return Error{ErrorCode::Unauthorized,
                         std::string(label) + " must not be a symbolic link: " + pathStr};
        }
        return Error{ErrorCode::IOError, "cannot open " + std::string(label) + ": " + pathStr +
                                             " (" + std::strerror(openErr) + ")"};
    }
    struct FdGuard {
        int fd{-1};
        ~FdGuard() {
            if (fd >= 0) {
                (void)::close(fd);
            }
        }
    } guard{fd};

    struct stat info{};
    if (::fstat(fd, &info) != 0) {
        return Error{ErrorCode::IOError, "cannot inspect " + std::string(label) + ": " + pathStr};
    }
    const mode_t unsafeMask = ownerOnlyRead ? mode_t{0077} : mode_t{0022};
    if (!S_ISREG(info.st_mode) || info.st_uid != ::geteuid() || (info.st_mode & unsafeMask) != 0) {
        return Error{ErrorCode::Unauthorized,
                     std::string(label) +
                         " must be an owner-owned regular file with safe permissions: " + pathStr};
    }
    if (info.st_size <= 0 || static_cast<std::uintmax_t>(info.st_size) > maxBytes) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(label) + " is empty or exceeds size limit: " + pathStr};
    }
    std::string content(static_cast<std::size_t>(info.st_size), '\0');
    std::size_t totalRead = 0;
    while (totalRead < content.size()) {
        const ssize_t n = ::read(fd, content.data() + totalRead, content.size() - totalRead);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Error{ErrorCode::IOError,
                         "cannot read complete " + std::string(label) + ": " + pathStr};
        }
        if (n == 0) {
            break;
        }
        totalRead += static_cast<std::size_t>(n);
    }
    if (totalRead != content.size()) {
        return Error{ErrorCode::IOError,
                     "cannot read complete " + std::string(label) + ": " + pathStr};
    }
    return content;
#else
    (void)ownerOnlyRead;
    std::error_code ec;
    const auto status = std::filesystem::symlink_status(path, ec);
    if (ec || status.type() == std::filesystem::file_type::not_found) {
        return Error{ErrorCode::NotFound, std::string(label) + " not found: " + path.string()};
    }
    if (status.type() == std::filesystem::file_type::symlink ||
        status.type() != std::filesystem::file_type::regular) {
        return Error{ErrorCode::Unauthorized,
                     std::string(label) + " must be a regular non-symlink file: " + path.string()};
    }
    const auto fileSize = std::filesystem::file_size(path, ec);
    if (ec || fileSize == 0 || fileSize > maxBytes) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(label) + " is empty or exceeds size limit: " + path.string()};
    }
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return Error{ErrorCode::IOError,
                     "cannot open " + std::string(label) + ": " + path.string()};
    }
    std::string content(static_cast<std::size_t>(fileSize), '\0');
    in.read(content.data(), static_cast<std::streamsize>(content.size()));
    if (!in) {
        return Error{ErrorCode::IOError,
                     "cannot read complete " + std::string(label) + ": " + path.string()};
    }
    return content;
#endif
}

/// Atomically replace `destPath` with `srcPath`, replacing an existing destination on both
/// POSIX and Windows (unlike `std::filesystem::rename` which fails on existing destinations
/// on Windows).
[[nodiscard]] inline Result<void> atomicReplaceFile(const std::filesystem::path& srcPath,
                                                    const std::filesystem::path& destPath) {
#ifdef _WIN32
    DWORD lastErr = ERROR_SUCCESS;
    if (!detail::moveFileReplaceWithRetryWin32(srcPath.wstring().c_str(),
                                               destPath.wstring().c_str(), lastErr)) {
        return Error{ErrorCode::IOError, "MoveFileExW() failed (win32 error " +
                                             std::to_string(static_cast<unsigned long>(lastErr)) +
                                             ")"};
    }
    return {};
#else
    std::error_code renameEc;
    std::filesystem::rename(srcPath, destPath, renameEc);
    if (renameEc) {
        return Error{ErrorCode::IOError, "rename() failed: " + renameEc.message()};
    }
    return {};
#endif
}

[[nodiscard]] inline Result<void> atomicWriteFile(const std::filesystem::path& destPath,
                                                  std::string_view text,
                                                  AtomicWriteOptions opts = {}) {
    return atomicWriteFile(destPath,
                           std::span<const std::uint8_t>(
                               reinterpret_cast<const std::uint8_t*>(text.data()), text.size()),
                           opts);
}

#ifndef _WIN32
/// Sync an open file descriptor to durable storage (APFS barrier-aware on macOS).
[[nodiscard]] inline bool syncFileDescriptor(int fd) noexcept {
#if defined(__APPLE__) && defined(F_BARRIERFSYNC)
    if (::fcntl(fd, F_BARRIERFSYNC) == 0) {
        return true;
    }
    if (::fcntl(fd, F_FULLFSYNC) == 0) {
        return true;
    }
#elif defined(__APPLE__)
    if (::fcntl(fd, F_FULLFSYNC) == 0) {
        return true;
    }
#endif
    while (::fsync(fd) != 0) {
        if (errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

/// Open `path` read-only and sync its data to durable storage.
[[nodiscard]] inline bool fsyncFile(const std::filesystem::path& path) noexcept {
    int flags = O_RDONLY;
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
    const int fd = ::open(path.c_str(), flags);
    if (fd < 0) {
        return false;
    }
    const bool ok = syncFileDescriptor(fd);
    ::close(fd);
    return ok;
}

/// Sync a directory so preceding renames/unlinks inside it are durable.
/// Returns true if the filesystem reports that directory fsync is unsupported
/// (EINVAL/EROFS/ENOSYS/EOPNOTSUPP).
[[nodiscard]] inline bool fsyncDirectory(const std::filesystem::path& dir) {
    const std::filesystem::path targetDir = dir.empty() ? std::filesystem::path(".") : dir;
    int flags = O_RDONLY;
#ifdef O_DIRECTORY
    flags |= O_DIRECTORY;
#endif
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
    const int dirFd = ::open(targetDir.c_str(), flags);
    if (dirFd < 0) {
        const int err = errno;
        return err == EINVAL || err == EROFS || err == ENOSYS || err == EOPNOTSUPP;
    }
    int rc = 0;
    do {
        rc = ::fsync(dirFd);
    } while (rc != 0 && errno == EINTR);
    const int syncErr = rc == 0 ? 0 : errno;
    ::close(dirFd);
    return rc == 0 || syncErr == EINVAL || syncErr == EROFS || syncErr == ENOSYS ||
           syncErr == EOPNOTSUPP;
}
#else
[[nodiscard]] inline bool fsyncFile(const std::filesystem::path&) noexcept {
    return true;
}
[[nodiscard]] inline bool fsyncDirectory(const std::filesystem::path&) {
    return true;
}
#endif

} // namespace yams::common
