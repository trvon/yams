#include <yams/metadata/path_utils.h>

#include <algorithm>
#include <filesystem>
#include <string_view>
#include <yams/crypto/hasher.h>

namespace yams::metadata {

namespace {
std::string normalizeSlashes(const std::string& path) {
    std::string result = path;
    std::replace(result.begin(), result.end(), '\\', '/');
    // Remove redundant './' segments and resolve symlinks for absolute paths using
    // weakly_canonical. Relative paths (including logical --name values such as "r19/swarm12/x")
    // must not be passed to weakly_canonical, which prepends the process working directory.
    try {
        std::filesystem::path p(result);
        auto norm = p.lexically_normal();
        if (!norm.empty()) {
            if (norm.is_absolute()) {
                // Try to canonicalize (resolve symlinks, e.g., /var -> /private/var on macOS)
                std::error_code ec;
                auto canonical = std::filesystem::weakly_canonical(norm, ec);
                if (!ec && !canonical.empty()) {
                    result = canonical.generic_string();
                } else {
                    result = norm.generic_string();
                }
            } else {
                result = norm.generic_string();
            }
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Fall back to slash normalized string if lexically_normal/canon fails (e.g., on non-UTF8).
    }
    return result;
}

std::string computeHashHex(const std::string& value) {
    auto hasher = yams::crypto::createSHA256Hasher();
    return hasher->hash(value);
}

int computeDepth(const std::filesystem::path& path) {
    int depth = 0;
    for (const auto& part : path) {
        if (part.empty())
            continue;
        ++depth;
    }
    return depth;
}
} // namespace

std::string normalizeStoredPath(const std::string& filePath) {
    return normalizeSlashes(filePath);
}

PathDerivedValues computePathDerivedValues(const std::string& filePath) {
    PathDerivedValues out;
    out.normalizedPath = normalizeSlashes(filePath);

    std::filesystem::path fsPath(out.normalizedPath);
    std::string prefix;
    try {
        prefix = fsPath.parent_path().generic_string();
    } catch (...) {
        prefix = {};
    }

    out.pathPrefix = prefix;

    std::string parentForHash = prefix.empty() ? std::string{} : prefix;
    out.parentHash = parentForHash.empty() ? std::string{} : computeHashHex(parentForHash);
    out.reversePath = std::string(out.normalizedPath.rbegin(), out.normalizedPath.rend());
    out.pathHash = computeHashHex(out.normalizedPath);
    out.pathDepth = computeDepth(fsPath);
    return out;
}

void populatePathDerivedFields(DocumentInfo& info) {
    auto derived = computePathDerivedValues(info.filePath);
    info.filePath = std::move(derived.normalizedPath);
    info.pathPrefix = std::move(derived.pathPrefix);
    info.reversePath = std::move(derived.reversePath);
    info.pathHash = std::move(derived.pathHash);
    info.parentHash = std::move(derived.parentHash);
    info.pathDepth = derived.pathDepth;
}

} // namespace yams::metadata
