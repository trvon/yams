#include <yams/app/services/retrieval_path_policy.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/simd_memmem.hpp>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include <yams/common/fs_utils.h>
#include <yams/common/pattern_utils.h>
#include <yams/common/string_utils.h>
#include <yams/core/magic_numbers.hpp>
#include <yams/detection/file_type_detector.h>

namespace yams::app::services::utils {

// Simple glob matcher supporting '*' and '?' wildcards.
// - '*' matches zero or more characters
// - '?' matches exactly one character
// Pattern is matched against the entire text.
namespace {

std::int64_t nowEpochSeconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

bool allDigits(const std::string& value) {
    return !value.empty() && std::all_of(value.begin(), value.end(),
                                         [](unsigned char c) { return std::isdigit(c) != 0; });
}

constexpr unsigned char asciiLowerByte(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<unsigned char>(c | 0x20u) : c;
}

constexpr bool isAsciiAlnumOrUnderscore(unsigned char c) noexcept {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
}

std::vector<std::string> querySnippetTerms(std::string_view query) {
    static const std::unordered_set<std::string> kStopWords = {
        "and", "does", "for", "from", "how", "the", "this", "what", "when", "where", "with"};
    constexpr std::size_t kMaxTerms = 16;
    std::vector<std::string> terms;
    std::unordered_set<std::string> seen;
    std::string current;
    const auto flush = [&]() {
        if (current.size() >= 2 && !kStopWords.contains(current) && seen.insert(current).second) {
            terms.push_back(current);
        }
        current.clear();
    };
    for (const unsigned char c : query) {
        if (isAsciiAlnumOrUnderscore(c)) {
            current.push_back(static_cast<char>(asciiLowerByte(c)));
        } else {
            flush();
            if (terms.size() >= kMaxTerms) {
                return terms;
            }
        }
    }
    flush();
    if (terms.size() > kMaxTerms) {
        terms.resize(kMaxTerms);
    }
    return terms;
}

// Case-insensitive ASCII search for a pre-lowercased needle without allocating a lowered copy
// of haystack. Uses std::memchr to skip ahead to the earliest lower/upper match of needle[0].
std::size_t findAsciiCaseInsensitive(std::string_view haystack, std::string_view lowerNeedle,
                                     std::size_t startPos = 0) noexcept {
    if (lowerNeedle.empty() || startPos > haystack.size() ||
        lowerNeedle.size() > haystack.size() - startPos) {
        return std::string_view::npos;
    }

    if (lowerNeedle.size() >= 2) {
        const std::size_t rel = simdMemmemCI(haystack.data() + startPos, haystack.size() - startPos,
                                             lowerNeedle.data(), lowerNeedle.size());
        return (rel == kMemmemNpos) ? std::string_view::npos : startPos + rel;
    }

    const unsigned char firstLo = static_cast<unsigned char>(lowerNeedle.front());
    const bool hasUpper = (firstLo >= 'a' && firstLo <= 'z');
    const unsigned char firstHi = hasUpper ? static_cast<unsigned char>(firstLo - 32u) : firstLo;
    const char* const base = haystack.data();
    const std::size_t lastStart = haystack.size() - lowerNeedle.size();

    std::size_t pos = startPos;
    while (pos <= lastStart) {
        const char* cur = base + pos;
        const std::size_t rem = lastStart - pos + 1;
        const char* pLo = static_cast<const char*>(std::memchr(cur, firstLo, rem));
        const char* hit = pLo;
        if (hasUpper) {
            const std::size_t hiLimit = pLo ? static_cast<std::size_t>(pLo - cur) : rem;
            if (hiLimit > 0) {
                if (const char* pHi =
                        static_cast<const char*>(std::memchr(cur, firstHi, hiLimit))) {
                    hit = pHi;
                }
            }
        }
        if (hit == nullptr) {
            return std::string_view::npos;
        }
        const std::size_t idx = static_cast<std::size_t>(hit - base);
        bool matched = true;
        for (std::size_t j = 1; j < lowerNeedle.size(); ++j) {
            if (asciiLowerByte(static_cast<unsigned char>(base[idx + j])) !=
                static_cast<unsigned char>(lowerNeedle[j])) {
                matched = false;
                break;
            }
        }
        if (matched) {
            return idx;
        }
        pos = idx + 1;
    }
    return std::string_view::npos;
}

std::string createSnippetView(std::string_view content, size_t maxLength,
                              bool preserveWordBoundary) {
    if (content.empty() || maxLength == 0) {
        return std::string();
    }

    // Collapse whitespace and strip control chars for a compact snippet
    std::string cleaned;
    cleaned.reserve(std::min<size_t>(content.size(), maxLength * 2));
    bool lastWasSpace = false;
    for (char ch : content) {
        const unsigned char c = static_cast<unsigned char>(ch);
        if (c == ' ' || c == '\n' || c == '\r' || c == '\t' || c == '\v' || c == '\f') {
            if (!lastWasSpace) {
                cleaned.push_back(' ');
                lastWasSpace = true;
            }
        } else if (c >= 0x20u && c <= 0x7Eu) {
            cleaned.push_back(static_cast<char>(c));
            lastWasSpace = false;
        }
        if (cleaned.size() > maxLength * 2) {
            break; // safety bound
        }
    }

    if (cleaned.size() <= maxLength) {
        return cleaned;
    }

    // Truncate with optional word boundary preservation
    size_t cut = maxLength;
    if (preserveWordBoundary) {
        // Try to find the last space within the last 30% of the window
        const size_t windowStart = static_cast<size_t>(static_cast<double>(maxLength) * 0.7);
        const size_t pos = cleaned.rfind(' ', maxLength);
        if (pos != std::string::npos && pos >= windowStart) {
            cut = pos;
        }
    }
    std::string out = cleaned.substr(0, cut);
    // Trim trailing spaces
    while (!out.empty() && out.back() == ' ') {
        out.pop_back();
    }
    out.append("...");
    return out;
}

Result<std::int64_t> parseIso8601ish(std::string value) {
    // Accept basic forms:
    // YYYY-MM-DD
    // YYYY-MM-DD HH:MM:SS
    // YYYY-MM-DDTHH:MM:SS[Z]
    value = yams::common::trimCopy(value);
    if (!value.empty() && (value.back() == 'Z' || value.back() == 'z')) {
        value.pop_back();
    }

    std::replace(value.begin(), value.end(), 'T', ' ');

    std::tm tm{};
    {
        std::istringstream ss(value);
        if (value.size() <= 10) {
            ss >> std::get_time(&tm, "%Y-%m-%d");
        } else {
            ss >> std::get_time(&tm, "%Y-%m-%d %H:%M:%S");
        }
        if (ss.fail()) {
            return Error{ErrorCode::InvalidArgument,
                         "Invalid time expression: expected ISO 8601/date format"};
        }
    }

#if defined(_WIN32)
    std::time_t t = _mkgmtime(&tm);
#else
    std::time_t t = timegm(&tm);
#endif
    if (t == static_cast<std::time_t>(-1)) {
        return Error{ErrorCode::InvalidArgument, "Invalid time expression: out of range"};
    }
    return static_cast<std::int64_t>(t);
}

bool hasPathWildcards(const std::string& path) {
    for (char c : path) {
        if (c == '*' || c == '?' || c == '[' || c == ']')
            return true;
    }
    return false;
}

} // namespace

namespace {

bool containsDoubleStarDir(std::string_view pattern) {
    return pattern.find("/**/") != std::string_view::npos ||
           pattern.find("\\**\\") != std::string_view::npos || pattern.rfind("**/", 0) == 0 ||
           pattern.rfind("**\\", 0) == 0;
}

std::string collapseDoubleStarDir(const std::string& pattern) {
    std::string out = pattern;
    std::size_t pos = 0;
    while ((pos = out.find("/**/", pos)) != std::string::npos) {
        out.replace(pos, 4, "/");
        pos += 1;
    }
    pos = 0;
    while ((pos = out.find("\\**\\", pos)) != std::string::npos) {
        out.replace(pos, 4, "\\");
        pos += 1;
    }
    if (out.rfind("**/", 0) == 0 || out.rfind("**\\", 0) == 0) {
        out.erase(0, 3);
    }
    return out;
}

} // namespace

Result<std::int64_t> parseTimeExpression(const std::string& timeExpr) {
    const std::string trimmed = yams::common::trimCopy(timeExpr);
    if (trimmed.empty()) {
        return Error{ErrorCode::InvalidArgument, "Time expression is empty"};
    }

    const std::string lowered = yams::common::asciiToLowerCopy(trimmed);
    const std::int64_t now = nowEpochSeconds();

    if (lowered == "now") {
        return now;
    }
    constexpr std::int64_t kSecPerMinute = 60;
    constexpr std::int64_t kSecPerHour = 60 * kSecPerMinute;
    constexpr std::int64_t kSecPerDay = 24 * kSecPerHour;
    constexpr std::int64_t kSecPerWeek = 7 * kSecPerDay;
    constexpr std::int64_t kSecPerMonth = 30 * kSecPerDay;
    constexpr std::int64_t kSecPerYear = 365 * kSecPerDay;

    if (lowered == "today") {
        return now;
    }
    if (lowered == "yesterday") {
        return now - kSecPerDay;
    }
    if (lowered == "last week") {
        return now - kSecPerWeek;
    }
    if (lowered == "last month") {
        return now - kSecPerMonth;
    }
    if (lowered == "last year") {
        return now - kSecPerYear;
    }

    if (allDigits(trimmed)) {
        try {
            return std::stoll(trimmed);
        } catch (...) {
            return Error{ErrorCode::InvalidArgument, "Invalid numeric epoch time"};
        }
    }

    // Relative format: <number><unit> where unit in [s,m,h,d,w]
    // e.g. 30m, 2h, 7d
    if (trimmed.size() >= 2) {
        const char unit = static_cast<char>(std::tolower(trimmed.back()));
        const std::string numberPart = trimmed.substr(0, trimmed.size() - 1);
        if (allDigits(numberPart)) {
            try {
                const std::int64_t magnitude = std::stoll(numberPart);
                std::int64_t seconds = 0;
                switch (unit) {
                    case 's':
                        seconds = magnitude;
                        break;
                    case 'm':
                        seconds = magnitude * kSecPerMinute;
                        break;
                    case 'h':
                        seconds = magnitude * kSecPerHour;
                        break;
                    case 'd':
                        seconds = magnitude * kSecPerDay;
                        break;
                    case 'w':
                        seconds = magnitude * kSecPerWeek;
                        break;
                    default:
                        seconds = 0;
                        break;
                }
                if (seconds > 0) {
                    return now - seconds;
                }
            } catch (...) {
                return Error{ErrorCode::InvalidArgument,
                             "Invalid relative time expression magnitude"};
            }
        }
    }

    return parseIso8601ish(trimmed);
}

bool matchGlob(const std::string& text, const std::string& pattern) {
    if (yams::common::wildcard_match(text, pattern))
        return true;
    if (containsDoubleStarDir(pattern)) {
        auto collapsed = collapseDoubleStarDir(pattern);
        if (collapsed != pattern && yams::common::wildcard_match(text, collapsed))
            return true;
    }
    return false;
}

// Create a short content snippet with basic cleanup and optional word-boundary preservation.
std::string createSnippet(const std::string& content, size_t maxLength, bool preserveWordBoundary) {
    return createSnippetView(content, maxLength, preserveWordBoundary);
}

QuerySnippetResult createQuerySnippet(const std::string& content, const std::string& query,
                                      size_t maxLength, bool preserveWordBoundary) {
    if (content.empty() || maxLength == 0) {
        return {};
    }
    const auto terms = querySnippetTerms(query);
    if (terms.empty()) {
        return {.text = createSnippetView(content, maxLength, preserveWordBoundary)};
    }

    constexpr std::size_t kMaxScanBytes = 128ULL * 1024;
    constexpr std::size_t kMaxOccurrencesPerTerm = 32;
    const auto scanBytes = std::min(content.size(), kMaxScanBytes);
    const std::string_view scanView(content.data(), scanBytes);
    const auto scaledCoverage = maxLength >= kMaxScanBytes / 3 ? kMaxScanBytes : maxLength * 3;
    const auto coverageWindow = std::max<std::size_t>(256, scaledCoverage);

    std::optional<std::size_t> bestPosition;
    std::size_t bestCoverage = 0;
    std::size_t bestMatchedChars = 0;

    if (terms.size() == 1) {
        if (const auto position = findAsciiCaseInsensitive(scanView, terms.front(), 0);
            position != std::string_view::npos) {
            bestPosition = position;
            bestCoverage = 1;
        }
    } else {
        for (const auto& anchorTerm : terms) {
            std::size_t offset = 0;
            for (std::size_t occurrence = 0; occurrence < kMaxOccurrencesPerTerm; ++occurrence) {
                const auto position = findAsciiCaseInsensitive(scanView, anchorTerm, offset);
                if (position == std::string_view::npos) {
                    break;
                }
                const auto windowStart =
                    position > coverageWindow / 4 ? position - coverageWindow / 4 : 0;
                const auto windowEnd = std::min(scanBytes, windowStart + coverageWindow);
                std::size_t coverage = 0;
                std::size_t matchedChars = 0;
                std::size_t firstMatch = windowEnd;
                for (const auto& term : terms) {
                    // Match any occurrence starting in [windowStart, windowEnd) without scanning
                    // past windowEnd.
                    const auto termWindowEnd = std::min(scanBytes, windowEnd + term.size() - 1);
                    const std::string_view termWindow =
                        scanView.substr(windowStart, termWindowEnd - windowStart);
                    const auto relMatch = findAsciiCaseInsensitive(termWindow, term, 0);
                    if (relMatch != std::string_view::npos) {
                        ++coverage;
                        matchedChars += term.size();
                        firstMatch = std::min(firstMatch, windowStart + relMatch);
                    }
                }
                if (!bestPosition.has_value() || coverage > bestCoverage ||
                    (coverage == bestCoverage && matchedChars > bestMatchedChars)) {
                    bestPosition = firstMatch;
                    bestCoverage = coverage;
                    bestMatchedChars = matchedChars;
                    if (bestCoverage == terms.size()) {
                        break;
                    }
                }
                offset = position + 1;
            }
            if (bestCoverage == terms.size()) {
                break;
            }
        }
    }
    if (!bestPosition.has_value()) {
        return {.text = createSnippetView(content, maxLength, preserveWordBoundary)};
    }

    auto snippetStart = *bestPosition > maxLength / 4 ? *bestPosition - maxLength / 4 : 0;
    if (const auto lineBreak = content.rfind('\n', *bestPosition);
        lineBreak != std::string::npos && *bestPosition - lineBreak <= maxLength / 3) {
        snippetStart = lineBreak + 1;
    }
    const auto scaledSlice = maxLength >= kMaxScanBytes / 2 ? kMaxScanBytes : maxLength * 2;
    const auto sliceLength = std::min(content.size() - snippetStart, scaledSlice);
    auto snippet = createSnippetView(std::string_view(content).substr(snippetStart, sliceLength),
                                     maxLength, preserveWordBoundary);
    if (snippetStart != 0 && !snippet.empty()) {
        snippet.insert(0, "... ");
    }
    return {.text = std::move(snippet),
            .sourceOffset = snippetStart,
            .matchedTerms = bestCoverage,
            .queryMatched = true};
}

NormalizedLookupPath normalizeLookupPath(const std::string& path) {
    NormalizedLookupPath out;
    out.original = path;
    out.normalized = path;

    if (path.empty() || path == "-")
        return out;

    if (hasPathWildcards(path)) {
        out.hasWildcards = true;

        // Attempt to canonicalize the directory portion before the first wildcard to ensure
        // paths under symlinked locations (e.g., /var -> /private/var) still align with stored
        // canonical paths. Best-effort: if we cannot resolve the prefix, fall back to the
        // original pattern.
        const std::string wildcardChars = "*?";
        const auto firstWildcard = path.find_first_of(wildcardChars);
        if (firstWildcard == std::string::npos)
            return out;

        const auto lastSep = path.find_last_of("/\\", firstWildcard);
        if (lastSep == std::string::npos)
            return out; // no directory component to normalize

        std::string dirPart = path.substr(0, lastSep + 1);
        std::string remainder = path.substr(lastSep + 1);

        namespace fs = std::filesystem;
        std::error_code ec;
        fs::path dirPath{dirPart};

        if (!dirPath.is_absolute()) {
            auto abs = fs::absolute(dirPath, ec);
            if (!ec)
                dirPath = abs;
        }

        auto canon = fs::weakly_canonical(dirPath, ec);
        if (ec || canon.empty())
            return out; // cannot canonicalize; keep original pattern

        auto preferred = canon.make_preferred().string();
        if (preferred.empty())
            return out;

        if (preferred.back() != fs::path::preferred_separator)
            preferred.push_back(fs::path::preferred_separator);

        out.normalized = preferred + remainder;
        out.changed = (out.normalized != out.original);
        return out;
    }

    namespace fs = std::filesystem;
    std::error_code ec;
    fs::path p{path};

    if (!p.is_absolute()) {
        auto abs = fs::absolute(p, ec);
        if (!ec)
            p = abs;
    }

    auto canon = fs::weakly_canonical(p, ec);
    if (!ec && !canon.empty())
        p = canon;

    auto preferred = p.make_preferred().string();
    if (!preferred.empty() && preferred != path) {
        out.normalized = preferred;
        out.changed = true;
    }

    return out;
}

std::string classifyFileType(const std::string& mimeType, const std::string& extension) {
    auto toLower = [](std::string in) { return yams::common::asciiToLowerCopy(std::move(in)); };

    std::string normalizedExt = extension;
    if (!normalizedExt.empty() && normalizedExt.front() != '.')
        normalizedExt.insert(normalizedExt.begin(), '.');
    normalizedExt = toLower(normalizedExt);

    std::string mime = toLower(mimeType);
    if (mime.empty()) {
        mime = yams::detection::FileTypeDetector::getMimeTypeFromExtension(normalizedExt);
    }

    std::string category;
    try {
        // Ensure detector has patterns available (safe to call repeatedly)
        (void)yams::detection::FileTypeDetector::initializeWithMagicNumbers();
        auto& detector = yams::detection::FileTypeDetector::instance();
        category = detector.getFileTypeCategory(mime);
        if (category.empty()) {
            if (detector.isTextMimeType(mime))
                category = "text";
            else if (detector.isBinaryMimeType(mime))
                category = "binary";
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // MIME detection is best-effort; fall back to extension heuristics below.
    }

    if (!category.empty())
        return category;

    if (!mime.empty()) {
        auto slash = mime.find('/');
        if (slash != std::string::npos && slash > 0)
            return mime.substr(0, slash);
        return mime;
    }

    if (!normalizedExt.empty())
        return normalizedExt.substr(1);

    return "unknown";
}

std::vector<std::string> buildCwdScopePatterns(const std::string& directory) {
    std::vector<std::string> patterns;
    if (directory.empty())
        return patterns;

    std::error_code ec;
    std::filesystem::path base{directory};
    if (!base.is_absolute()) {
        base = std::filesystem::current_path(ec) / base;
    }
    auto resolved = std::filesystem::weakly_canonical(base, ec);
    if (ec)
        resolved = base;

    std::string prefix = resolved.string();
    std::replace(prefix.begin(), prefix.end(), '\\', '/');
    if (!prefix.empty() && prefix.back() != '/') {
        prefix += '/';
    }

    // Absolute path variant
    patterns.push_back(prefix + "**/*");

    // Without leading slash (repo-relative paths)
    std::string noLeadingSlash = prefix;
    if (!noLeadingSlash.empty() && noLeadingSlash.front() == '/') {
        noLeadingSlash.erase(noLeadingSlash.begin());
    }
    if (!noLeadingSlash.empty()) {
        patterns.push_back(noLeadingSlash + "**/*");
    }

    // Basename variant (e.g. "myproject/**/*")
    auto baseName = std::filesystem::path(prefix).filename().string();
    if (!baseName.empty()) {
        patterns.push_back(baseName + "/**/*");
    }

    return patterns;
}

bool isGeneratedWorkspacePath(std::string_view path) {
    const auto category = yams::magic::getPruneCategory(path);
    if (category == yams::magic::PruneCategory::GitArtifacts ||
        category == yams::magic::PruneCategory::Logs ||
        category == yams::magic::PruneCategory::Cache ||
        category == yams::magic::PruneCategory::Temp ||
        category == yams::magic::PruneCategory::Coverage ||
        yams::magic::matchesPruneGroup(category, "packages") ||
        yams::magic::matchesPruneGroup(category, "ide-all")) {
        return true;
    }

    std::string normalized{path};
    std::replace(normalized.begin(), normalized.end(), '\\', '/');
    std::transform(
        normalized.begin(), normalized.end(), normalized.begin(),
        [](unsigned char character) { return static_cast<char>(std::tolower(character)); });
    const auto hasDirectory = [&](std::string_view directory) {
        const std::string needle = "/" + std::string(directory) + "/";
        return normalized.find(needle) != std::string::npos ||
               normalized.starts_with(std::string(directory) + "/");
    };
    const auto leafCategory = yams::magic::getPruneCategory(
        std::filesystem::path(normalized).filename().generic_string());
    const bool generatedBuildArtifact =
        yams::magic::matchesPruneGroup(leafCategory, "build-artifacts") || hasDirectory("build") ||
        hasDirectory("builddir") || hasDirectory("_build") || hasDirectory(".build") ||
        hasDirectory("deriveddata") || hasDirectory("target") ||
        hasDirectory("cmake-build-debug") || hasDirectory("cmake-build-release");
    return generatedBuildArtifact || hasDirectory(".pi") || hasDirectory(".agents") ||
           hasDirectory(".codex") || hasDirectory("audit_artifacts");
}

namespace {
std::string comparablePath(std::string value) {
#ifdef _WIN32
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char character) {
        return static_cast<char>(std::tolower(character));
    });
#endif
    return value;
}

std::string withTrailingSlash(std::string value) {
    if (!value.ends_with('/')) {
        value.push_back('/');
    }
    return value;
}
} // namespace

PathScope::PathScope(std::string_view scopeRoot) {
    if (scopeRoot.empty()) {
        return;
    }
    auto resolved =
        withTrailingSlash(comparablePath(yams::common::canonicalizePathForComparison(scopeRoot)));
    auto lexical = withTrailingSlash(
        comparablePath(std::filesystem::path(scopeRoot).lexically_normal().generic_string()));
    roots_.push_back(resolved);
    if (lexical != resolved) {
        roots_.push_back(std::move(lexical));
    }
}

bool PathScope::underRoot(std::string_view normalizedPath) const {
    for (const auto& root : roots_) {
        // `root` ends in '/', so the root directory itself matches without its trailing slash.
        if (normalizedPath.starts_with(root) ||
            normalizedPath == std::string_view(root).substr(0, root.size() - 1)) {
            return true;
        }
    }
    return false;
}

bool PathScope::contains(std::string_view path) const {
    if (path.empty() || roots_.empty()) {
        return false;
    }
    // Resolve the parent directory, once per directory, before comparing. A lexical match alone
    // would accept /root/link/file when `link` points outside the root, which
    // isPathWithinScope rejects; resolving also matches /var -> /private/var aliases.
    const std::filesystem::path normalized = std::filesystem::path(path).lexically_normal();
    if (!normalized.has_parent_path() || normalized == normalized.root_path()) {
        return underRoot(comparablePath(normalized.generic_string()));
    }
    const auto parent = normalized.parent_path().generic_string();
    auto found = resolvedParents_.find(parent);
    if (found == resolvedParents_.end()) {
        found = resolvedParents_
                    .emplace(parent,
                             comparablePath(yams::common::canonicalizePathForComparison(parent)))
                    .first;
    }
    std::string resolved = found->second;
    if (!resolved.ends_with('/')) {
        resolved.push_back('/');
    }
    resolved += comparablePath(normalized.filename().generic_string());
    return underRoot(resolved);
}

bool isPathWithinScope(std::string_view path, std::string_view scopeRoot) {
    if (path.empty() || scopeRoot.empty()) {
        return false;
    }

    auto normalizedPath = yams::common::canonicalizePathForComparison(path);
    auto normalizedRoot = yams::common::canonicalizePathForComparison(scopeRoot);
#ifdef _WIN32
    const auto lower = [](unsigned char character) {
        return static_cast<char>(std::tolower(character));
    };
    std::transform(normalizedPath.begin(), normalizedPath.end(), normalizedPath.begin(), lower);
    std::transform(normalizedRoot.begin(), normalizedRoot.end(), normalizedRoot.begin(), lower);
#endif
    if (normalizedPath == normalizedRoot) {
        return true;
    }
    if (!normalizedRoot.ends_with('/')) {
        normalizedRoot.push_back('/');
    }
    return normalizedPath.starts_with(normalizedRoot);
}

} // namespace yams::app::services::utils
