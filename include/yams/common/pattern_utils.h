#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace yams::common {

// String-like concept (C++20): anything convertible to std::string_view
template <class T>
concept StringLike = requires(T&& t) { std::string_view{std::forward<T>(t)}; };

/**
 * constexpr, allocation-free wildcard match supporting:
 *  - '?' matches any single character
 *  - '*' matches any sequence of characters (including empty)
 *
 * Case-sensitive. Operates on std::string_view with an iterative algorithm
 * (no recursion, no backtracking explosion).
 */
[[nodiscard]] inline constexpr bool wildcard_match(std::string_view text,
                                                   std::string_view pattern) noexcept {
    size_t t = 0;                            // index in text
    size_t p = 0;                            // index in pattern
    size_t starPos = std::string_view::npos; // last position of '*' in pattern
    size_t matchPos = 0;                     // position in text corresponding to starPos+1

    const size_t tlen = text.size();
    const size_t plen = pattern.size();

    while (t < tlen) {
        if (p < plen && (pattern[p] == '?' || pattern[p] == text[t])) {
            // Single-char match: advance both
            ++t;
            ++p;
        } else if (p < plen && pattern[p] == '*') {
            // Record star position and advance pattern
            starPos = p++;
            matchPos = t;
        } else if (starPos != std::string_view::npos) {
            // Fallback: last star matches one more character
            p = starPos + 1;
            ++matchPos;
            t = matchPos;
        } else {
            // No star to fallback to and no direct match
            return false;
        }
    }

    // Consume remaining '*' in pattern
    while (p < plen && pattern[p] == '*') {
        ++p;
    }

    return p == plen;
}

namespace detail {

enum class AnchoredGlobStateKind : uint8_t {
    Literal,
    AnyChar,
    SegmentStar,
    AnyStar,
    DirStarEntry,
    DirStarLoop,
};

struct AnchoredGlobState {
    AnchoredGlobStateKind kind;
    char ch{0};
};

[[nodiscard]] inline bool run_anchored_glob_nfa(std::span<const AnchoredGlobState> states,
                                                std::string_view text, uint8_t* curr,
                                                uint8_t* next) noexcept {
    const size_t n = states.size();
    std::fill_n(curr, n + 1, uint8_t{0});
    curr[0] = 1;

    auto expandEpsilon = [&]() noexcept {
        for (size_t s = 0; s < n; ++s) {
            if (!curr[s]) {
                continue;
            }
            const auto kind = states[s].kind;
            if (kind == AnchoredGlobStateKind::SegmentStar ||
                kind == AnchoredGlobStateKind::AnyStar) {
                curr[s + 1] = 1;
            } else if (kind == AnchoredGlobStateKind::DirStarEntry) {
                curr[s + 1] = 1;
                curr[s + 2] = 1;
            }
        }
    };

    expandEpsilon();

    for (const char c : text) {
        std::fill_n(next, n + 1, uint8_t{0});
        bool anyActive = false;
        for (size_t s = 0; s < n; ++s) {
            if (!curr[s]) {
                continue;
            }
            switch (states[s].kind) {
                case AnchoredGlobStateKind::Literal:
                    if (c == states[s].ch) {
                        next[s + 1] = 1;
                        anyActive = true;
                    }
                    break;
                case AnchoredGlobStateKind::AnyChar:
                    next[s + 1] = 1;
                    anyActive = true;
                    break;
                case AnchoredGlobStateKind::SegmentStar:
                    if (c != '/') {
                        next[s] = 1;
                        anyActive = true;
                    }
                    break;
                case AnchoredGlobStateKind::AnyStar:
                    next[s] = 1;
                    anyActive = true;
                    break;
                case AnchoredGlobStateKind::DirStarEntry:
                    break;
                case AnchoredGlobStateKind::DirStarLoop:
                    next[s] = 1;
                    if (c == '/') {
                        next[s + 1] = 1;
                    }
                    anyActive = true;
                    break;
            }
        }
        if (!anyActive) {
            return false;
        }
        std::swap(curr, next);
        expandEpsilon();
    }

    return curr[n] != 0;
}

} // namespace detail

/// Anchored path-aware glob match without character classes or brace expansion.
///  - '*' matches zero or more non-'/' characters (stays within one path segment)
///  - '**/' matches zero or more directory prefixes ("src/**/main.cpp" matches "src/main.cpp")
///  - '**' (not followed by '/') matches zero or more characters including '/'
///  - '?' matches any single character
///  - All other characters (including '.', '[', ']', '{', '}', '^') are matched literally.
///
/// Case-sensitive, regex-free, O(text.size() * pattern.size()) worst-case.
[[nodiscard]] inline bool glob_match_anchored(std::string_view text, std::string_view pattern) {
    constexpr size_t kStackCap = 256;
    std::array<detail::AnchoredGlobState, kStackCap> stackStates{};
    std::vector<detail::AnchoredGlobState> heapStates;

    size_t numStates = 0;
    auto pushState = [&](detail::AnchoredGlobState state) {
        if (heapStates.empty() && numStates < kStackCap) {
            stackStates[numStates++] = state;
        } else {
            if (heapStates.empty()) {
                heapStates.assign(stackStates.begin(), stackStates.begin() + numStates);
            }
            heapStates.push_back(state);
            ++numStates;
        }
    };

    for (size_t i = 0; i < pattern.size(); ++i) {
        const char c = pattern[i];
        if (c == '*') {
            if (i + 1 < pattern.size() && pattern[i + 1] == '*') {
                ++i;
                if (i + 1 < pattern.size() && pattern[i + 1] == '/') {
                    pushState({detail::AnchoredGlobStateKind::DirStarEntry, 0});
                    pushState({detail::AnchoredGlobStateKind::DirStarLoop, 0});
                    ++i;
                } else {
                    pushState({detail::AnchoredGlobStateKind::AnyStar, 0});
                }
            } else {
                pushState({detail::AnchoredGlobStateKind::SegmentStar, 0});
            }
        } else if (c == '?') {
            pushState({detail::AnchoredGlobStateKind::AnyChar, 0});
        } else {
            pushState({detail::AnchoredGlobStateKind::Literal, c});
        }
    }

    const std::span<const detail::AnchoredGlobState> states =
        heapStates.empty()
            ? std::span<const detail::AnchoredGlobState>(stackStates.data(), numStates)
            : std::span<const detail::AnchoredGlobState>(heapStates);

    if (numStates <= kStackCap) {
        std::array<uint8_t, kStackCap + 1> bufA{};
        std::array<uint8_t, kStackCap + 1> bufB{};
        return detail::run_anchored_glob_nfa(states, text, bufA.data(), bufB.data());
    }
    std::vector<uint8_t> bufA(numStates + 1);
    std::vector<uint8_t> bufB(numStates + 1);
    return detail::run_anchored_glob_nfa(states, text, bufA.data(), bufB.data());
}

/** Normalize a filesystem path for glob matching.
 * - Converts '\\' to '/'
 * - Collapses consecutive '/'
 * - Removes trailing '/' (except when the path is just "/")
 */
[[nodiscard]] inline std::string normalize_path(std::string_view path) {
    std::string out;
    out.reserve(path.size());
    char prev = 0;
    for (char c : path) {
        char d = (c == '\\') ? '/' : c;
        if (d == '/' && prev == '/') {
            continue; // collapse
        }
        out.push_back(d);
        prev = d;
    }
    // strip trailing '/'
    if (out.size() > 1 && out.back() == '/')
        out.pop_back();
    return out;
}

/** Expand simple brace sets like "{cpp,hpp}" or nested like "{a,{b,c}}".
 * Returns a list of expanded patterns. If no braces are present, returns the input pattern.
 */
inline void brace_expand_impl(std::string_view pat, std::vector<std::string>& out) {
    size_t open = std::string_view::npos;
    size_t level = 0;
    for (size_t i = 0; i < pat.size(); ++i) {
        if (pat[i] == '{') {
            if (level == 0)
                open = i;
            ++level;
        } else if (pat[i] == '}') {
            if (level == 0)
                break; // unmatched; treat literally
            --level;
            if (level == 0 && open != std::string_view::npos) {
                // Split inner by commas at brace level 0 (not handling escapes).
                std::string prefix{pat.substr(0, open)};
                std::string_view inner = pat.substr(open + 1, i - open - 1);
                std::string suffix{pat.substr(i + 1)};

                size_t start = 0;
                size_t innerLevel = 0;
                for (size_t pos = 0; pos <= inner.size(); ++pos) {
                    const bool atEnd = (pos == inner.size());
                    char ch = '\0';
                    if (!atEnd) {
                        ch = inner[pos];
                        if (ch == '{') {
                            ++innerLevel;
                        } else if (ch == '}') {
                            if (innerLevel > 0)
                                --innerLevel;
                        }
                    }

                    if (atEnd || (ch == ',' && innerLevel == 0)) {
                        std::string_view tok = inner.substr(start, pos - start);
                        std::string merged;
                        merged.reserve(prefix.size() + tok.size() + suffix.size());
                        merged.append(prefix);
                        merged.append(tok);
                        merged.append(suffix);
                        brace_expand_impl(merged, out);
                        start = pos + 1;
                    }
                }
                return;
            }
        }
    }
    // no (more) braces
    out.emplace_back(pat);
}

[[nodiscard]] inline std::vector<std::string> brace_expand(std::string_view pattern) {
    std::vector<std::string> out;
    brace_expand_impl(pattern, out);
    return out;
}

/** Match a single segment (no '/') supporting *, ?, and character classes [] and [!]. */
[[nodiscard]] inline bool match_segment(std::string_view text, std::string_view pat) {
    size_t ti = 0, pi = 0;
    size_t tlen = text.size(), plen = pat.size();
    size_t star = std::string_view::npos, backtrack = 0;
    auto match_charclass = [&](char c, size_t& pidx) {
        bool neg = false;
        if (pidx < plen && pat[pidx] == '!') {
            neg = true;
            ++pidx;
        }
        bool ok = false;
        while (pidx < plen && pat[pidx] != ']') {
            if (pidx + 2 < plen && pat[pidx + 1] == '-') {
                char a = pat[pidx];
                char b = pat[pidx + 2];
                if (a <= c && c <= b)
                    ok = true;
                pidx += 3;
            } else {
                if (pat[pidx] == c)
                    ok = true;
                ++pidx;
            }
        }
        if (pidx < plen && pat[pidx] == ']')
            ++pidx; // consume ']'
        return neg ? !ok : ok;
    };

    while (ti < tlen) {
        if (pi < plen) {
            char pc = pat[pi];
            if (pc == '?') {
                ++ti;
                ++pi;
                continue;
            }
            if (pc == '*') {
                star = pi++;
                backtrack = ti;
                continue;
            }
            if (pc == '[') {
                ++pi; // consume '['
                if (ti < tlen && match_charclass(text[ti], pi)) {
                    ++ti;
                    continue;
                }
            } else if (pc == text[ti]) {
                ++ti;
                ++pi;
                continue;
            }
        }
        if (star != std::string_view::npos) {
            pi = star + 1;
            ++backtrack;
            ti = backtrack;
            continue;
        }
        return false;
    }
    while (pi < plen && pat[pi] == '*')
        ++pi;
    return pi == plen;
}

namespace detail {

/** Splits on '/'; an empty input yields one empty segment. Views point into `text`. */
inline void split_path_segments(std::string_view text, std::vector<std::string_view>& out) {
    out.clear();
    size_t start = 0;
    while (start <= text.size()) {
        const size_t pos = text.find('/', start);
        out.emplace_back(
            text.substr(start, pos == std::string_view::npos ? text.size() - start : pos - start));
        if (pos == std::string_view::npos) {
            break;
        }
        start = pos + 1;
    }
}

/** Matches path segments against pattern segments, where "**" spans any number of them. */
[[nodiscard]] inline bool match_path_segments(std::span<const std::string_view> tseg,
                                              const std::vector<std::string>& pseg) {
    size_t i = 0, j = 0; // i: tseg, j: pseg
    size_t starI = std::string_view::npos, starJ = std::string_view::npos;
    while (i < tseg.size()) {
        if (j < pseg.size()) {
            if (pseg[j] == "**") {
                starI = i;
                starJ = j++;
                continue;
            }
            if (match_segment(tseg[i], pseg[j])) {
                ++i;
                ++j;
                continue;
            }
        }
        if (starJ != std::string_view::npos) {
            i = ++starI;
            j = starJ + 1;
            continue;
        }
        return false;
    }
    while (j < pseg.size() && pseg[j] == "**")
        ++j;
    return j == pseg.size();
}

} // namespace detail

/**
 * A set of path globs prepared once and matched many times.
 *
 * glob_match_path normalizes, brace-expands and splits its pattern on every call. That is
 * fine for one-off checks and dominated the cost of walking a tree against a .gitignore.
 * This does that work once per pattern; matches() gives the same answer as
 * matches_any_path().
 */
class PathPatternSet {
public:
    PathPatternSet() = default;

    template <std::ranges::input_range Range>
    requires StringLike<std::ranges::range_value_t<Range>>
    explicit PathPatternSet(const Range& patterns) {
        for (const auto& raw : patterns) {
            std::string_view pattern{raw};
            // Leading '^' anchors at the beginning; otherwise an implicit leading "**" lets
            // the pattern start at any segment.
            const bool anchored = !pattern.empty() && pattern.front() == '^';
            if (anchored) {
                pattern.remove_prefix(1);
            }
            std::vector<std::string_view> views;
            for (const auto& alternative : brace_expand(normalize_path(pattern))) {
                detail::split_path_segments(alternative, views);
                std::vector<std::string> segments;
                segments.reserve(views.size() + 1);
                if (!anchored && (views.empty() || views.front() != "**")) {
                    segments.emplace_back("**");
                }
                for (const auto view : views) {
                    segments.emplace_back(view);
                }
                alternatives_.push_back(std::move(segments));
            }
        }
    }

    [[nodiscard]] bool empty() const noexcept { return alternatives_.empty(); }

    [[nodiscard]] bool matches(std::string_view path) const {
        if (alternatives_.empty()) {
            return false;
        }
        const std::string normalized = normalize_path(path);
        std::vector<std::string_view> segments;
        detail::split_path_segments(normalized, segments);
        return matchesSegments(segments);
    }

    /// For callers that already hold a normalized path split on '/', such as a tree walk.
    [[nodiscard]] bool matchesSegments(std::span<const std::string_view> segments) const {
        for (const auto& alternative : alternatives_) {
            if (detail::match_path_segments(segments, alternative)) {
                return true;
            }
        }
        return false;
    }

private:
    std::vector<std::vector<std::string>> alternatives_; // pattern segments per alternative
};

/** Glob match for normalized paths supporting ** across segments and brace sets. */
[[nodiscard]] inline bool glob_match_path(std::string_view path, std::string_view pattern) {
    return PathPatternSet(std::span<const std::string_view>(&pattern, 1)).matches(path);
}

/**
 * Returns true if the pattern contains any wildcard metacharacters.
 */
[[nodiscard]] inline constexpr bool has_wildcards(std::string_view pattern) noexcept {
    for (char c : pattern) {
        if (c == '*' || c == '?')
            return true;
    }
    return false;
}

/**
 * Matches the given text against any of the provided patterns.
 * Range can be any C++20 range whose elements are StringLike (e.g., vector<string>).
 */
template <std::ranges::input_range Range>
requires StringLike<std::ranges::range_value_t<Range>>
[[nodiscard]] inline bool matches_any(std::string_view text, const Range& patterns) noexcept {
    for (const auto& pat : patterns) {
        if (wildcard_match(text, std::string_view{pat})) {
            return true;
        }
    }
    return false;
}

/** Path-aware any-match using glob_match_path on each pattern. */
template <std::ranges::input_range Range>
requires StringLike<std::ranges::range_value_t<Range>>
[[nodiscard]] inline bool matches_any_path(std::string_view path, const Range& patterns) {
    for (const auto& pat : patterns) {
        if (glob_match_path(path, std::string_view{pat}))
            return true;
    }
    return false;
}

/**
 * Trim helpers for std::string_view (no allocation).
 */
[[nodiscard]] constexpr std::string_view ltrim(std::string_view s) noexcept {
    size_t i = 0;
    while (i < s.size() && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r'))
        ++i;
    return s.substr(i);
}

[[nodiscard]] constexpr std::string_view rtrim(std::string_view s) noexcept {
    size_t i = s.size();
    while (i > 0 && (s[i - 1] == ' ' || s[i - 1] == '\t' || s[i - 1] == '\n' || s[i - 1] == '\r'))
        --i;
    return s.substr(0, i);
}

[[nodiscard]] constexpr std::string_view trim(std::string_view s) noexcept {
    return rtrim(ltrim(s));
}

/**
 * Split a comma-separated list of patterns into a vector of strings.
 * - Trims whitespace around each token
 * - Skips empty entries
 */
[[nodiscard]] inline std::vector<std::string> split_patterns(std::string_view csv) {
    std::vector<std::string> out;
    size_t start = 0;
    while (start <= csv.size()) {
        size_t pos = csv.find(',', start);
        std::string_view token =
            (pos == std::string_view::npos) ? csv.substr(start) : csv.substr(start, pos - start);
        token = trim(token);
        if (!token.empty()) {
            out.emplace_back(token);
        }
        if (pos == std::string_view::npos)
            break;
        start = pos + 1;
    }
    return out;
}

/**
 * Convert a glob-style pattern to an SQL LIKE pattern:
 *  - '*' -> '%'
 *  - '?' -> '_'
 * Note: This does not escape '%' or '_' that may already be present in the input.
 */
[[nodiscard]] inline std::string glob_to_sql_like(std::string_view glob) {
    std::string like;
    like.reserve(glob.size());
    for (char c : glob) {
        if (c == '*') {
            like.push_back('%');
        } else if (c == '?') {
            like.push_back('_');
        } else {
            like.push_back(c);
        }
    }
    return like;
}

} // namespace yams::common
