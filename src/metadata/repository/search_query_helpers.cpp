#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdlib>
#include <optional>
#include <regex>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <yams/config/config_helpers.h>

#include "search_query_helpers.hpp"

namespace yams::metadata {

// Helper: escape a single term for FTS5 by wrapping in quotes
// Per SQLite docs: replace " with "" and wrap in double quotes
static std::string quoteFTS5Term(const std::string& term) {
    std::string escaped;
    escaped.reserve(term.size() + 4);
    escaped += '"';
    for (char c : term) {
        if (c == '"') {
            escaped += "\"\"";
        } else {
            escaped += c;
        }
    }
    escaped += '"';
    return escaped;
}

std::string quoteFts5Literal(std::string_view text) {
    return quoteFTS5Term(std::string(text));
}

static inline bool isLikelyUtf8WordByte(unsigned char c) {
    return c >= 0x80 || std::isalnum(c);
}

static inline bool isLikelyUtf8LetterByte(unsigned char c) {
    return c >= 0x80 || std::isalpha(c);
}

static inline char toLowerAscii(unsigned char c) {
    if (c >= 'A' && c <= 'Z') {
        return static_cast<char>(c - 'A' + 'a');
    }
    return static_cast<char>(c);
}

// Strip leading and trailing punctuation from a term.
// Preserves internal punctuation (e.g., hyphens in "sugar-sweetened").
// This is critical for FTS5 matching: "India." won't match "India" in the index.
std::string stripPunctuation(std::string term) {
    // Strip trailing punctuation
    while (!term.empty()) {
        unsigned char c = static_cast<unsigned char>(term.back());
        if (isLikelyUtf8WordByte(c))
            break;
        term.pop_back();
    }
    // Strip leading punctuation (e.g., "(HSC)" -> "HSC")
    while (!term.empty()) {
        unsigned char c = static_cast<unsigned char>(term.front());
        if (isLikelyUtf8WordByte(c))
            break;
        term.erase(term.begin());
    }
    return term;
}

static bool isFts5BarewordChar(unsigned char c) {
    return std::isalnum(c) || c == '_' || c == 0x1A || c >= 0x80;
}

static bool isFts5Bareword(const std::string& token) {
    if (token.empty()) {
        return false;
    }
    std::string upper;
    upper.reserve(token.size());
    for (char c : token) {
        upper.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
    }
    if (upper == "AND" || upper == "OR" || upper == "NOT") {
        return false;
    }
    for (unsigned char c : token) {
        if (!isFts5BarewordChar(c)) {
            return false;
        }
    }
    return true;
}

std::string renderFts5Token(const std::string& token, bool prefix) {
    std::string rendered = isFts5Bareword(token) ? token : quoteFTS5Term(token);
    if (prefix) {
        rendered.push_back('*');
    }
    return rendered;
}

static std::string buildSimpleFts5Query(const std::string& query, bool allowPrefixWildcard = true) {
    std::istringstream iss(query);
    std::string token;
    std::string result;
    bool first = true;

    while (iss >> token) {
        bool prefix = false;
        if (allowPrefixWildcard && token.size() > 1 && token.back() == '*') {
            prefix = true;
            token.pop_back();
        }

        token = stripPunctuation(std::move(token));
        if (token.empty()) {
            continue;
        }

        if (!first) {
            result.push_back(' ');
        }
        first = false;

        result += renderFts5Token(token, prefix);
    }

    return result.empty() ? "\"\"" : result;
}

bool hasAdvancedFts5Operators(const std::string& query) {
    bool inQuotes = false;
    bool sawQuote = false;
    std::string token;
    token.reserve(32);
    bool sawOperatorToken = false;
    bool sawNonOperatorToken = false;
    int nonOperatorTokenCount = 0;

    auto flushToken = [&](void) -> bool {
        if (token.empty()) {
            return false;
        }
        // FTS5 operators are CASE-SENSITIVE: only uppercase AND/OR/NOT/NEAR are operators
        // Lowercase "and", "or", "not" are regular search terms
        if (token == "AND" || token == "OR" || token == "NOT") {
            sawOperatorToken = true;
            token.clear();
            return false;
        }
        if (token == "NEAR" || token.rfind("NEAR/", 0) == 0) {
            sawOperatorToken = true;
            token.clear();
            return false;
        }
        // Build uppercase version for other checks
        std::string upper;
        upper.reserve(token.size());
        for (char c : token) {
            upper.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
        }
        auto colonPos = token.find(':');
        // C++ scope qualifiers (Ns::symbol) are literal content, not FTS field selectors.
        const bool scopeQualifier = colonPos != std::string::npos && colonPos + 1 < token.size() &&
                                    token[colonPos + 1] == ':';
        if (colonPos != std::string::npos && colonPos > 0 && !scopeQualifier) {
            const std::string_view field(token.data(), colonPos);
            if ((field == "content" || field == "title") && token.find('/') == std::string::npos &&
                token.find('\\') == std::string::npos) {
                return true;
            }
        }
        sawNonOperatorToken = true;
        ++nonOperatorTokenCount;
        token.clear();
        return false;
    };

    for (size_t i = 0; i < query.size(); ++i) {
        char c = query[i];
        if (c == '"') {
            sawQuote = true;
            if (inQuotes && i + 1 < query.size() && query[i + 1] == '"') {
                ++i;
                continue;
            }
            inQuotes = !inQuotes;
            continue;
        }
        if (!inQuotes) {
            if (std::isspace(static_cast<unsigned char>(c))) {
                if (flushToken()) {
                    return true;
                }
                continue;
            }
            if (c == '(' || c == ')') {
                if (flushToken()) {
                    return true;
                }
                // Only treat parens as grouping operators if we've seen actual FTS5 operators
                // "(DCs)" after "dendritic cells" is punctuation, not grouping
                // "(foo OR bar)" with uppercase OR is actual grouping
                if (sawOperatorToken) {
                    return true;
                }
                continue;
            }
            token.push_back(c);
        }
    }

    if (flushToken()) {
        return true;
    }

    if (sawQuote) {
        return true;
    }
    return sawOperatorToken && sawNonOperatorToken;
}

// Rebuild a query that uses FTS5 operators into a form FTS5 accepts, or nullopt when its
// structure cannot be salvaged (unterminated phrase, unbalanced parentheses, dangling or
// doubled operators). Operator words (AND/OR/NOT, NEAR(...)), quoted phrases, parentheses and
// `column:term` filters are kept; any other term that is not an FTS5 bareword is quoted so
// punctuation such as "IL-6" cannot break the expression.
static std::optional<std::string> normalizeAdvancedFts5Query(const std::string& query,
                                                             bool inNear = false) {
    enum class Kind { Operand, Binary, Unary, Open, Close };
    std::vector<std::pair<Kind, std::string>> tokens;

    auto readPhrase = [&](size_t& i) -> std::optional<std::string> {
        // query[i] == '"'; FTS5 escapes a quote inside a phrase as "".
        std::string phrase = "\"";
        for (++i; i < query.size(); ++i) {
            if (query[i] == '"') {
                if (i + 1 < query.size() && query[i + 1] == '"') {
                    phrase += "\"\"";
                    ++i;
                    continue;
                }
                phrase += '"';
                ++i;
                return phrase;
            }
            phrase += query[i];
        }
        return std::nullopt; // unterminated
    };
    auto isSeparator = [](char c) {
        return std::isspace(static_cast<unsigned char>(c)) || c == '(' || c == ')' || c == '"';
    };

    size_t i = 0;
    while (i < query.size()) {
        const char c = query[i];
        if (std::isspace(static_cast<unsigned char>(c))) {
            ++i;
            continue;
        }
        if (c == '(' || c == ')') {
            if (inNear) {
                return std::nullopt;
            }
            tokens.emplace_back(c == '(' ? Kind::Open : Kind::Close, std::string(1, c));
            ++i;
            continue;
        }
        if (c == '"') {
            auto phrase = readPhrase(i);
            if (!phrase) {
                return std::nullopt;
            }
            if (i < query.size() && query[i] == '*') {
                phrase->push_back('*');
                ++i;
            }
            tokens.emplace_back(Kind::Operand, std::move(*phrase));
            continue;
        }
        size_t end = i;
        while (end < query.size() && !isSeparator(query[end])) {
            ++end;
        }
        std::string word = query.substr(i, end - i);
        i = end;

        if (word == "AND" || word == "OR") {
            if (inNear) {
                return std::nullopt;
            }
            tokens.emplace_back(Kind::Binary, std::move(word));
            continue;
        }
        if (word == "NOT") {
            if (inNear) {
                return std::nullopt;
            }
            // FTS5 NOT is binary ("a NOT b"); position is validated below.
            tokens.emplace_back(Kind::Unary, std::move(word));
            continue;
        }
        if (word == "NEAR" && i < query.size() && query[i] == '(') {
            if (inNear) {
                return std::nullopt;
            }
            // NEAR(phrase phrase [, N]) is an operand; accept only well-formed groups.
            // Scan for the closing ')' with quote awareness so quoted ')' cannot split the group.
            size_t close = std::string::npos;
            bool inQuoted = false;
            for (size_t pos = i + 1; pos < query.size(); ++pos) {
                if (query[pos] == '"') {
                    if (inQuoted && pos + 1 < query.size() && query[pos + 1] == '"') {
                        ++pos;
                        continue;
                    }
                    inQuoted = !inQuoted;
                } else if (!inQuoted) {
                    if (query[pos] == '(') {
                        return std::nullopt;
                    }
                    if (query[pos] == ')') {
                        close = pos;
                        break;
                    }
                }
            }
            if (close == std::string::npos || inQuoted) {
                return std::nullopt;
            }
            const std::string inner = query.substr(i + 1, close - i - 1);
            std::string group = word + "(";
            std::string distance;
            std::string terms = inner;
            if (const auto comma = inner.rfind(','); comma != std::string::npos) {
                distance = inner.substr(comma + 1);
                terms = inner.substr(0, comma);
                const auto firstNonWs = distance.find_first_not_of(" \t");
                if (firstNonWs == std::string::npos) {
                    return std::nullopt;
                }
                distance.erase(0, firstNonWs);
                distance.erase(distance.find_last_not_of(" \t") + 1);
                if (distance.empty() || distance.size() > 9 ||
                    !std::all_of(distance.begin(), distance.end(),
                                 [](unsigned char d) { return std::isdigit(d) != 0; })) {
                    return std::nullopt;
                }
            }
            auto inside = normalizeAdvancedFts5Query(terms, /*inNear=*/true);
            if (!inside || inside->empty()) {
                return std::nullopt;
            }
            group += *inside;
            if (!distance.empty()) {
                group += ", " + distance;
            }
            group += ")";
            tokens.emplace_back(Kind::Operand, std::move(group));
            i = close + 1;
            continue;
        }

        bool prefix = false;
        if (word.size() > 1 && word.back() == '*') {
            prefix = true;
            word.pop_back();
        }
        bool initial = false;
        if (word.size() > 1 && word.front() == '^') {
            if (inNear) {
                return std::nullopt;
            }
            initial = true;
            word.erase(word.begin());
        }
        // column:term filter (documented power-user syntax); the column name must be an
        // identifier and the term a bareword, otherwise the whole word is treated as text.
        // FTS5 rejects column filters inside NEAR(...) groups.
        const auto colon = word.find(':');
        if (!initial && colon != std::string::npos && colon > 0 && colon + 1 < word.size() &&
            word[colon + 1] != ':') {
            const std::string column = word.substr(0, colon);
            const std::string term = word.substr(colon + 1);
            // Only real documents_fts columns: "ratio:2", "file_path:main", etc. are text.
            static const std::unordered_set<std::string> kFtsColumns = {"content", "title"};
            if (kFtsColumns.contains(column) && isFts5Bareword(term)) {
                if (inNear) {
                    return std::nullopt;
                }
                tokens.emplace_back(Kind::Operand, column + ":" + renderFts5Token(term, prefix));
                continue;
            }
        }
        std::string rendered = renderFts5Token(word, prefix);
        if (initial) {
            rendered.insert(rendered.begin(), '^');
        }
        tokens.emplace_back(Kind::Operand, std::move(rendered));
    }

    // Validate: operand (binary operand)*, with implicit AND between adjacent operands,
    // balanced parentheses, and no operator at either end or next to a parenthesis.
    int depth = 0;
    bool expectOperand = true;
    for (const auto& [kind, text] : tokens) {
        switch (kind) {
            case Kind::Operand:
                expectOperand = false;
                break;
            case Kind::Binary:
            case Kind::Unary:
                if (expectOperand) {
                    return std::nullopt;
                }
                expectOperand = true;
                break;
            case Kind::Open:
                ++depth;
                expectOperand = true;
                break;
            case Kind::Close:
                if (expectOperand || --depth < 0) {
                    return std::nullopt;
                }
                break;
        }
    }
    if (depth != 0 || expectOperand) {
        return std::nullopt;
    }

    // FTS5 only applies implicit AND between plain phrases; next to a parenthesized group or a
    // NEAR(...) group the AND must be explicit.
    auto isGroupOperand = [](const std::string& text) { return text.back() == ')'; };
    std::string out;
    Kind previous = Kind::Open;
    std::string previousText;
    for (const auto& [kind, text] : tokens) {
        const bool startsOperand = kind == Kind::Operand || kind == Kind::Open;
        const bool endedOperand =
            !out.empty() && (previous == Kind::Operand || previous == Kind::Close);
        if (startsOperand && endedOperand &&
            (previous == Kind::Close || kind == Kind::Open || isGroupOperand(previousText) ||
             (kind == Kind::Operand && isGroupOperand(text)))) {
            out += " AND";
        }
        const bool glueRight = !out.empty() && out.back() == '(';
        if (!out.empty() && !glueRight && kind != Kind::Close) {
            out.push_back(' ');
        }
        out += text;
        previous = kind;
        previousText = text;
    }
    return out;
}

// Strip XML-style tags that leak from LLM output into search queries.
// Handles:
//   - Matched pairs:   <tag>content</tag>  → stripped entirely (tag + content)
//   - Orphaned open:   <tag>trailing text  → strip tag markup only (keep text)
//   - Orphaned close:  </tag>              → strip tag markup only
//   - Generic:         <foo_bar>           → strip tag markup only
// Preserves mathematical comparisons like "x < 5" (requires letter after <).
// Length of an XML-style tag name ([A-Za-z_][A-Za-z0-9_-]*) starting at pos, or 0.
static size_t xmlTagNameLength(const std::string& text, size_t pos) {
    auto isStart = [](unsigned char c) { return std::isalpha(c) != 0 || c == '_'; };
    auto isRest = [](unsigned char c) { return std::isalnum(c) != 0 || c == '_' || c == '-'; };
    if (pos >= text.size() || !isStart(static_cast<unsigned char>(text[pos]))) {
        return 0;
    }
    size_t end = pos + 1;
    while (end < text.size() && isRest(static_cast<unsigned char>(text[end]))) {
        ++end;
    }
    return end - pos;
}

// Replace each "<name>...</name>" pair (shortest match, scanning left to right, like the lazy
// regex it replaces) with a space. Closing tags are indexed once so every opener finds its
// closer by binary search; a backtracking std::regex rescanned the tail for every unmatched
// opener, which made long queries quadratic.
static std::string stripMatchedXmlPairs(const std::string& input) {
    std::unordered_map<std::string_view, std::vector<size_t>> closers;
    for (size_t i = input.find("</"); i != std::string::npos; i = input.find("</", i + 1)) {
        const size_t len = xmlTagNameLength(input, i + 2);
        if (len > 0 && i + 2 + len < input.size() && input[i + 2 + len] == '>') {
            closers[std::string_view(input).substr(i + 2, len)].push_back(i);
        }
    }
    if (closers.empty()) {
        return input;
    }

    std::string result;
    result.reserve(input.size());
    size_t copied = 0;
    size_t pos = 0;
    while ((pos = input.find('<', pos)) != std::string::npos) {
        const size_t len = xmlTagNameLength(input, pos + 1);
        if (len == 0 || pos + 1 + len >= input.size() || input[pos + 1 + len] != '>') {
            ++pos;
            continue;
        }
        const auto it = closers.find(std::string_view(input).substr(pos + 1, len));
        const size_t contentStart = pos + len + 2;
        if (it != closers.end()) {
            const auto& positions = it->second;
            const auto closer = std::lower_bound(positions.begin(), positions.end(), contentStart);
            if (closer != positions.end()) {
                result.append(input, copied, pos - copied);
                result.push_back(' ');
                copied = *closer + len + 3; // "</" + name + ">"
                pos = copied;
                continue;
            }
        }
        ++pos;
    }
    result.append(input, copied, std::string::npos);
    return result;
}

static std::string stripXmlTags(const std::string& input) {
    // Fast path: 99.9% of queries contain no XML tags; skip scanning and regex engine completely.
    if (input.find('<') == std::string::npos) {
        return input;
    }

    // Phase 1: strip matched pairs (tag + content between them)
    std::string result = stripMatchedXmlPairs(input);
    if (result.find('<') == std::string::npos) {
        return result;
    }

    // Phase 2: strip remaining orphaned opening/closing tags (markup only, keep surrounding text)
    static const std::regex orphanedTag("</?[a-zA-Z_][a-zA-Z0-9_-]*>", std::regex::ECMAScript);
    result = std::regex_replace(result, orphanedTag, " ");

    return result;
}

std::string sanitizeFts5UserQuery(std::string query, bool allowPrefixWildcard) {
    query.erase(0, query.find_first_not_of(" \t\n\r"));
    if (!query.empty()) {
        auto lastNonWs = query.find_last_not_of(" \t\n\r");
        if (lastNonWs != std::string::npos) {
            query.erase(lastNonWs + 1);
        }
    }

    // Strip XML-style tags that can leak from LLM output into queries.
    // Must happen before operator detection since tags can masquerade as operators.
    query = stripXmlTags(query);

    // Re-trim after tag stripping (removal may leave leading/trailing whitespace).
    query.erase(0, query.find_first_not_of(" \t\n\r"));
    if (!query.empty()) {
        auto lastNonWs = query.find_last_not_of(" \t\n\r");
        if (lastNonWs != std::string::npos) {
            query.erase(lastNonWs + 1);
        }
    }

    if (query.empty()) {
        return "\"\"";
    }

    if (hasAdvancedFts5Operators(query)) {
        while (!query.empty()) {
            char lastChar = query.back();
            if (lastChar == '-' || lastChar == '+' || lastChar == '*' || lastChar == '(') {
                query.pop_back();
            } else {
                break;
            }
        }
        if (query.empty()) {
            return "\"\"";
        }
        // Operator syntax is honoured only when it forms a valid FTS5 expression; otherwise
        // search the words literally rather than fail the query.
        if (auto normalized = normalizeAdvancedFts5Query(query)) {
            return *normalized;
        }
    }

    return buildSimpleFts5Query(query, allowPrefixWildcard);
}

Fts5QueryMode parseFts5ModeEnv() {
    if (auto env = yams::config::getenv_nonempty("YAMS_FTS_MODE")) {
        std::string mode = std::move(*env);
        std::transform(mode.begin(), mode.end(), mode.begin(),
                       [](unsigned char c) { return toLowerAscii(c); });
        if (mode == "simple") {
            return Fts5QueryMode::Simple;
        }
        if (mode == "nl" || mode == "natural") {
            return Fts5QueryMode::Natural;
        }
    }
    return Fts5QueryMode::Smart;
}

bool isLikelyNaturalLanguageQuery(std::string_view query) {
    if (hasAdvancedFts5Operators(std::string(query))) {
        return false;
    }

    if (query.find(':') != std::string_view::npos || query.find('*') != std::string_view::npos ||
        query.find('=') != std::string_view::npos || query.find('\\') != std::string_view::npos ||
        query.find('/') != std::string_view::npos) {
        return false;
    }

    std::istringstream iss{std::string(query)};
    std::string token;
    int tokenCount = 0;
    int alphaTokenCount = 0;
    double totalLen = 0.0;
    double totalAlpha = 0.0;

    while (iss >> token) {
        if (token.find('_') != std::string::npos || token.find("::") != std::string::npos) {
            return false;
        }
        tokenCount++;
        totalLen += static_cast<double>(token.size());
        int alphaCount = 0;
        for (unsigned char c : token) {
            if (isLikelyUtf8LetterByte(c)) {
                alphaCount++;
            }
        }
        totalAlpha += alphaCount;
        if (alphaCount >= 2) {
            alphaTokenCount++;
        }
    }

    if (tokenCount < 2) {
        return false;
    }

    const double avgLen = totalLen / tokenCount;
    const double alphaRatio = totalAlpha / std::max(1.0, totalLen);

    return alphaTokenCount >= 2 && avgLen >= 3.0 && alphaRatio >= 0.6;
}

static std::vector<std::string> tokenizeNaturalLanguageQuery(std::string_view query);

std::string buildNaturalLanguageFts5Query(std::string_view query, bool useOrFallback,
                                          bool autoPrefix, bool autoPhrase) {
    auto tokens = tokenizeNaturalLanguageQuery(query);
    if (tokens.empty()) {
        return "\"\"";
    }

    if (autoPhrase && tokens.size() >= 3 && tokens.size() <= 4) {
        std::string phrase;
        for (size_t i = 0; i < tokens.size(); ++i) {
            if (i > 0)
                phrase.push_back(' ');
            phrase += tokens[i];
        }
        return quoteFTS5Term(phrase);
    }

    std::string result;
    for (size_t i = 0; i < tokens.size(); ++i) {
        if (i > 0) {
            result += useOrFallback ? " OR " : " ";
        }
        const bool prefix = autoPrefix && tokens[i].size() >= 4;
        result += renderFts5Token(tokens[i], prefix);
    }

    return result.empty() ? "\"\"" : result;
}

namespace test {
std::string buildNaturalLanguageFts5QueryForTest(std::string_view query, bool useOr,
                                                 bool autoPrefix, bool autoPhrase) {
    return buildNaturalLanguageFts5Query(query, useOr, autoPrefix, autoPhrase);
}

bool isLikelyNaturalLanguageQueryForTest(std::string_view query) {
    return isLikelyNaturalLanguageQuery(query);
}
} // namespace test

std::vector<std::string> splitFTS5Terms(const std::string& trimmed) {
    std::vector<std::string> terms;
    std::string current;
    for (char c : trimmed) {
        if (c == ' ' || c == '\t') {
            if (!current.empty()) {
                terms.push_back(current);
                current.clear();
            }
        } else {
            current += c;
        }
    }
    if (!current.empty()) {
        terms.push_back(current);
    }
    return terms;
}

// Common English stopwords that add noise to FTS5 AND queries.
// These are filtered out for natural language queries to improve recall.
static const std::unordered_set<std::string>& getStopwords() {
    static const std::unordered_set<std::string> stopwords = {
        "a",    "an",   "and",   "are",   "as",   "at",   "be",   "by",    "for", "from",
        "had",  "has",  "have",  "he",    "her",  "his",  "i",    "in",    "is",  "it",
        "its",  "no",   "not",   "of",    "on",   "or",   "she",  "that",  "the", "their",
        "them", "then", "there", "these", "they", "this", "to",   "was",   "we",  "were",
        "what", "when", "where", "which", "who",  "will", "with", "would", "you", "your",
        "very", "can",  "could", "do",    "does", "did",  "but",  "if",    "so",  "than",
        "too",  "only", "just",  "also"};
    return stopwords;
}

// Check if a term is a stopword (case-insensitive)
static bool isStopword(const std::string& term) {
    std::string lower;
    lower.reserve(term.size());
    for (unsigned char c : term) {
        lower += toLowerAscii(c);
    }
    return getStopwords().count(lower) > 0;
}

static std::atomic<int> gIncludeSearchSnippetsCached{-1};

static std::vector<std::string> tokenizeNaturalLanguageQuery(std::string_view query) {
    std::vector<std::string> tokens;
    std::istringstream iss{std::string(query)};
    std::string term;
    while (iss >> term) {
        std::transform(term.begin(), term.end(), term.begin(),
                       [](unsigned char c) { return toLowerAscii(c); });
        term = stripPunctuation(std::move(term));
        if (term.empty())
            continue;
        if (term.size() < 2)
            continue;
        if (isStopword(term))
            continue;
        tokens.push_back(std::move(term));
    }
    return tokens;
}

// Sanitize FTS5 query to prevent syntax errors.
// Uses FTS5's default AND semantics for multiple terms (all terms must match).
// Pass through advanced FTS5 operators (AND, OR, NOT, NEAR) for power users.
//
// For RAG/BEIR-style retrieval, consider:
// 1. Document expansion at index time (docT5query technique)
// 2. Reranking with cross-encoder after BM25 retrieval
// 3. Hybrid fusion with vector search for semantic matching
std::string sanitizeFTS5Query(const std::string& query) {
    return sanitizeFts5UserQuery(query);
}

// Snippet extraction forces additional FTS content-table reads and can dominate
// latency on large corpora. Keep disabled by default for fast retrieval/ranking.
bool includeSearchSnippets() {
    int cachedValue = gIncludeSearchSnippetsCached.load(std::memory_order_relaxed);
    if (cachedValue >= 0)
        return cachedValue == 1;

    bool enabled = false;
    if (const auto env = yams::config::getenv_nonempty("YAMS_SEARCH_INCLUDE_SNIPPET")) {
        std::string_view value(*env);
        enabled = (value != "0" && value != "false" && value != "off" && value != "no");
    }
    gIncludeSearchSnippetsCached.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

void testingResetSearchQueryHelperCaches() {
    gIncludeSearchSnippetsCached.store(-1, std::memory_order_relaxed);
}

} // namespace yams::metadata

std::string yams::metadata::buildDiagnosticAltOrQuery(const std::vector<std::string>& tokens) {
    std::vector<std::string> altTerms;
    altTerms.reserve(tokens.size());
    for (const auto& token : tokens) {
        auto stripped = stripPunctuation(token);
        if (stripped.size() >= 4) {
            altTerms.push_back(std::move(stripped));
        }
        if (altTerms.size() >= 5)
            break;
    }

    std::string altQuery;
    if (!altTerms.empty()) {
        for (size_t i = 0; i < altTerms.size(); ++i) {
            if (i > 0)
                altQuery += " OR ";
            altQuery += quoteFTS5Term(altTerms[i]);
        }
    }
    return altQuery;
}
