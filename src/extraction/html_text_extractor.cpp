#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cctype>
#include <fstream>
#include <string_view>
#include <yams/common/string_utils.h>
#include <yams/extraction/html_text_extractor.h>
#include <yams/extraction/text_extractor.h>

namespace yams::extraction {

// Register the HTML extractor
REGISTER_EXTRACTOR(HtmlTextExtractor, ".html", ".htm", ".xhtml");

Result<ExtractionResult> HtmlTextExtractor::extract(const std::filesystem::path& path,
                                                    const ExtractionConfig& config) {
    ExtractionResult result;
    result.extractionMethod = "html_text";

    try {
        // Check file size upfront as a fast-path rejection
        auto fileSize = std::filesystem::file_size(path);
        if (fileSize > config.maxFileSize) {
            return Error{ErrorCode::ResourceExhausted,
                         "File exceeds maximum size: " + std::to_string(fileSize)};
        }

        // Read file content in binary mode with a strict upper bound (guards against TOCTOU growth)
        std::ifstream file(path, std::ios::binary);
        if (!file) {
            return Error{ErrorCode::FileNotFound, "Cannot open file: " + path.string()};
        }

        std::string html;
        html.reserve(static_cast<size_t>(fileSize));
        std::array<char, 65536> chunk{};
        while (file) {
            const size_t remaining = config.maxFileSize - html.size();
            const size_t toRead =
                (remaining == 0) ? size_t{1}
                                 : std::min(chunk.size(), remaining < chunk.size() ? remaining + 1
                                                                                   : chunk.size());
            file.read(chunk.data(), static_cast<std::streamsize>(toRead));
            const auto got = file.gcount();
            if (got <= 0) {
                break;
            }
            const auto bytesRead = static_cast<size_t>(got);
            if (bytesRead > remaining) {
                return Error{ErrorCode::ResourceExhausted,
                             "File exceeds maximum size: " +
                                 std::to_string(html.size() + bytesRead)};
            }
            html.append(chunk.data(), bytesRead);
        }

        // Extract text from HTML
        result.text = extractTextFromHtml(html);

        // Extract metadata
        if (config.extractMetadata) {
            result.metadata["filename"] = path.filename().string();
            result.metadata["filepath"] = path.string();
            result.metadata["format"] = "html";

            // Extract title
            std::string title = extractTitle(html);
            if (!title.empty()) {
                result.metadata["title"] = title;
            }

            // Extract meta description
            std::string description = extractMetaDescription(html);
            if (!description.empty()) {
                result.metadata["description"] = description;
            }
        }

        result.success = true;
        return result;

    } catch (const std::exception& e) {
        return Error{ErrorCode::Unknown, "HTML extraction failed: " + std::string(e.what())};
    }
}

Result<ExtractionResult> HtmlTextExtractor::extractFromBuffer(std::span<const std::byte> data,
                                                              const ExtractionConfig& config) {
    ExtractionResult result;
    result.extractionMethod = "html_text_buffer";

    try {
        if (data.size() > config.maxFileSize) {
            return Error{ErrorCode::ResourceExhausted,
                         "Buffer exceeds maximum size: " + std::to_string(data.size())};
        }

        // Convert bytes to string
        std::string html(reinterpret_cast<const char*>(data.data()), data.size());

        // Extract text from HTML
        result.text = extractTextFromHtml(html);

        // Extract metadata
        if (config.extractMetadata) {
            result.metadata["format"] = "html";

            // Extract title
            std::string title = extractTitle(html);
            if (!title.empty()) {
                result.metadata["title"] = title;
            }

            // Extract meta description
            std::string description = extractMetaDescription(html);
            if (!description.empty()) {
                result.metadata["description"] = description;
            }
        }

        result.success = true;
        return result;

    } catch (const std::exception& e) {
        return Error{ErrorCode::Unknown, "HTML buffer extraction failed: " + std::string(e.what())};
    }
}

std::vector<std::string> HtmlTextExtractor::supportedExtensions() const {
    return {".html", ".htm", ".xhtml"};
}

bool HtmlTextExtractor::canHandle(const std::string& mimeType) const {
    return mimeType == "text/html" || mimeType == "application/xhtml+xml";
}

std::string HtmlTextExtractor::extractTextFromHtml(const std::string& html) {
    if (html.empty()) {
        return "";
    }

    // Safety limit: Skip regex processing on very large HTML to avoid stack overflow
    // Regex backtracking can cause exponential time complexity on large strings
    constexpr size_t MAX_REGEX_SIZE = 5ULL * 1024 * 1024; // 5MB limit for regex operations
    if (html.size() > MAX_REGEX_SIZE) {
        spdlog::warn(
            "HTML file too large for regex processing ({} bytes), using simple tag stripping",
            html.size());
        // Fallback to simple stripping without regex
        std::string text = html;
        text = removeScriptAndStyle(text);
        text = stripHtmlTags(text); // This doesn't use regex
        text = cleanWhitespace(text);
        return text;
    }

    std::string text = html;

    // 1. Remove script and style blocks
    text = removeScriptAndStyle(text);

    // 2. Convert block tags to newlines
    text = convertBlockTagsToNewlines(text);

    // 3. Strip remaining HTML tags
    text = stripHtmlTags(text);

    // 4. Decode HTML entities
    text = decodeHtmlEntities(text);

    // 5. Clean up whitespace
    text = cleanWhitespace(text);

    return text;
}

namespace {
// Helper for case-insensitive find
size_t find_caseless(const std::string& haystack, const std::string& needle, size_t offset = 0) {
    auto it = std::search(haystack.begin() + static_cast<std::ptrdiff_t>(offset), haystack.end(),
                          needle.begin(), needle.end(), [](unsigned char c1, unsigned char c2) {
                              return std::tolower(c1) == std::tolower(c2);
                          });
    if (it == haystack.end()) {
        return std::string::npos;
    }
    return std::distance(haystack.begin(), it);
}
} // namespace

std::string HtmlTextExtractor::removeScriptAndStyle(const std::string& html) {
    std::string result;
    result.reserve(html.size());

    // Each search remembers its next hit and is only repeated once the cursor passes it, and a
    // closing token that is missing once is missing for the rest of the document. Without this,
    // unclosed "<script" or many "<!---->" blocks rescanned the tail per occurrence (quadratic).
    constexpr size_t kUnknown = std::string::npos - 1;
    size_t nextScript = kUnknown;
    size_t nextStyle = kUnknown;
    size_t nextComment = kUnknown;
    bool noScriptEnd = false;
    bool noStyleEnd = false;
    bool noCommentEnd = false;
    auto refresh = [&](size_t& cached, size_t from, auto&& finder) {
        if (cached == kUnknown || (cached != std::string::npos && cached < from)) {
            cached = finder(from);
        }
    };

    size_t last_pos = 0;
    while (last_pos < html.size()) {
        refresh(nextScript, last_pos,
                [&](size_t from) { return find_caseless(html, "<script", from); });
        refresh(nextStyle, last_pos,
                [&](size_t from) { return find_caseless(html, "<style", from); });
        refresh(nextComment, last_pos, [&](size_t from) { return html.find("<!--", from); });

        const size_t next_block = std::min({nextScript, nextStyle, nextComment});
        if (next_block == std::string::npos) {
            result.append(html, last_pos, std::string::npos);
            break;
        }

        result.append(html, last_pos, next_block - last_pos);

        auto skipBlock = [&](bool& missing, auto&& findEnd, size_t endLen) {
            const size_t end_tag = missing ? std::string::npos : findEnd(next_block);
            if (end_tag == std::string::npos) {
                missing = true;
                last_pos = next_block + 1; // Malformed, skip '<'
            } else {
                last_pos = end_tag + endLen;
            }
        };
        if (next_block == nextScript) {
            skipBlock(
                noScriptEnd, [&](size_t from) { return find_caseless(html, "</script>", from); },
                9);
        } else if (next_block == nextStyle) {
            skipBlock(
                noStyleEnd, [&](size_t from) { return find_caseless(html, "</style>", from); }, 8);
        } else { // comment
            skipBlock(noCommentEnd, [&](size_t from) { return html.find("-->", from); }, 3);
        }
    }
    return result;
}

std::string HtmlTextExtractor::convertBlockTagsToNewlines(const std::string& html) {
    // Use robust string parsing instead of regex to avoid stack overflow on large HTML
    std::string result;
    result.reserve(html.size() + html.size() / 10); // Reserve extra space for newlines

    // List of block-level tags that should be converted to newlines
    const std::vector<std::string> blockTags = {
        "p",       "div",     "h1",         "h2",     "h3",  "h4",    "h5",   "h6", "ul",
        "ol",      "li",      "blockquote", "pre",    "hr",  "table", "tr",   "td", "th",
        "section", "article", "header",     "footer", "nav", "aside", "main", "br"};

    size_t pos = 0;
    // Position of the next '>' at or after pos; recomputed only once the cursor passes it, so a
    // run of '<' without a closing '>' stays linear instead of rescanning per '<'.
    size_t next_gt = html.find('>');
    while (pos < html.size()) {
        if (html[pos] != '<') {
            result += html[pos];
            pos++;
            continue;
        }

        // Found a tag, check if it's a block tag
        if (next_gt != std::string::npos && next_gt < pos) {
            next_gt = html.find('>', pos);
        }
        size_t tag_end = next_gt;
        if (tag_end == std::string::npos) {
            result += html[pos];
            pos++;
            continue;
        }

        // Extract the tag content
        std::string tag_content = html.substr(pos + 1, tag_end - pos - 1);

        // Check if it's a closing tag
        bool is_closing = !tag_content.empty() && tag_content[0] == '/';
        if (is_closing) {
            tag_content = tag_content.substr(1);
        }

        // Get the tag name (first word, case-insensitive)
        size_t space_pos = tag_content.find_first_of(" \t\n\r/");
        std::string tag_name = tag_content.substr(0, space_pos);

        // Convert to lowercase for comparison
        std::string tag_lower = yams::common::asciiToLowerCopy(tag_name);

        // Check if this is a block tag
        bool is_block_tag =
            std::find(blockTags.begin(), blockTags.end(), tag_lower) != blockTags.end();

        if (is_block_tag) {
            result += '\n';
        }

        pos = tag_end + 1;
    }

    return result;
}

std::string HtmlTextExtractor::stripHtmlTags(const std::string& html) {
    std::string result;
    result.reserve(html.length());
    bool in_tag = false;
    for (char c : html) {
        if (c == '<') {
            in_tag = true;
        } else if (c == '>') {
            in_tag = false;
        } else if (!in_tag) {
            result += c;
        }
    }
    return result;
}

std::string HtmlTextExtractor::decodeHtmlEntities(const std::string& text) {
    std::string result;
    result.reserve(text.size());

    // Common HTML entities
    const std::vector<std::pair<std::string, std::string>> entities = {
        {"&amp;", "&"},      {"&lt;", "<"},   {"&gt;", ">"},     {"&quot;", "\""},
        {"&apos;", "'"},     {"&#39;", "'"},  {"&nbsp;", " "},   {"&ndash;", "-"},
        {"&mdash;", "--"},   {"&copy;", "©"}, {"&reg;", "®"},    {"&trade;", "™"},
        {"&hellip;", "..."}, {"&bull;", "•"}, {"&ldquo;", "\""}, {"&rdquo;", "\""},
        {"&lsquo;", "'"},    {"&rsquo;", "'"}};

    size_t pos = 0;
    while (pos < text.size()) {
        if (text[pos] != '&') {
            result += text[pos];
            pos++;
            continue;
        }

        // Found '&', check for entity
        bool decoded = false;

        // Check for named entities
        for (const auto& [entity, replacement] : entities) {
            if (text.compare(pos, entity.length(), entity) == 0) {
                result += replacement;
                pos += entity.length();
                decoded = true;
                break;
            }
        }

        if (decoded) {
            continue;
        }

        // Check for numeric entities &#123; (bounded window avoids O(N^2) scans without ';')
        if (pos + 2 < text.size() && text[pos + 1] == '#' &&
            std::isdigit(static_cast<unsigned char>(text[pos + 2]))) {
            const size_t windowLen = std::min<size_t>(8, text.size() - (pos + 2));
            const size_t relEnd = std::string_view(text).substr(pos + 2, windowLen).find(';');
            if (relEnd != std::string_view::npos) {
                const size_t end = pos + 2 + relEnd;
                std::string num_str = text.substr(pos + 2, relEnd);
                try {
                    int code = std::stoi(num_str);
                    if (code > 0 && code < 128) {
                        result += static_cast<char>(code);
                        pos = end + 1;
                        continue;
                    }
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Invalid number, keep as-is
                }
            }
        }

        // Check for hex entities &#x1A; (bounded window avoids O(N^2) scans without ';')
        if (pos + 3 < text.size() && text[pos + 1] == '#' &&
            (text[pos + 2] == 'x' || text[pos + 2] == 'X') &&
            std::isxdigit(static_cast<unsigned char>(text[pos + 3]))) {
            const size_t windowLen = std::min<size_t>(9, text.size() - (pos + 3));
            const size_t relEnd = std::string_view(text).substr(pos + 3, windowLen).find(';');
            if (relEnd != std::string_view::npos) {
                const size_t end = pos + 3 + relEnd;
                std::string hex_str = text.substr(pos + 3, relEnd);
                try {
                    int code = std::stoi(hex_str, nullptr, 16);
                    if (code > 0 && code < 128) {
                        result += static_cast<char>(code);
                        pos = end + 1;
                        continue;
                    }
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Invalid hex, keep as-is
                }
            }
        }

        // Not a recognized entity, keep the '&'
        result += text[pos];
        pos++;
    }

    return result;
}

std::string HtmlTextExtractor::cleanWhitespace(const std::string& text) {
    std::string result;
    result.reserve(text.size());

    bool lastWasSpace = false;
    bool lastWasNewline = false;
    int consecutiveNewlines = 0;

    for (char c : text) {
        if (c == '\n' || c == '\r') {
            if (!lastWasNewline) {
                consecutiveNewlines = 1;
                lastWasNewline = true;
                lastWasSpace = false;
            } else {
                consecutiveNewlines++;
            }

            // Limit to maximum 2 consecutive newlines
            if (consecutiveNewlines <= 2) {
                result += '\n';
            }
        } else if (std::isspace(static_cast<unsigned char>(c))) {
            if (!lastWasSpace && !lastWasNewline) {
                result += ' ';
                lastWasSpace = true;
            }
        } else {
            result += c;
            lastWasSpace = false;
            lastWasNewline = false;
            consecutiveNewlines = 0;
        }
    }

    // Trim leading and trailing whitespace
    auto start = result.find_first_not_of(" \n\r\t");
    if (start == std::string::npos) {
        return "";
    }

    auto end = result.find_last_not_of(" \n\r\t");
    return result.substr(start, end - start + 1);
}

std::string HtmlTextExtractor::extractTitle(const std::string& html) {
    // Use robust string parsing instead of regex to avoid stack overflow
    size_t title_start = find_caseless(html, "<title");
    if (title_start == std::string::npos) {
        return "";
    }

    // Find the end of the opening tag
    size_t content_start = html.find('>', title_start);
    if (content_start == std::string::npos) {
        return "";
    }
    content_start++; // Move past the '>'

    // Find the closing tag
    size_t content_end = find_caseless(html, "</title>", content_start);
    if (content_end == std::string::npos) {
        return "";
    }

    // Extract title content
    std::string title = html.substr(content_start, content_end - content_start);

    // Clean up the title
    title = stripHtmlTags(title);
    title = decodeHtmlEntities(title);
    title = cleanWhitespace(title);

    return title;
}

std::string HtmlTextExtractor::extractMetaDescription(const std::string& html) {
    // Use robust string parsing to find meta tags
    // Look for: <meta name="description" content="..."> or variations
    size_t pos = 0;
    while (pos < html.size()) {
        size_t meta_start = find_caseless(html, "<meta", pos);
        if (meta_start == std::string::npos) {
            break;
        }

        // Find the end of this meta tag
        size_t meta_end = html.find('>', meta_start);
        if (meta_end == std::string::npos) {
            break;
        }

        std::string meta_tag = html.substr(meta_start, meta_end - meta_start + 1);
        std::string meta_lower = yams::common::asciiToLowerCopy(meta_tag);

        // Check if this is a description meta tag
        bool is_description =
            (meta_lower.find("name=\"description\"") != std::string::npos ||
             meta_lower.find("name='description'") != std::string::npos ||
             meta_lower.find("property=\"og:description\"") != std::string::npos ||
             meta_lower.find("property='og:description'") != std::string::npos);

        if (is_description) {
            // Extract the content attribute value
            size_t content_pos = meta_lower.find("content=");
            if (content_pos != std::string::npos) {
                content_pos += 8; // Skip "content="

                // Find the quote character
                while (content_pos < meta_tag.size() &&
                       std::isspace(static_cast<unsigned char>(meta_tag[content_pos]))) {
                    content_pos++;
                }

                if (content_pos < meta_tag.size()) {
                    char quote = meta_tag[content_pos];
                    if (quote == '"' || quote == '\'') {
                        content_pos++; // Skip opening quote
                        size_t end_quote = meta_tag.find(quote, content_pos);
                        if (end_quote != std::string::npos) {
                            std::string description =
                                meta_tag.substr(content_pos, end_quote - content_pos);
                            description = decodeHtmlEntities(description);
                            return description;
                        }
                    }
                }
            }
        }

        pos = meta_end + 1;
    }

    return "";
}

} // namespace yams::extraction