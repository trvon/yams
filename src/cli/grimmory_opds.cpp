#include <yams/cli/grimmory_opds.h>

#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/crypto/hasher.h>
#include <yams/crypto/openssl_raii.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <fstream>
#include <sstream>

namespace yams::cli {

namespace {

constexpr std::uint64_t kMaxFeedBytes = 8ULL * 1024ULL * 1024ULL; // 8 MiB feed cap
constexpr std::size_t kMaxPasswordFileBytes = 4096;

std::string stripTrailingSlashes(std::string_view url) {
    while (!url.empty() && url.back() == '/') {
        url.remove_suffix(1);
    }
    return std::string(url);
}

std::string stripInlineTomlComment(std::string_view line) {
    bool inDouble = false;
    bool inSingle = false;
    bool escaped = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        const char ch = line[i];
        if (escaped) {
            escaped = false;
            continue;
        }
        if (inDouble && ch == '\\') {
            escaped = true;
            continue;
        }
        if (ch == '"' && !inSingle) {
            inDouble = !inDouble;
        } else if (ch == '\'' && !inDouble) {
            inSingle = !inSingle;
        } else if (ch == '#' && !inDouble && !inSingle) {
            return std::string(line.substr(0, i));
        }
    }
    return std::string(line);
}

std::vector<std::string> parseTomlStringArray(std::string_view raw) {
    std::string s(raw);
    yams::config::trim(s);
    if (s.size() >= 2 && s.front() == '[' && s.back() == ']') {
        s = s.substr(1, s.size() - 2);
    }
    std::vector<std::string> out;
    std::string current;
    bool inDouble = false;
    bool inSingle = false;
    bool escaped = false;
    auto flush = [&]() {
        auto item = yams::config::unquote_toml_value(std::move(current));
        yams::config::trim(item);
        if (!item.empty()) {
            out.push_back(std::move(item));
        }
        current.clear();
    };
    for (char ch : s) {
        if (escaped) {
            current.push_back(ch);
            escaped = false;
            continue;
        }
        if (inDouble && ch == '\\') {
            current.push_back(ch);
            escaped = true;
            continue;
        }
        if (ch == '"' && !inSingle) {
            inDouble = !inDouble;
            current.push_back(ch);
        } else if (ch == '\'' && !inDouble) {
            inSingle = !inSingle;
            current.push_back(ch);
        } else if (ch == ',' && !inDouble && !inSingle) {
            flush();
        } else {
            current.push_back(ch);
        }
    }
    flush();
    return out;
}

std::string base64Encode(std::string_view input) {
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((input.size() + 2) / 3) * 4);
    std::size_t i = 0;
    while (i + 3 <= input.size()) {
        const auto b0 = static_cast<unsigned char>(input[i]);
        const auto b1 = static_cast<unsigned char>(input[i + 1]);
        const auto b2 = static_cast<unsigned char>(input[i + 2]);
        out.push_back(kAlphabet[(b0 >> 2) & 0x3F]);
        out.push_back(kAlphabet[((b0 & 0x03) << 4) | ((b1 >> 4) & 0x0F)]);
        out.push_back(kAlphabet[((b1 & 0x0F) << 2) | ((b2 >> 6) & 0x03)]);
        out.push_back(kAlphabet[b2 & 0x3F]);
        i += 3;
    }
    const std::size_t rem = input.size() - i;
    if (rem == 1) {
        const auto b0 = static_cast<unsigned char>(input[i]);
        out.push_back(kAlphabet[(b0 >> 2) & 0x3F]);
        out.push_back(kAlphabet[(b0 & 0x03) << 4]);
        out.push_back('=');
        out.push_back('=');
    } else if (rem == 2) {
        const auto b0 = static_cast<unsigned char>(input[i]);
        const auto b1 = static_cast<unsigned char>(input[i + 1]);
        out.push_back(kAlphabet[(b0 >> 2) & 0x3F]);
        out.push_back(kAlphabet[((b0 & 0x03) << 4) | ((b1 >> 4) & 0x0F)]);
        out.push_back(kAlphabet[(b1 & 0x0F) << 2]);
        out.push_back('=');
    }
    return out;
}

std::string urlEncode(std::string_view raw) {
    static constexpr std::string_view kHex = "0123456789ABCDEF";
    std::string out;
    out.reserve(raw.size() * 3);
    for (unsigned char ch : raw) {
        if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') ||
            ch == '-' || ch == '_' || ch == '.' || ch == '~') {
            out.push_back(static_cast<char>(ch));
        } else {
            out.push_back('%');
            out.push_back(kHex[(ch >> 4) & 0x0F]);
            out.push_back(kHex[ch & 0x0F]);
        }
    }
    return out;
}

std::string decodeXmlEntities(std::string_view text) {
    std::string out;
    out.reserve(text.size());
    for (std::size_t i = 0; i < text.size(); ++i) {
        if (text[i] != '&') {
            out.push_back(text[i]);
            continue;
        }
        const auto semi = text.find(';', i + 1);
        if (semi == std::string_view::npos || semi - i > 12) {
            out.push_back(text[i]);
            continue;
        }
        const auto entity = text.substr(i + 1, semi - i - 1);
        if (entity == "amp") {
            out.push_back('&');
        } else if (entity == "lt") {
            out.push_back('<');
        } else if (entity == "gt") {
            out.push_back('>');
        } else if (entity == "quot") {
            out.push_back('"');
        } else if (entity == "apos") {
            out.push_back('\'');
        } else if (entity.size() >= 2 && entity[0] == '#') {
            try {
                unsigned long cp = 0;
                if (entity[1] == 'x' || entity[1] == 'X') {
                    cp = std::stoul(std::string(entity.substr(2)), nullptr, 16);
                } else {
                    cp = std::stoul(std::string(entity.substr(1)), nullptr, 10);
                }
                if (cp > 0 && cp < 128) {
                    out.push_back(static_cast<char>(cp));
                } else {
                    out.append(text.substr(i, semi - i + 1));
                }
            } catch (...) {
                out.append(text.substr(i, semi - i + 1));
            }
        } else {
            out.append(text.substr(i, semi - i + 1));
        }
        i = semi;
    }
    return out;
}

std::string resolveUrl(std::string_view baseUrl, std::string_view href) {
    if (href.empty()) {
        return {};
    }
    if (href.starts_with("http://") || href.starts_with("https://")) {
        return std::string(href);
    }
    const auto base = stripTrailingSlashes(baseUrl);
    if (base.empty()) {
        return std::string(href);
    }
    if (href.front() == '/') {
        const auto schemeEnd = base.find("://");
        if (schemeEnd != std::string::npos) {
            const auto pathStart = base.find('/', schemeEnd + 3);
            const auto origin = (pathStart == std::string::npos) ? base : base.substr(0, pathStart);
            return origin + std::string(href);
        }
        return base + std::string(href);
    }
    return base + "/" + std::string(href);
}

std::string extractAttribute(std::string_view tag, std::string_view attrName) {
    std::size_t pos = 0;
    while (pos < tag.size()) {
        const auto found = tag.find(attrName, pos);
        if (found == std::string_view::npos) {
            return {};
        }
        const bool boundaryBefore =
            (found == 0 || std::isspace(static_cast<unsigned char>(tag[found - 1])));
        const auto afterName = found + attrName.size();
        if (!boundaryBefore || afterName >= tag.size()) {
            pos = found + 1;
            continue;
        }
        std::size_t eq = afterName;
        while (eq < tag.size() && std::isspace(static_cast<unsigned char>(tag[eq]))) {
            ++eq;
        }
        if (eq >= tag.size() || tag[eq] != '=') {
            pos = found + 1;
            continue;
        }
        ++eq;
        while (eq < tag.size() && std::isspace(static_cast<unsigned char>(tag[eq]))) {
            ++eq;
        }
        if (eq >= tag.size() || (tag[eq] != '"' && tag[eq] != '\'')) {
            pos = found + 1;
            continue;
        }
        const char quote = tag[eq++];
        const auto end = tag.find(quote, eq);
        if (end == std::string_view::npos) {
            return {};
        }
        return decodeXmlEntities(tag.substr(eq, end - eq));
    }
    return {};
}

std::string extractTagText(std::string_view block, std::string_view tagName) {
    const std::string openPrefix = "<" + std::string(tagName);
    const std::string closeTag = "</" + std::string(tagName) + ">";
    std::size_t pos = 0;
    while (pos < block.size()) {
        const auto start = block.find(openPrefix, pos);
        if (start == std::string_view::npos) {
            return {};
        }
        const auto afterName = start + openPrefix.size();
        if (afterName >= block.size() ||
            (block[afterName] != '>' &&
             !std::isspace(static_cast<unsigned char>(block[afterName])) &&
             block[afterName] != '/')) {
            pos = afterName;
            continue;
        }
        const auto gt = block.find('>', afterName);
        if (gt == std::string_view::npos) {
            return {};
        }
        if (gt > afterName && block[gt - 1] == '/') {
            return {};
        }
        const auto end = block.find(closeTag, gt + 1);
        if (end == std::string_view::npos) {
            return {};
        }
        std::string content(block.substr(gt + 1, end - (gt + 1)));
        // Strip CDATA wrapper if present
        yams::config::trim(content);
        if (content.starts_with("<![CDATA[") && content.ends_with("]]>")) {
            content = content.substr(9, content.size() - 12);
        } else {
            content = decodeXmlEntities(content);
        }
        yams::config::trim(content);
        return content;
    }
    return {};
}

bool isAllDigits(std::string_view s) {
    return !s.empty() &&
           std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isdigit(c) != 0; });
}

std::string extensionForMime(std::string_view mime) {
    if (mime.find("epub") != std::string_view::npos) {
        return ".epub";
    }
    if (mime.find("pdf") != std::string_view::npos) {
        return ".pdf";
    }
    if (mime.find("cbz") != std::string_view::npos) {
        return ".cbz";
    }
    if (mime.find("cbr") != std::string_view::npos) {
        return ".cbr";
    }
    if (mime.find("mobi") != std::string_view::npos) {
        return ".mobi";
    }
    if (mime.find("azw") != std::string_view::npos) {
        return ".azw3";
    }
    return ".bin";
}

std::string sanitizeSlug(std::string_view raw, std::size_t maxLen = 64) {
    std::string out;
    out.reserve(std::min(raw.size(), maxLen));
    bool lastDash = false;
    for (unsigned char ch : raw) {
        if (out.size() >= maxLen) {
            break;
        }
        if (std::isalnum(ch)) {
            out.push_back(static_cast<char>(std::tolower(ch)));
            lastDash = false;
        } else if (!lastDash && !out.empty()) {
            out.push_back('-');
            lastDash = true;
        }
    }
    while (!out.empty() && out.back() == '-') {
        out.pop_back();
    }
    return out.empty() ? "book" : out;
}

} // namespace

Result<GrimmoryInstanceConfig>
GrimmoryRegistryConfig::resolveInstance(std::string_view requestedName) const {
    if (instances.empty()) {
        return Error{
            ErrorCode::NotFound,
            "no Grimmory instances configured in config.toml ([grimmory.instances.<name>])"};
    }
    std::string target(requestedName);
    if (target.empty()) {
        if (!defaultInstance.empty()) {
            target = defaultInstance;
        } else if (instances.size() == 1) {
            return instances.begin()->second;
        } else {
            return Error{ErrorCode::InvalidArgument,
                         "multiple Grimmory instances configured; pass --instance <name> or set "
                         "[grimmory] default_instance"};
        }
    }
    auto it = instances.find(target);
    if (it == instances.end()) {
        return Error{ErrorCode::NotFound, "unknown Grimmory instance '" + target + "'"};
    }
    return it->second;
}

Result<GrimmoryRegistryConfig> parseGrimmoryConfigToml(std::string_view tomlContent) {
    GrimmoryRegistryConfig registry;
    std::string currentSection;
    std::istringstream in{std::string(tomlContent)};
    std::string rawLine;
    while (std::getline(in, rawLine)) {
        std::string line = stripInlineTomlComment(rawLine);
        yams::config::trim(line);
        if (line.empty()) {
            continue;
        }
        if (line.front() == '[' && line.back() == ']') {
            currentSection = line.substr(1, line.size() - 2);
            yams::config::trim(currentSection);
            continue;
        }
        const auto eq = line.find('=');
        if (eq == std::string::npos) {
            continue;
        }
        std::string key = line.substr(0, eq);
        std::string rawVal = line.substr(eq + 1);
        yams::config::trim(key);
        yams::config::trim(rawVal);

        if (currentSection == "grimmory") {
            if (key == "default_instance") {
                registry.defaultInstance = yams::config::unquote_toml_value(rawVal);
            }
            continue;
        }

        constexpr std::string_view kPrefix = "grimmory.instances.";
        if (currentSection.starts_with(kPrefix)) {
            std::string instName = currentSection.substr(kPrefix.size());
            instName = yams::config::unquote_toml_value(instName);
            if (instName.empty()) {
                continue;
            }
            auto& inst = registry.instances[instName];
            inst.name = instName;
            if (key == "base_url" || key == "url") {
                inst.baseUrl = stripTrailingSlashes(yams::config::unquote_toml_value(rawVal));
            } else if (key == "username" || key == "user") {
                inst.username = yams::config::unquote_toml_value(rawVal);
            } else if (key == "password_file") {
                inst.passwordFile =
                    yams::config::expand_tilde(yams::config::unquote_toml_value(rawVal)).string();
            } else if (key == "password_env") {
                inst.passwordEnv = yams::config::unquote_toml_value(rawVal);
            } else if (key == "password") {
                inst.password = yams::config::unquote_toml_value(rawVal);
            } else if (key == "ca_path") {
                inst.caPath =
                    yams::config::expand_tilde(yams::config::unquote_toml_value(rawVal)).string();
            } else if (key == "insecure") {
                inst.insecure = yams::config::parse_bool(rawVal, false);
            } else if (key == "timeout_ms") {
                try {
                    const auto v = std::stoull(yams::config::unquote_toml_value(rawVal));
                    if (v >= 1000 && v <= 3600000) {
                        inst.timeoutMs = static_cast<std::uint32_t>(v);
                    }
                } catch (...) {
                }
            } else if (key == "max_bytes") {
                try {
                    const auto v = std::stoull(yams::config::unquote_toml_value(rawVal));
                    if (v > 0) {
                        inst.maxBytes = v;
                    }
                } catch (...) {
                }
            } else if (key == "tags") {
                inst.tags = parseTomlStringArray(rawVal);
            }
        }
    }

    for (const auto& [name, inst] : registry.instances) {
        if (inst.baseUrl.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Grimmory instance '" + name + "' is missing base_url"};
        }
        if (!inst.baseUrl.starts_with("http://") && !inst.baseUrl.starts_with("https://")) {
            return Error{ErrorCode::InvalidArgument,
                         "Grimmory instance '" + name + "' base_url must use http:// or https://"};
        }
    }
    return registry;
}

Result<GrimmoryRegistryConfig> loadGrimmoryConfig(const std::filesystem::path& configPath) {
    if (configPath.empty() || !std::filesystem::exists(configPath)) {
        return GrimmoryRegistryConfig{};
    }
    std::ifstream in(configPath);
    if (!in) {
        return Error{ErrorCode::IOError, "failed to open config file: " + configPath.string()};
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    return parseGrimmoryConfigToml(ss.str());
}

Result<std::string> resolveGrimmoryPassword(const GrimmoryInstanceConfig& instance) {
    if (!instance.passwordFile.empty()) {
        auto fileRes = yams::common::readProtectedFile(instance.passwordFile, kMaxPasswordFileBytes,
                                                       "Grimmory OPDS password",
                                                       /*ownerOnlyRead=*/true);
        if (!fileRes) {
            return fileRes.error();
        }
        std::string pwd = std::move(fileRes.value());
        yams::config::trim(pwd);
        if (pwd.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Grimmory password_file is empty for instance '" + instance.name + "'"};
        }
        return pwd;
    }
    if (!instance.passwordEnv.empty()) {
        auto envVal = yams::config::getenv_nonempty(instance.passwordEnv);
        if (!envVal) {
            return Error{ErrorCode::NotFound, "environment variable '" + instance.passwordEnv +
                                                  "' is not set for Grimmory instance '" +
                                                  instance.name + "'"};
        }
        return std::move(*envVal);
    }
    if (!instance.password.empty()) {
        return instance.password;
    }
    return Error{ErrorCode::NotFound, "no OPDS password configured for Grimmory instance '" +
                                          instance.name + "' (set password_file or password_env)"};
}

std::string extractGrimmoryBookId(std::string_view atomId) {
    std::string trimmed(atomId);
    yams::config::trim(trimmed);
    const auto lastColon = trimmed.rfind(':');
    if (lastColon != std::string::npos && lastColon + 1 < trimmed.size()) {
        const auto suffix = std::string_view(trimmed).substr(lastColon + 1);
        if (isAllDigits(suffix)) {
            return std::string(suffix);
        }
    }
    return trimmed;
}

std::string buildGrimmoryDocumentName(std::string_view instanceName, const GrimmoryOpdsEntry& entry,
                                      std::string_view fallbackMime) {
    const std::string inst = sanitizeSlug(instanceName, 32);
    const std::string idPart = entry.bookId.empty() ? "unknown" : sanitizeSlug(entry.bookId, 32);
    const std::string titlePart = sanitizeSlug(entry.title, 64);
    const std::string_view mime =
        !entry.acquisitionType.empty() ? std::string_view(entry.acquisitionType) : fallbackMime;
    return "grimmory/" + inst + "/" + idPart + "-" + titlePart + extensionForMime(mime);
}

Result<GrimmoryOpdsFeed> parseOpdsAtomFeed(std::string_view xml, std::string_view baseUrl) {
    if (xml.find("<feed") == std::string_view::npos) {
        return Error{ErrorCode::InvalidData, "OPDS response is not an Atom <feed> document"};
    }

    GrimmoryOpdsFeed feed;

    // Extract feed-level header (before first <entry>)
    const auto firstEntryPos = xml.find("<entry");
    const auto headerSlice =
        (firstEntryPos == std::string_view::npos) ? xml : xml.substr(0, firstEntryPos);
    feed.title = extractTagText(headerSlice, "title");

    // Extract rel="next" pagination link from feed header
    {
        std::size_t pos = 0;
        while (pos < headerSlice.size()) {
            const auto start = headerSlice.find("<link", pos);
            if (start == std::string_view::npos) {
                break;
            }
            const auto end = headerSlice.find('>', start);
            if (end == std::string_view::npos) {
                break;
            }
            const auto tag = headerSlice.substr(start, end - start + 1);
            if (extractAttribute(tag, "rel") == "next") {
                feed.nextHref = resolveUrl(baseUrl, extractAttribute(tag, "href"));
                break;
            }
            pos = end + 1;
        }
    }

    // Parse each <entry>...</entry>
    std::size_t pos = (firstEntryPos == std::string_view::npos) ? xml.size() : firstEntryPos;
    while (pos < xml.size()) {
        const auto start = xml.find("<entry", pos);
        if (start == std::string_view::npos) {
            break;
        }
        const auto openEnd = xml.find('>', start);
        if (openEnd == std::string_view::npos) {
            return Error{ErrorCode::InvalidData, "malformed OPDS <entry> opening tag"};
        }
        const auto closeStart = xml.find("</entry>", openEnd + 1);
        if (closeStart == std::string_view::npos) {
            return Error{ErrorCode::InvalidData, "unterminated OPDS <entry> element"};
        }
        const auto block = xml.substr(openEnd + 1, closeStart - (openEnd + 1));
        pos = closeStart + 8;

        GrimmoryOpdsEntry entry;
        entry.atomId = extractTagText(block, "id");
        entry.bookId = extractGrimmoryBookId(entry.atomId);
        entry.title = extractTagText(block, "title");
        entry.summary = extractTagText(block, "summary");
        if (entry.summary.empty()) {
            entry.summary = extractTagText(block, "content");
        }
        entry.updated = extractTagText(block, "updated");

        // Extract all <author><name>...</name></author>
        std::size_t aPos = 0;
        while (aPos < block.size()) {
            const auto aStart = block.find("<author", aPos);
            if (aStart == std::string_view::npos) {
                break;
            }
            const auto aEnd = block.find("</author>", aStart);
            if (aEnd == std::string_view::npos) {
                break;
            }
            auto name = extractTagText(block.substr(aStart, aEnd - aStart), "name");
            if (!name.empty()) {
                entry.authors.push_back(std::move(name));
            }
            aPos = aEnd + 9;
        }

        // Extract <category term="..." label="..."/>
        std::size_t cPos = 0;
        while (cPos < block.size()) {
            const auto cStart = block.find("<category", cPos);
            if (cStart == std::string_view::npos) {
                break;
            }
            const auto cEnd = block.find('>', cStart);
            if (cEnd == std::string_view::npos) {
                break;
            }
            const auto tag = block.substr(cStart, cEnd - cStart + 1);
            auto label = extractAttribute(tag, "label");
            if (label.empty()) {
                label = extractAttribute(tag, "term");
            }
            if (!label.empty()) {
                entry.categories.push_back(std::move(label));
            }
            cPos = cEnd + 1;
        }

        // Extract first acquisition <link rel="http://opds-spec.org/acquisition..." .../>
        std::size_t lPos = 0;
        while (lPos < block.size()) {
            const auto lStart = block.find("<link", lPos);
            if (lStart == std::string_view::npos) {
                break;
            }
            const auto lEnd = block.find('>', lStart);
            if (lEnd == std::string_view::npos) {
                break;
            }
            const auto tag = block.substr(lStart, lEnd - lStart + 1);
            const auto rel = extractAttribute(tag, "rel");
            if (rel.starts_with("http://opds-spec.org/acquisition")) {
                entry.acquisitionHref = resolveUrl(baseUrl, extractAttribute(tag, "href"));
                entry.acquisitionType = extractAttribute(tag, "type");
                break;
            }
            lPos = lEnd + 1;
        }

        feed.entries.push_back(std::move(entry));
    }

    return feed;
}

GrimmoryOpdsClient::GrimmoryOpdsClient(GrimmoryInstanceConfig config,
                                       std::shared_ptr<downloader::IHttpAdapter> http)
    : config_(std::move(config)),
      http_(http ? std::move(http)
                 : std::shared_ptr<downloader::IHttpAdapter>(downloader::makeCurlHttpAdapter())) {
    config_.baseUrl = stripTrailingSlashes(config_.baseUrl);
}

Result<std::string> GrimmoryOpdsClient::fetchBytes(std::string_view url, bool authenticate,
                                                   std::string_view acceptHeader,
                                                   std::uint64_t maxBytes) const {
    if (!http_) {
        return Error{ErrorCode::NotInitialized, "HTTP adapter not initialized"};
    }
    std::vector<downloader::Header> headers;
    if (!acceptHeader.empty()) {
        headers.push_back({"Accept", std::string(acceptHeader)});
    }
    std::string authPair;
    yams::crypto::ScopedCleanse cleanseAuth(authPair);
    if (authenticate) {
        if (config_.username.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Grimmory instance '" + config_.name + "' is missing username"};
        }
        auto pwdRes = resolveGrimmoryPassword(config_);
        if (!pwdRes) {
            return pwdRes.error();
        }
        std::string pwd = std::move(pwdRes.value());
        yams::crypto::ScopedCleanse cleansePwd(pwd);
        authPair = config_.username + ":" + pwd;
        headers.push_back({"Authorization", "Basic " + base64Encode(authPair)});
    }

    downloader::TlsConfig tls;
    tls.insecure = config_.insecure;
    tls.caPath = config_.caPath;

    std::string buffer;
    bool limitExceeded = false;
    auto sink = [&](std::span<const std::byte> chunk) -> downloader::Expected<void> {
        if (maxBytes > 0 && buffer.size() + chunk.size() > maxBytes) {
            limitExceeded = true;
            return downloader::Error{downloader::ErrorCode::PolicyViolation,
                                     "response exceeds max_bytes limit (" +
                                         std::to_string(maxBytes) + " bytes)"};
        }
        buffer.append(reinterpret_cast<const char*>(chunk.data()), chunk.size());
        return {};
    };

    auto res = http_->fetchRange(url, headers, 0, 0, tls, std::nullopt,
                                 std::chrono::milliseconds(config_.timeoutMs), sink, {}, {});
    if (!res.ok()) {
        if (limitExceeded) {
            return Error{ErrorCode::InvalidArgument, res.error().message};
        }
        const auto code = (res.error().code == downloader::ErrorCode::Timeout)
                              ? ErrorCode::Timeout
                              : ErrorCode::NetworkError;
        return Error{code, res.error().message.empty() ? "Grimmory HTTP request failed"
                                                       : res.error().message};
    }
    return buffer;
}

Result<bool> GrimmoryOpdsClient::healthcheck() const {
    const std::string url = config_.baseUrl + "/api/v1/healthcheck";
    auto body = fetchBytes(url, /*authenticate=*/false, "application/json", 64ULL * 1024ULL);
    if (!body) {
        return body.error();
    }
    return true;
}

Result<GrimmoryOpdsFeed> GrimmoryOpdsClient::search(std::string_view query, std::uint32_t page,
                                                    std::uint32_t size) const {
    std::string url;
    if (query.empty()) {
        url = config_.baseUrl + "/api/v1/opds/catalog?page=" + std::to_string(page) +
              "&size=" + std::to_string(size);
    } else {
        url = config_.baseUrl + "/api/v1/opds/search?q=" + urlEncode(query) +
              "&page=" + std::to_string(page) + "&size=" + std::to_string(size);
    }
    return fetchFeedUrl(url);
}

Result<GrimmoryOpdsFeed> GrimmoryOpdsClient::fetchFeedUrl(std::string_view feedUrl) const {
    const std::string resolved = resolveUrl(config_.baseUrl, feedUrl);
    auto xmlRes =
        fetchBytes(resolved, /*authenticate=*/true, "application/atom+xml", kMaxFeedBytes);
    if (!xmlRes) {
        return xmlRes.error();
    }
    return parseOpdsAtomFeed(xmlRes.value(), config_.baseUrl);
}

Result<GrimmoryDownloadedBook>
GrimmoryOpdsClient::downloadBook(std::string_view bookIdOrHref, std::string_view expectedMime,
                                 std::uint64_t maxBytesOverride) const {
    if (bookIdOrHref.empty()) {
        return Error{ErrorCode::InvalidArgument, "book ID or acquisition URL is required"};
    }
    std::string url;
    std::string bookId;
    if (bookIdOrHref.starts_with("http://") || bookIdOrHref.starts_with("https://") ||
        bookIdOrHref.starts_with("/")) {
        url = resolveUrl(config_.baseUrl, bookIdOrHref);
        bookId = extractGrimmoryBookId(bookIdOrHref);
    } else {
        bookId = extractGrimmoryBookId(bookIdOrHref);
        if (!isAllDigits(bookId)) {
            return Error{ErrorCode::InvalidArgument,
                         "Grimmory book download requires a numeric book ID or acquisition URL, "
                         "got '" +
                             std::string(bookIdOrHref) + "'"};
        }
        url = config_.baseUrl + "/api/v1/opds/" + bookId + "/download";
    }

    const std::uint64_t cap = (maxBytesOverride > 0) ? maxBytesOverride : config_.maxBytes;
    auto bytesRes =
        fetchBytes(url, /*authenticate=*/true,
                   expectedMime.empty() ? "application/octet-stream" : expectedMime, cap);
    if (!bytesRes) {
        return bytesRes.error();
    }

    auto hasher = yams::crypto::createSHA256Hasher();
    hasher->init();
    const auto& payload = bytesRes.value();
    hasher->update(std::span<const std::byte>(reinterpret_cast<const std::byte*>(payload.data()),
                                              payload.size()));

    GrimmoryDownloadedBook out;
    out.bookId = std::move(bookId);
    out.sha256Hex = hasher->finalize();
    out.mimeType = expectedMime.empty() ? "application/octet-stream" : std::string(expectedMime);
    out.suggestedName = "grimmory-" + sanitizeSlug(out.bookId, 32) + extensionForMime(out.mimeType);
    out.bytes = std::move(bytesRes.value());
    return out;
}

} // namespace yams::cli
