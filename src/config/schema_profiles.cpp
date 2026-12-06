// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/config/schema_profiles.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <system_error>

#include <spdlog/spdlog.h>

#include <yams/config/config_helpers.h>
#include <yams/config/detail/config_parse_utils.h>

namespace yams::config {

namespace {

constexpr std::size_t kMaxCachedSchemaFiles = 16;

struct CachedSchemaFile {
    std::uintmax_t fileSize{0};
    std::filesystem::file_time_type::rep mtimeCount{0};
    std::shared_ptr<const SchemaProfileSet> profiles;
    std::optional<Error> loadError;
};

struct SchemaProfileCache {
    std::mutex mutex;
    std::unordered_map<std::string, CachedSchemaFile> entries;
    std::atomic<bool> nonEmpty{false};
};

SchemaProfileCache& schemaProfileCache() {
    static auto* cache = new SchemaProfileCache();
    return *cache;
}

std::string lowercaseAscii(std::string_view input) {
    std::string out(input);
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return out;
}

bool containsWhitespace(std::string_view text) {
    return std::any_of(text.begin(), text.end(),
                       [](unsigned char c) { return std::isspace(c) != 0; });
}

std::string joinStrings(const std::vector<std::string>& items, std::string_view separator) {
    std::string out;
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i > 0) {
            out += separator;
        }
        out += items[i];
    }
    return out;
}

/// Consume one TOML quoted string starting at `text[pos]` (either `"` with `\"`/`\\` escapes
/// or literal `'`). Advances `pos` past the closing quote and returns the decoded value.
Result<std::string> consumeQuotedString(std::string_view text, std::size_t& pos,
                                        std::size_t lineNumber) {
    const char quote = text[pos];
    const std::size_t start = pos;
    ++pos;
    bool escaped = false;
    while (pos < text.size()) {
        const char ch = text[pos];
        if (quote == '"' && escaped) {
            escaped = false;
            ++pos;
            continue;
        }
        if (quote == '"' && ch == '\\') {
            escaped = true;
            ++pos;
            continue;
        }
        if (ch == quote) {
            ++pos;
            return unquote_toml_value(std::string(text.substr(start, pos - start)));
        }
        ++pos;
    }
    return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                             ": unclosed string quote"};
}

/// Strip an unquoted `#` inline comment from a single line while validating quote balance.
Result<std::string> stripLineCommentChecked(std::string_view raw, std::size_t lineNumber) {
    std::size_t pos = 0;
    while (pos < raw.size()) {
        const char ch = raw[pos];
        if (ch == '"' || ch == '\'') {
            auto quoted = consumeQuotedString(raw, pos, lineNumber);
            if (!quoted) {
                return quoted.error();
            }
            continue;
        }
        if (ch == '#') {
            std::string out(raw.substr(0, pos));
            trim(out);
            return out;
        }
        ++pos;
    }
    std::string out(raw);
    trim(out);
    return out;
}

enum class TomlValueKind {
    BareScalar,
    QuotedScalar,
    Array,
};

struct ParsedTomlValue {
    TomlValueKind kind{TomlValueKind::BareScalar};
    std::string scalar;
    std::vector<std::string> items;
};

/// Parse the inner body of a flat or multiline TOML `[...]` array.
/// Enforces comma separators between elements and rejects nested arrays.
Result<std::vector<std::string>> parseArrayElements(std::string_view body,
                                                    std::size_t startLineNumber) {
    std::vector<std::string> items;
    std::size_t pos = 0;
    std::size_t lineNumber = startLineNumber;

    const auto skipWs = [&]() {
        while (pos < body.size() && std::isspace(static_cast<unsigned char>(body[pos])) != 0) {
            if (body[pos] == '\n') {
                ++lineNumber;
            }
            ++pos;
        }
    };

    bool expectElement = true;
    while (true) {
        skipWs();
        if (pos >= body.size()) {
            break;
        }

        if (!expectElement) {
            if (body[pos] != ',') {
                return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                         std::to_string(lineNumber) +
                                                         ": expected ',' between array elements"};
            }
            ++pos;
            expectElement = true;
            continue;
        }

        const char ch = body[pos];
        if (ch == ',') {
            return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                     std::to_string(lineNumber) +
                                                     ": unexpected empty array element"};
        }
        if (ch == '[' || ch == ']') {
            return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                     std::to_string(lineNumber) +
                                                     ": nested arrays are not supported"};
        }

        if (ch == '"' || ch == '\'') {
            auto decoded = consumeQuotedString(body, pos, lineNumber);
            if (!decoded) {
                return decoded.error();
            }
            items.push_back(std::move(decoded.value()));
        } else {
            const std::size_t start = pos;
            while (pos < body.size() && body[pos] != ',' &&
                   std::isspace(static_cast<unsigned char>(body[pos])) == 0) {
                if (body[pos] == '[' || body[pos] == ']' || body[pos] == '"' || body[pos] == '\'') {
                    return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                             std::to_string(lineNumber) +
                                                             ": malformed array element"};
                }
                ++pos;
            }
            items.emplace_back(body.substr(start, pos - start));
        }
        expectElement = false;
    }

    return items;
}

/// Parse one value on a `key = <value>` line, reading continuation lines for multiline arrays.
Result<ParsedTomlValue> parseTomlValue(std::ifstream& file, std::string_view rawRestOfLine,
                                       std::size_t& lineNumber) {
    const std::size_t startLine = lineNumber;
    auto cleanedFirst = stripLineCommentChecked(rawRestOfLine, lineNumber);
    if (!cleanedFirst) {
        return cleanedFirst.error();
    }
    const std::string& first = cleanedFirst.value();
    if (first.empty()) {
        return Error{ErrorCode::InvalidData,
                     "Invalid schemas.toml line " + std::to_string(lineNumber) + ": missing value"};
    }

    // Quoted scalar: preserve token kind so values like "[research]" or "foo\"bar" stay scalars.
    if (first.front() == '"' || first.front() == '\'') {
        std::size_t pos = 0;
        auto decoded = consumeQuotedString(first, pos, lineNumber);
        if (!decoded) {
            return decoded.error();
        }
        if (pos < first.size()) {
            return Error{ErrorCode::InvalidData,
                         "Invalid schemas.toml line " + std::to_string(lineNumber) +
                             ": unexpected trailing characters after quoted value"};
        }
        return ParsedTomlValue{
            .kind = TomlValueKind::QuotedScalar, .scalar = std::move(decoded.value()), .items = {}};
    }

    // Array (single-line or multiline).
    if (first.front() == '[') {
        std::string arrayBody;
        std::string currentLine = first;
        bool openingSeen = false;
        bool closed = false;

        while (true) {
            std::size_t pos = 0;
            while (pos < currentLine.size()) {
                const char ch = currentLine[pos];
                if (ch == '"' || ch == '\'') {
                    const std::size_t start = pos;
                    auto quoted = consumeQuotedString(currentLine, pos, lineNumber);
                    if (!quoted) {
                        return quoted.error();
                    }
                    arrayBody.append(currentLine, start, pos - start);
                    continue;
                }
                if (ch == '[') {
                    if (openingSeen) {
                        return Error{ErrorCode::InvalidData,
                                     "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                         ": nested arrays are not supported"};
                    }
                    openingSeen = true;
                    ++pos;
                    continue;
                }
                if (ch == ']') {
                    ++pos;
                    std::string trailing(currentLine.substr(pos));
                    trim(trailing);
                    if (!trailing.empty()) {
                        return Error{ErrorCode::InvalidData,
                                     "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                         ": unexpected trailing characters after array"};
                    }
                    closed = true;
                    break;
                }
                arrayBody.push_back(ch);
                ++pos;
            }

            if (closed) {
                break;
            }

            std::string nextRaw;
            if (!std::getline(file, nextRaw)) {
                return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                         std::to_string(startLine) +
                                                         ": unclosed array"};
            }
            ++lineNumber;
            auto cleanedNext = stripLineCommentChecked(nextRaw, lineNumber);
            if (!cleanedNext) {
                return cleanedNext.error();
            }
            arrayBody.push_back('\n');
            currentLine = std::move(cleanedNext.value());
        }

        auto items = parseArrayElements(arrayBody, startLine);
        if (!items) {
            return items.error();
        }
        return ParsedTomlValue{
            .kind = TomlValueKind::Array, .scalar = {}, .items = std::move(items.value())};
    }

    // Bare scalar (e.g. true, false, unquoted identifier).
    if (first.find_first_of("\"'[]") != std::string::npos) {
        return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                 std::to_string(lineNumber) +
                                                 ": malformed scalar value"};
    }
    return ParsedTomlValue{.kind = TomlValueKind::BareScalar, .scalar = first, .items = {}};
}

/// Convert a parsed TOML value into a list of strings (arrays keep elements verbatim;
/// scalars split on commas when non-empty).
std::vector<std::string> toStringList(const ParsedTomlValue& value) {
    if (value.kind == TomlValueKind::Array) {
        return value.items;
    }
    if (value.scalar.empty()) {
        return {};
    }
    std::vector<std::string> items;
    std::size_t start = 0;
    while (start <= value.scalar.size()) {
        const auto comma = value.scalar.find(',', start);
        std::string item = comma == std::string::npos ? value.scalar.substr(start)
                                                      : value.scalar.substr(start, comma - start);
        trim(item);
        if (!item.empty()) {
            items.push_back(std::move(item));
        }
        if (comma == std::string::npos) {
            break;
        }
        start = comma + 1;
    }
    return items;
}

Result<void> applyProfileField(SchemaProfile& profile, std::string_view fieldPath,
                               const ParsedTomlValue& value) {
    if (fieldPath.starts_with("enum.")) {
        std::string metaKey(fieldPath.substr(5));
        trim(metaKey);
        if (metaKey.empty()) {
            return Error{ErrorCode::InvalidData,
                         "Invalid schemas.toml: empty enum key in profile '" + profile.name + "'"};
        }
        profile.enums[metaKey] = toStringList(value);
        return Result<void>{};
    }

    if (fieldPath == "match_metadata") {
        profile.matchMetadata.clear();
        for (const auto& item : toStringList(value)) {
            const auto eqPos = item.find('=');
            if (eqPos == std::string::npos) {
                return Error{ErrorCode::InvalidData, "Invalid match_metadata entry '" + item +
                                                         "' in profile '" + profile.name +
                                                         "' (expected key=value)"};
            }
            std::string k = item.substr(0, eqPos);
            std::string v = item.substr(eqPos + 1);
            trim(k);
            trim(v);
            if (k.empty()) {
                return Error{ErrorCode::InvalidData, "Invalid match_metadata entry '" + item +
                                                         "' in profile '" + profile.name +
                                                         "' (empty key)"};
            }
            profile.matchMetadata.push_back(
                SchemaMetadataMatcher{.key = std::move(k), .value = std::move(v)});
        }
        return Result<void>{};
    }

    if (fieldPath == "match_collection") {
        profile.matchCollections = toStringList(value);
        return Result<void>{};
    }
    if (fieldPath == "match_tag") {
        profile.matchTags = toStringList(value);
        return Result<void>{};
    }
    if (fieldPath == "required") {
        profile.required = toStringList(value);
        return Result<void>{};
    }
    if (fieldPath == "optional") {
        profile.optional = toStringList(value);
        return Result<void>{};
    }

    if (fieldPath == "default" || fieldPath == "allow_extra") {
        if (value.kind == TomlValueKind::Array) {
            return Error{ErrorCode::InvalidData, "Invalid boolean array for '" +
                                                     std::string(fieldPath) + "' in profile '" +
                                                     profile.name + "'"};
        }
        const auto parsed = detail::parseTomlBool(value.scalar);
        if (!parsed) {
            return Error{ErrorCode::InvalidData, "Invalid boolean '" + value.scalar + "' for '" +
                                                     std::string(fieldPath) + "' in profile '" +
                                                     profile.name + "'"};
        }
        if (fieldPath == "default") {
            profile.isDefault = *parsed;
        } else {
            profile.allowExtra = *parsed;
        }
        return Result<void>{};
    }

    if (fieldPath == "mode") {
        if (value.kind == TomlValueKind::Array) {
            return Error{ErrorCode::InvalidData, "Invalid mode array in profile '" + profile.name +
                                                     "' (expected 'error' or 'warn')"};
        }
        std::string normalized = lowercaseAscii(value.scalar);
        trim(normalized);
        if (normalized == "error") {
            profile.mode = SchemaValidationMode::Error;
        } else if (normalized == "warn") {
            profile.mode = SchemaValidationMode::Warn;
        } else {
            return Error{ErrorCode::InvalidData, "Invalid mode '" + value.scalar +
                                                     "' in profile '" + profile.name +
                                                     "' (expected 'error' or 'warn')"};
        }
        return Result<void>{};
    }

    return Error{ErrorCode::InvalidData, "Unknown key '" + std::string(fieldPath) +
                                             "' in schema profile '" + profile.name + "'"};
}

bool isReservedInternalKey(std::string_view key) {
    return key == "schema" || key == "collection" || key == "session" || key == "session_id" ||
           key == "session_uuid" || key == "instance_id" || key == "tag" ||
           key.starts_with("tag:") || key.starts_with("yams:") || key.starts_with("__yams_");
}

std::string resolveEffectiveCollection(const SchemaValidationInput& input) {
    if (!input.collection.empty()) {
        return input.collection;
    }
    if (const auto it = input.metadata.find("collection"); it != input.metadata.end()) {
        return it->second;
    }
    return {};
}

std::unordered_set<std::string> collectEffectiveTags(const SchemaValidationInput& input) {
    std::unordered_set<std::string> tags;
    for (const auto& tag : input.tags) {
        if (!tag.empty()) {
            tags.insert(tag);
        }
    }
    for (const auto& [key, value] : input.metadata) {
        if (key.starts_with("tag:")) {
            if (!value.empty()) {
                const auto suffix = key.substr(4);
                if (!suffix.empty()) {
                    tags.insert(suffix);
                }
            }
        } else if (key == "tag" && !value.empty()) {
            tags.insert(value);
        }
    }
    return tags;
}

bool profileMatchesTriggers(const SchemaProfile& profile, const SchemaValidationInput& input,
                            const std::string& effectiveCollection,
                            const std::unordered_set<std::string>& effectiveTags) {
    const bool hasAnyTrigger = !profile.matchMetadata.empty() ||
                               !profile.matchCollections.empty() || !profile.matchTags.empty();
    if (!hasAnyTrigger) {
        return false;
    }

    for (const auto& matcher : profile.matchMetadata) {
        const auto it = input.metadata.find(matcher.key);
        if (it == input.metadata.end() || it->second != matcher.value) {
            return false;
        }
    }

    if (!profile.matchCollections.empty()) {
        const bool collectionMatched =
            !effectiveCollection.empty() &&
            std::find(profile.matchCollections.begin(), profile.matchCollections.end(),
                      effectiveCollection) != profile.matchCollections.end();
        if (!collectionMatched) {
            return false;
        }
    }

    for (const auto& requiredTag : profile.matchTags) {
        if (!effectiveTags.contains(requiredTag)) {
            return false;
        }
    }

    return true;
}

std::optional<std::string> lookupEffectiveMetadataValue(const SchemaValidationInput& input,
                                                        const std::string& effectiveCollection,
                                                        const std::string& key) {
    if (key == "collection" && !effectiveCollection.empty()) {
        return effectiveCollection;
    }
    if (const auto it = input.metadata.find(key); it != input.metadata.end()) {
        return it->second;
    }
    return std::nullopt;
}

/// Probe `path` via `std::filesystem::status`, distinguishing genuine absence (`std::nullopt`)
/// from filesystem stat errors (e.g. `EACCES`, `ELOOP`), which fail closed as `ErrorCode::IOError`.
Result<std::optional<std::filesystem::file_status>>
probeSchemaProfilesFile(const std::filesystem::path& path) {
    std::error_code statusEc;
    const auto status = std::filesystem::status(path, statusEc);
    if (statusEc) {
        if (statusEc == std::errc::no_such_file_or_directory ||
            statusEc == std::errc::not_a_directory) {
            return std::optional<std::filesystem::file_status>{std::nullopt};
        }
        return Error{ErrorCode::IOError,
                     "Failed to stat schemas.toml '" + path.string() + "': " + statusEc.message()};
    }
    if (status.type() == std::filesystem::file_type::not_found) {
        return std::optional<std::filesystem::file_status>{std::nullopt};
    }
    return std::optional<std::filesystem::file_status>{status};
}

Result<std::shared_ptr<const SchemaProfileSet>>
loadCachedSchemaProfiles(const std::filesystem::path& path) {
    const std::string cacheKey = path.lexically_normal().string();

    auto probed = probeSchemaProfilesFile(path);
    if (!probed) {
        return probed.error();
    }
    if (!probed.value().has_value()) {
        auto& cache = schemaProfileCache();
        if (cache.nonEmpty.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(cache.mutex);
            cache.entries.erase(cacheKey);
            cache.nonEmpty.store(!cache.entries.empty(), std::memory_order_release);
        }
        return std::shared_ptr<const SchemaProfileSet>{};
    }
    const auto& status = *probed.value();

    if (!std::filesystem::is_regular_file(status)) {
        return Error{ErrorCode::InvalidData,
                     "Invalid schemas.toml path (not a regular file): " + path.string()};
    }

    std::error_code sizeEc;
    const auto fileSize = std::filesystem::file_size(path, sizeEc);
    std::error_code mtimeEc;
    const auto mtime = std::filesystem::last_write_time(path, mtimeEc);
    if (sizeEc || mtimeEc) {
        return Error{ErrorCode::IOError, "Failed to stat schemas.toml: " + path.string()};
    }
    const auto mtimeCount = mtime.time_since_epoch().count();

    {
        auto& cache = schemaProfileCache();
        std::lock_guard<std::mutex> lock(cache.mutex);
        if (const auto it = cache.entries.find(cacheKey); it != cache.entries.end()) {
            if (it->second.fileSize == fileSize && it->second.mtimeCount == mtimeCount) {
                if (it->second.loadError) {
                    return *it->second.loadError;
                }
                return it->second.profiles;
            }
        }
    }

    auto loaded = loadSchemaProfiles(path);
    // Do not cache transient I/O errors; only cache valid parses and deterministic InvalidData.
    if (!loaded && loaded.error().code == ErrorCode::IOError) {
        return loaded.error();
    }

    CachedSchemaFile entry;
    entry.fileSize = fileSize;
    entry.mtimeCount = mtimeCount;
    if (loaded) {
        entry.profiles = std::make_shared<const SchemaProfileSet>(std::move(loaded.value()));
    } else {
        entry.loadError = loaded.error();
    }

    {
        auto& cache = schemaProfileCache();
        std::lock_guard<std::mutex> lock(cache.mutex);
        if (cache.entries.size() >= kMaxCachedSchemaFiles && !cache.entries.contains(cacheKey)) {
            cache.entries.clear();
        }
        cache.entries[cacheKey] = entry;
        cache.nonEmpty.store(true, std::memory_order_release);
    }

    if (entry.loadError) {
        return *entry.loadError;
    }
    return entry.profiles;
}

} // namespace

std::filesystem::path getSchemaProfilesPath() {
    const auto configPath = get_config_path();
    if (configPath.empty()) {
        return get_config_dir() / "schemas.toml";
    }
    const auto parent = configPath.parent_path();
    return parent.empty() ? std::filesystem::path("schemas.toml") : (parent / "schemas.toml");
}

Result<bool> hasSchemaProfiles() {
    const auto path = getSchemaProfilesPath();
    auto probed = probeSchemaProfilesFile(path);
    if (!probed) {
        return probed.error();
    }
    if (!probed.value().has_value()) {
        auto& cache = schemaProfileCache();
        if (cache.nonEmpty.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(cache.mutex);
            cache.entries.erase(path.lexically_normal().string());
            cache.nonEmpty.store(!cache.entries.empty(), std::memory_order_release);
        }
        return false;
    }
    return true;
}

Result<SchemaProfileSet> loadSchemaProfiles(const std::filesystem::path& path) {
    auto probed = probeSchemaProfilesFile(path);
    if (!probed) {
        return probed.error();
    }
    if (!probed.value().has_value()) {
        return SchemaProfileSet{};
    }
    const auto& status = *probed.value();
    if (!std::filesystem::is_regular_file(status)) {
        return Error{ErrorCode::InvalidData,
                     "Invalid schemas.toml path (not a regular file): " + path.string()};
    }

    std::ifstream file(path);
    if (!file) {
        return Error{ErrorCode::IOError, "Failed to open schemas.toml: " + path.string()};
    }

    SchemaProfileSet profileSet;
    std::unordered_set<std::string> seenSections;
    std::unordered_map<std::string, std::unordered_set<std::string>> seenProfileFields;
    std::string currentProfile;
    bool inEnumTable = false;
    std::string line;
    std::size_t lineNumber = 0;

    while (std::getline(file, line)) {
        ++lineNumber;
        trim(line);
        if (line.empty() || line.front() == '#') {
            continue;
        }

        if (line.front() == '[') {
            if (line.size() >= 2 && line[1] == '[') {
                return Error{ErrorCode::InvalidData,
                             "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                 ": array-of-tables syntax is not supported"};
            }
            const auto closePos = line.find(']');
            if (closePos == std::string::npos) {
                return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                         std::to_string(lineNumber) +
                                                         ": unclosed section header"};
            }
            std::string trailing = line.substr(closePos + 1);
            trim(trailing);
            if (!trailing.empty() && trailing.front() != '#') {
                return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                         std::to_string(lineNumber) +
                                                         ": unexpected text after section header"};
            }

            std::string section = line.substr(1, closePos - 1);
            trim(section);
            if (!section.starts_with("profiles.")) {
                return Error{ErrorCode::InvalidData,
                             "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                 ": unsupported section '[" + section +
                                 "]' (expected [profiles.<name>] or [profiles.<name>.enum])"};
            }

            const std::string rest = section.substr(9);
            const auto dot = rest.find('.');
            std::string profileName = (dot == std::string::npos) ? rest : rest.substr(0, dot);
            trim(profileName);
            if (profileName.empty() || containsWhitespace(profileName)) {
                return Error{ErrorCode::InvalidData,
                             "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                 ": invalid profile name in section '[" + section + "]'"};
            }

            inEnumTable = false;
            if (dot != std::string::npos) {
                std::string subtable = rest.substr(dot + 1);
                trim(subtable);
                if (subtable != "enum") {
                    return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                             std::to_string(lineNumber) +
                                                             ": unsupported subtable '" + subtable +
                                                             "' in section '[" + section + "]'"};
                }
                inEnumTable = true;
            }

            const std::string canonicalSection =
                inEnumTable ? ("profiles." + profileName + ".enum") : ("profiles." + profileName);
            if (!seenSections.insert(canonicalSection).second) {
                return Error{ErrorCode::InvalidData,
                             "Invalid schemas.toml line " + std::to_string(lineNumber) +
                                 ": duplicate section '[" + canonicalSection + "]'"};
            }

            auto& profile = profileSet.profiles[profileName];
            profile.name = profileName;
            currentProfile = std::move(profileName);
            continue;
        }

        if (currentProfile.empty()) {
            return Error{ErrorCode::InvalidData,
                         "Invalid schemas.toml line " + std::to_string(lineNumber) +
                             ": key-value pair outside [profiles.<name>] section"};
        }

        const auto eqPos = line.find('=');
        if (eqPos == std::string::npos) {
            return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                     std::to_string(lineNumber) +
                                                     ": expected 'key = value'"};
        }

        std::string key = line.substr(0, eqPos);
        trim(key);
        if (key.empty() || containsWhitespace(key)) {
            return Error{ErrorCode::InvalidData, "Invalid schemas.toml line " +
                                                     std::to_string(lineNumber) +
                                                     ": invalid key name"};
        }

        const std::string fieldPath = inEnumTable ? ("enum." + key) : key;
        if (!seenProfileFields[currentProfile].insert(fieldPath).second) {
            return Error{ErrorCode::InvalidData,
                         "Invalid schemas.toml line " + std::to_string(lineNumber) +
                             ": duplicate key '" + key + "' in section '[profiles." +
                             currentProfile + (inEnumTable ? ".enum]'" : "]'")};
        }

        auto parsedValue =
            parseTomlValue(file, std::string_view(line).substr(eqPos + 1), lineNumber);
        if (!parsedValue) {
            return parsedValue.error();
        }

        if (auto applied = applyProfileField(profileSet.profiles[currentProfile], fieldPath,
                                             parsedValue.value());
            !applied) {
            return applied.error();
        }
    }

    return profileSet;
}

Result<SchemaValidationOutcome>
validateMetadataAgainstProfileSet(const SchemaProfileSet& profiles,
                                  const SchemaValidationInput& input) {
    SchemaValidationOutcome outcome;
    const std::string effectiveCollection = resolveEffectiveCollection(input);
    const auto effectiveTags = collectEffectiveTags(input);

    std::vector<const SchemaProfile*> activeProfiles;

    if (const auto schemaIt = input.metadata.find("schema"); schemaIt != input.metadata.end()) {
        std::string schemaName = schemaIt->second;
        trim(schemaName);
        if (schemaName.empty()) {
            return Error{ErrorCode::ValidationError,
                         "Metadata key 'schema' must name a profile defined in schemas.toml"};
        }
        const auto profIt = profiles.profiles.find(schemaName);
        if (profIt == profiles.profiles.end()) {
            return Error{ErrorCode::ValidationError,
                         "Unknown metadata schema profile '" + schemaName + "'"};
        }
        activeProfiles.push_back(&profIt->second);
    } else {
        for (const auto& [name, profile] : profiles.profiles) {
            (void)name;
            if (profile.isDefault ||
                profileMatchesTriggers(profile, input, effectiveCollection, effectiveTags)) {
                activeProfiles.push_back(&profile);
            }
        }
    }

    std::vector<std::string> errorMessages;
    for (const SchemaProfile* profile : activeProfiles) {
        outcome.matchedProfiles.push_back(profile->name);

        std::vector<std::string> violations;

        // 1. Required keys must exist and be non-empty.
        for (const auto& reqKey : profile->required) {
            const auto value = lookupEffectiveMetadataValue(input, effectiveCollection, reqKey);
            if (!value.has_value()) {
                violations.push_back("missing required metadata key '" + reqKey + "'");
                continue;
            }
            std::string trimmedVal = *value;
            trim(trimmedVal);
            if (trimmedVal.empty()) {
                violations.push_back("required metadata key '" + reqKey +
                                     "' must have a non-empty value");
            }
        }

        // 2. Enum constraints on present keys.
        for (const auto& [enumKey, allowedValues] : profile->enums) {
            const auto value = lookupEffectiveMetadataValue(input, effectiveCollection, enumKey);
            if (!value.has_value()) {
                continue;
            }
            const bool allowed = std::find(allowedValues.begin(), allowedValues.end(), *value) !=
                                 allowedValues.end();
            if (!allowed) {
                violations.push_back("invalid value '" + *value + "' for metadata key '" + enumKey +
                                     "' (allowed: " + joinStrings(allowedValues, ", ") + ")");
            }
        }

        // 3. Extra-key restriction when allow_extra = false.
        if (!profile->allowExtra) {
            std::unordered_set<std::string> allowedKeys;
            allowedKeys.reserve(profile->required.size() + profile->optional.size() +
                                profile->enums.size() + profile->matchMetadata.size());
            for (const auto& k : profile->required) {
                allowedKeys.insert(k);
            }
            for (const auto& k : profile->optional) {
                allowedKeys.insert(k);
            }
            for (const auto& [k, _] : profile->enums) {
                allowedKeys.insert(k);
            }
            for (const auto& matcher : profile->matchMetadata) {
                allowedKeys.insert(matcher.key);
            }

            std::vector<std::string> sortedKeys;
            sortedKeys.reserve(input.metadata.size());
            for (const auto& [k, _] : input.metadata) {
                sortedKeys.push_back(k);
            }
            std::sort(sortedKeys.begin(), sortedKeys.end());

            for (const auto& key : sortedKeys) {
                if (isReservedInternalKey(key) || input.ignoredExtraKeys.contains(key) ||
                    allowedKeys.contains(key)) {
                    continue;
                }
                violations.push_back("unexpected metadata key '" + key + "' (allow_extra = false)");
            }
        }

        if (!violations.empty()) {
            std::string message = "Metadata validation failed for profile '" + profile->name +
                                  "': " + joinStrings(violations, "; ");
            if (profile->mode == SchemaValidationMode::Warn) {
                spdlog::warn("{}", message);
                outcome.warnings.push_back(std::move(message));
            } else {
                errorMessages.push_back(std::move(message));
            }
        }
    }

    if (!errorMessages.empty()) {
        return Error{ErrorCode::ValidationError, joinStrings(errorMessages, " | ")};
    }

    return outcome;
}

Result<SchemaValidationOutcome> validateMetadataAgainstSchemas(const SchemaValidationInput& input) {
    return validateMetadataAgainstSchemas(input, getSchemaProfilesPath());
}

Result<SchemaValidationOutcome>
validateMetadataAgainstSchemas(const SchemaValidationInput& input,
                               const std::filesystem::path& schemasPath) {
    auto cached = loadCachedSchemaProfiles(schemasPath);
    if (!cached) {
        return cached.error();
    }
    if (!cached.value()) {
        return SchemaValidationOutcome{};
    }
    return validateMetadataAgainstProfileSet(*cached.value(), input);
}

void clearSchemaProfilesCache() {
    auto& cache = schemaProfileCache();
    std::lock_guard<std::mutex> lock(cache.mutex);
    cache.entries.clear();
    cache.nonEmpty.store(false, std::memory_order_release);
}

} // namespace yams::config
