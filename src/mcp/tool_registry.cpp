#include <algorithm>
#include <cmath>
#include <limits>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <yams/mcp/tool_registry.h>

namespace yams::mcp {

namespace {

class JsonObj {
public:
    JsonObj() : obj_(json::object()), map_(obj_.get_ref<json::object_t&>()) {}

    template <typename V> JsonObj& set(std::string_view key, V&& value) {
        map_.emplace(key, std::forward<V>(value));
        return *this;
    }

    JsonObj& setIfNotEmpty(std::string_view key, const std::string& value) {
        if (!value.empty()) {
            map_.emplace(key, value);
        }
        return *this;
    }

    template <typename Container>
    JsonObj& setIfNonEmptyContainer(std::string_view key, const Container& container) {
        if (!container.empty()) {
            map_.emplace(key, container);
        }
        return *this;
    }

    template <typename T> JsonObj& setIfPresent(std::string_view key, const std::optional<T>& opt) {
        if (opt.has_value()) {
            map_.emplace(key, *opt);
        }
        return *this;
    }

    JsonObj& setIfTrue(std::string_view key, bool value) {
        if (value) {
            map_.emplace(key, true);
        }
        return *this;
    }

    template <typename T> JsonObj& setIfPositive(std::string_view key, T value) {
        if (value > 0) {
            map_.emplace(key, value);
        }
        return *this;
    }

    json finish() noexcept { return std::move(obj_); }

private:
    json obj_;
    json::object_t& map_;
};

json makeReservedArray(std::size_t n) {
    json arr = json::array();
    arr.get_ref<json::array_t&>().reserve(n);
    return arr;
}

template <typename T> void readFieldValue(const json& j, std::string_view key, T& dst) {
    if constexpr (std::is_same_v<T, std::vector<std::string>>) {
        detail::readStringArray(j, key, dst);
    } else if constexpr (std::is_same_v<T, json>) {
        if (const auto it = j.find(key); it != j.end()) {
            dst = *it;
        }
    } else if constexpr (std::is_same_v<T, std::vector<json>>) {
        if (const auto it = j.find(key); it != j.end() && it->is_array()) {
            dst = it->get<std::vector<json>>();
        }
    } else if constexpr (std::is_same_v<T, std::string>) {
        if (const auto it = j.find(key); it != j.end() && !it->is_null()) {
            dst = it->is_string() ? it->get_ref<const std::string&>() : it->get<std::string>();
        }
    } else {
        if (const auto it = j.find(key); it != j.end() && !it->is_null()) {
            dst = it->get<T>();
        }
    }
}

template <typename Struct, typename Member> struct Field {
    std::string_view key;
    Member Struct::* ptr;
};

template <typename Struct, typename Member>
constexpr Field<Struct, Member> field(std::string_view key, Member Struct::* ptr) noexcept {
    return {key, ptr};
}

template <typename Struct, typename Tuple>
void readTuple(const json& j, Struct& s, const Tuple& fields) {
    std::apply([&](const auto&... f) { (readFieldValue(j, f.key, s.*(f.ptr)), ...); }, fields);
}

template <typename Struct, typename Tuple>
JsonObj writeTupleObj(const Struct& s, const Tuple& fields) {
    JsonObj out;
    std::apply([&](const auto&... f) { (out.set(f.key, s.*(f.ptr)), ...); }, fields);
    return out;
}

#define YAMS_MCP_FLAT_CODEC(Type, Fields)                                                          \
    Type Type::fromJson(const json& j) {                                                           \
        Type out;                                                                                  \
        readTuple(j, out, Fields);                                                                 \
        return out;                                                                                \
    }                                                                                              \
    json Type::toJson() const {                                                                    \
        return writeTupleObj(*this, Fields).finish();                                              \
    }

void readStringMap(const json& j, std::string_view key, std::map<std::string, std::string>& out) {
    const auto it = j.find(key);
    if (it == j.end() || !it->is_object()) {
        return;
    }
    for (auto mit = it->begin(); mit != it->end(); ++mit) {
        if (mit.value().is_string()) {
            out.emplace(mit.key(), mit.value().get_ref<const std::string&>());
        }
    }
}

void readJsonArrayField(const json& j, std::string_view key, json& dst) {
    if (const auto it = j.find(key); it != j.end() && it->is_array()) {
        dst = *it;
    }
}

void readJsonArrayField(const json& j, std::string_view key, std::vector<json>& dst) {
    if (const auto it = j.find(key); it != j.end() && it->is_array()) {
        dst = it->get<std::vector<json>>();
    }
}

void readJsonObjectField(const json& j, std::string_view key, json& dst) {
    if (const auto it = j.find(key); it != j.end() && it->is_object()) {
        dst = *it;
    }
}

bool isHexHash64(std::string_view hash) noexcept {
    if (hash.size() != 64) {
        return false;
    }
    return std::all_of(hash.begin(), hash.end(), [](unsigned char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    });
}

void addRetrievalReference(JsonObj& item, const std::string& hash) {
    if (hash.empty()) {
        item.set("hash", nullptr);
    } else {
        item.set("hash", hash);
    }
    if (isHexHash64(hash)) {
        JsonObj hydration;
        hydration.set("method", "get")
            .set("hash", hash)
            .set("include_content", true)
            .set("scope", "current_corpus");
        item.set("hydration", hydration.finish());
    } else {
        item.set("hydration", nullptr);
    }
}

std::string_view trimLeadingAsciiSpace(std::string_view s) noexcept {
    std::size_t i = 0;
    while (i < s.size() && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r' ||
                            s[i] == '\f' || s[i] == '\v')) {
        ++i;
    }
    return s.substr(i);
}

std::optional<long long> parseLeadingDecimalInt(std::string_view raw) noexcept {
    const std::string_view s = trimLeadingAsciiSpace(raw);
    if (s.empty()) {
        return std::nullopt;
    }
    std::size_t i = 0;
    bool neg = false;
    if (s[i] == '-') {
        neg = true;
        ++i;
    } else if (s[i] == '+') {
        ++i;
    }
    if (i >= s.size() || s[i] < '0' || s[i] > '9') {
        return std::nullopt;
    }
    constexpr unsigned long long kMaxNeg =
        static_cast<unsigned long long>(std::numeric_limits<long long>::max()) + 1ULL;
    const unsigned long long limit =
        neg ? kMaxNeg : static_cast<unsigned long long>(std::numeric_limits<long long>::max());
    unsigned long long acc = 0;
    for (; i < s.size() && s[i] >= '0' && s[i] <= '9'; ++i) {
        const unsigned long long digit = static_cast<unsigned long long>(s[i] - '0');
        if (acc > (limit - digit) / 10ULL) {
            return std::nullopt;
        }
        acc = acc * 10ULL + digit;
    }
    if (neg) {
        if (acc == kMaxNeg) {
            return std::numeric_limits<long long>::min();
        }
        return -static_cast<long long>(acc);
    }
    return static_cast<long long>(acc);
}

std::optional<double> parseLeadingDecimalDouble(std::string_view raw) noexcept {
    const std::string_view s = trimLeadingAsciiSpace(raw);
    if (s.empty()) {
        return std::nullopt;
    }
    std::size_t i = 0;
    bool neg = false;
    if (s[i] == '-') {
        neg = true;
        ++i;
    } else if (s[i] == '+') {
        ++i;
    }
    double val = 0.0;
    bool hasDigits = false;
    for (; i < s.size() && s[i] >= '0' && s[i] <= '9'; ++i) {
        val = val * 10.0 + static_cast<double>(s[i] - '0');
        hasDigits = true;
    }
    if (i < s.size() && s[i] == '.') {
        ++i;
        double scale = 0.1;
        for (; i < s.size() && s[i] >= '0' && s[i] <= '9'; ++i) {
            val += static_cast<double>(s[i] - '0') * scale;
            scale *= 0.1;
            hasDigits = true;
        }
    }
    if (!hasDigits) {
        return std::nullopt;
    }
    if (i < s.size() && (s[i] == 'e' || s[i] == 'E')) {
        std::size_t j = i + 1;
        bool expNeg = false;
        if (j < s.size() && (s[j] == '-' || s[j] == '+')) {
            expNeg = (s[j] == '-');
            ++j;
        }
        if (j < s.size() && s[j] >= '0' && s[j] <= '9') {
            int expVal = 0;
            for (; j < s.size() && s[j] >= '0' && s[j] <= '9'; ++j) {
                if (expVal < 1000) {
                    expVal = expVal * 10 + (s[j] - '0');
                }
            }
            if (val != 0.0) {
                val *= std::pow(10.0, expNeg ? -expVal : expVal);
            }
        }
    }
    if (!std::isfinite(val)) {
        return std::nullopt;
    }
    return neg ? -val : val;
}

int parseIntTolerant(const json& j, std::string_view key, int def) {
    const auto it = j.find(key);
    if (it == j.end() || it->is_null()) {
        return def;
    }
    if (it->is_number_integer()) {
        return it->get<int>();
    }
    if (it->is_string()) {
        if (const auto parsed = parseLeadingDecimalInt(it->get_ref<const std::string&>());
            parsed.has_value() && *parsed >= std::numeric_limits<int>::min() &&
            *parsed <= std::numeric_limits<int>::max()) {
            return static_cast<int>(*parsed);
        }
    }
    return def;
}

std::size_t parseSizeTolerant(const json& j, std::string_view key, std::size_t def) {
    const auto it = j.find(key);
    if (it == j.end() || it->is_null()) {
        return def;
    }
    if (it->is_number_unsigned()) {
        return it->get<std::size_t>();
    }
    if (it->is_number_integer()) {
        return static_cast<std::size_t>(it->get<long long>());
    }
    if (it->is_string()) {
        if (const auto parsed = parseLeadingDecimalInt(it->get_ref<const std::string&>());
            parsed.has_value()) {
            return static_cast<std::size_t>(*parsed);
        }
    }
    return def;
}

double parseDoubleTolerant(const json& j, std::string_view key, double def) {
    const auto it = j.find(key);
    if (it == j.end() || it->is_null()) {
        return def;
    }
    if (it->is_number_float()) {
        return it->get<double>();
    }
    if (it->is_number_integer()) {
        return static_cast<double>(it->get<long long>());
    }
    if (it->is_string()) {
        if (const auto parsed = parseLeadingDecimalDouble(it->get_ref<const std::string&>());
            parsed.has_value()) {
            return *parsed;
        }
    }
    return def;
}

std::string normalizeQuery(std::string_view q) {
    std::string out;
    out.reserve(q.size());
    bool seenNonSpace = false;
    bool prevSpace = false;
    for (char c : q) {
        const bool isSpace = (c == ' ' || c == '\t' || c == '\n' || c == '\r');
        if (isSpace) {
            if (seenNonSpace && !prevSpace) {
                out.push_back(' ');
            }
            prevSpace = true;
        } else {
            out.push_back(c);
            seenNonSpace = true;
            prevSpace = false;
        }
    }
    if (!out.empty() && out.back() == ' ') {
        out.pop_back();
    }
    return out;
}

// Single-source-of-truth field descriptor tables for flat DTOs.
constexpr auto kSearchReqCommon = std::tuple{
    field("fuzzy", &MCPSearchRequest::fuzzy),
    field("hash", &MCPSearchRequest::hash),
    field("type", &MCPSearchRequest::type),
    field("verbose", &MCPSearchRequest::verbose),
    field("paths_only", &MCPSearchRequest::pathsOnly),
    field("line_numbers", &MCPSearchRequest::lineNumbers),
    field("color", &MCPSearchRequest::colorMode),
    field("include_patterns", &MCPSearchRequest::includePatterns),
    field("tags", &MCPSearchRequest::tags),
    field("match_all_tags", &MCPSearchRequest::matchAllTags),
    field("include_diff", &MCPSearchRequest::includeDiff),
    field("cwd", &MCPSearchRequest::cwd),
};

constexpr auto kGrepReqCommon = std::tuple{
    field("pattern", &MCPGrepRequest::pattern),
    field("subpath", &MCPGrepRequest::subpath),
    field("paths", &MCPGrepRequest::paths),
    field("include_patterns", &MCPGrepRequest::includePatterns),
    field("ignore_case", &MCPGrepRequest::ignoreCase),
    field("word", &MCPGrepRequest::word),
    field("invert", &MCPGrepRequest::invert),
    field("line_numbers", &MCPGrepRequest::lineNumbers),
    field("with_filename", &MCPGrepRequest::withFilename),
    field("count", &MCPGrepRequest::count),
    field("files_with_matches", &MCPGrepRequest::filesWithMatches),
    field("fast_first", &MCPGrepRequest::fastFirst),
    field("files_without_match", &MCPGrepRequest::filesWithoutMatch),
    field("color", &MCPGrepRequest::color),
    field("use_session", &MCPGrepRequest::useSession),
};

constexpr auto kDownloadReqCommon = std::tuple{
    field("url", &MCPDownloadRequest::url),
    field("headers", &MCPDownloadRequest::headers),
    field("checksum", &MCPDownloadRequest::checksum),
    field("concurrency", &MCPDownloadRequest::concurrency),
    field("chunk_size_bytes", &MCPDownloadRequest::chunkSizeBytes),
    field("timeout_ms", &MCPDownloadRequest::timeoutMs),
    field("resume", &MCPDownloadRequest::resume),
    field("proxy", &MCPDownloadRequest::proxy),
    field("follow_redirects", &MCPDownloadRequest::followRedirects),
    field("store_only", &MCPDownloadRequest::storeOnly),
    field("export_path", &MCPDownloadRequest::exportPath),
    field("overwrite", &MCPDownloadRequest::overwrite),
    field("post_index", &MCPDownloadRequest::postIndex),
    field("collection", &MCPDownloadRequest::collection),
    field("snapshot_id", &MCPDownloadRequest::snapshotId),
    field("snapshot_label", &MCPDownloadRequest::snapshotLabel),
    field("tags", &MCPDownloadRequest::tags),
};

constexpr auto kDownloadRespBase = std::tuple{
    field("url", &MCPDownloadResponse::url),
    field("hash", &MCPDownloadResponse::hash),
    field("stored_path", &MCPDownloadResponse::storedPath),
    field("size_bytes", &MCPDownloadResponse::sizeBytes),
    field("success", &MCPDownloadResponse::success),
    field("indexed", &MCPDownloadResponse::indexed),
};

constexpr auto kDownloadJobReqFields = std::tuple{field("job_id", &MCPDownloadJobRequest::jobId)};

constexpr auto kDownloadJobRespFields = std::tuple{
    field("job_id", &MCPDownloadJobResponse::jobId),
    field("state", &MCPDownloadJobResponse::state),
    field("success", &MCPDownloadJobResponse::success),
    field("url", &MCPDownloadJobResponse::url),
    field("hash", &MCPDownloadJobResponse::hash),
    field("stored_path", &MCPDownloadJobResponse::storedPath),
    field("size_bytes", &MCPDownloadJobResponse::sizeBytes),
    field("created_at_ms", &MCPDownloadJobResponse::createdAtMs),
    field("updated_at_ms", &MCPDownloadJobResponse::updatedAtMs),
    field("error", &MCPDownloadJobResponse::error),
};

constexpr auto kDownloadJobsReqFields = std::tuple{
    field("action", &MCPDownloadJobsRequest::action),
    field("job_id", &MCPDownloadJobsRequest::jobId),
};

constexpr auto kStoreDocReqCommon = std::tuple{
    field("path", &MCPStoreDocumentRequest::path),
    field("content", &MCPStoreDocumentRequest::content),
    field("name", &MCPStoreDocumentRequest::name),
    field("mime_type", &MCPStoreDocumentRequest::mimeType),
    field("collection", &MCPStoreDocumentRequest::collection),
    field("snapshot_id", &MCPStoreDocumentRequest::snapshotId),
    field("snapshot_label", &MCPStoreDocumentRequest::snapshotLabel),
    field("recursive", &MCPStoreDocumentRequest::recursive),
    field("include", &MCPStoreDocumentRequest::includePatterns),
    field("exclude", &MCPStoreDocumentRequest::excludePatterns),
    field("disable_auto_mime", &MCPStoreDocumentRequest::disableAutoMime),
    field("no_embeddings", &MCPStoreDocumentRequest::noEmbeddings),
    field("tags", &MCPStoreDocumentRequest::tags),
    field("metadata", &MCPStoreDocumentRequest::metadata),
    field("if_not_exists", &MCPStoreDocumentRequest::ifNotExists),
};

constexpr auto kStoreDocRespFields = std::tuple{
    field("hash", &MCPStoreDocumentResponse::hash),
    field("bytes_stored", &MCPStoreDocumentResponse::bytesStored),
    field("bytes_deduped", &MCPStoreDocumentResponse::bytesDeduped),
};

constexpr auto kRetrieveDocReqCommon = std::tuple{
    field("hash", &MCPRetrieveDocumentRequest::hash),
    field("name", &MCPRetrieveDocumentRequest::name),
    field("output_path", &MCPRetrieveDocumentRequest::outputPath),
    field("graph", &MCPRetrieveDocumentRequest::graph),
    field("depth", &MCPRetrieveDocumentRequest::depth),
    field("include_content", &MCPRetrieveDocumentRequest::includeContent),
    field("use_session", &MCPRetrieveDocumentRequest::useSession),
    field("session", &MCPRetrieveDocumentRequest::sessionName),
};

constexpr auto kRetrieveDocRespBase = std::tuple{
    field("hash", &MCPRetrieveDocumentResponse::hash),
    field("path", &MCPRetrieveDocumentResponse::path),
    field("name", &MCPRetrieveDocumentResponse::name),
    field("size", &MCPRetrieveDocumentResponse::size),
    field("mime_type", &MCPRetrieveDocumentResponse::mimeType),
    field("compressed", &MCPRetrieveDocumentResponse::compressed),
    field("graph_enabled", &MCPRetrieveDocumentResponse::graphEnabled),
};

constexpr auto kListDocsReqCommon = std::tuple{
    field("pattern", &MCPListDocumentsRequest::pattern),
    field("name", &MCPListDocumentsRequest::name),
    field("tags", &MCPListDocumentsRequest::tags),
    field("match_all_tags", &MCPListDocumentsRequest::matchAllTags),
    field("type", &MCPListDocumentsRequest::type),
    field("mime", &MCPListDocumentsRequest::mime),
    field("extension", &MCPListDocumentsRequest::extension),
    field("binary", &MCPListDocumentsRequest::binary),
    field("text", &MCPListDocumentsRequest::text),
    field("recent", &MCPListDocumentsRequest::recent),
    field("limit", &MCPListDocumentsRequest::limit),
    field("offset", &MCPListDocumentsRequest::offset),
    field("sort_by", &MCPListDocumentsRequest::sortBy),
    field("sort_order", &MCPListDocumentsRequest::sortOrder),
    field("paths_only", &MCPListDocumentsRequest::pathsOnly),
    field("include_diff", &MCPListDocumentsRequest::includeDiff),
    field("include_metadata", &MCPListDocumentsRequest::includeMetadata),
    field("use_session", &MCPListDocumentsRequest::useSession),
    field("session", &MCPListDocumentsRequest::sessionName),
    field("collection", &MCPListDocumentsRequest::collection),
    field("changes", &MCPListDocumentsRequest::changes),
    field("change_window", &MCPListDocumentsRequest::changeWindow),
    field("since", &MCPListDocumentsRequest::since),
};

constexpr auto kSessionPinRespFields =
    std::tuple{field("updated", &MCPSessionPinResponse::updated)};
constexpr auto kSessionUnpinReqFields = std::tuple{field("path", &MCPSessionUnpinRequest::path)};
constexpr auto kSessionUnpinRespFields =
    std::tuple{field("updated", &MCPSessionUnpinResponse::updated)};

constexpr auto kFileHistoryEntryFields = std::tuple{
    field("version", &MCPFileHistoryResponse::VersionEntry::version),
    field("hash", &MCPFileHistoryResponse::VersionEntry::hash),
    field("snapshot_id", &MCPFileHistoryResponse::VersionEntry::snapshotId),
    field("size", &MCPFileHistoryResponse::VersionEntry::size),
    field("indexed", &MCPFileHistoryResponse::VersionEntry::indexed),
};

constexpr auto kDiffReqBase = std::tuple{
    field("hash_a", &MCPDiffRequest::hashA),
    field("hash_b", &MCPDiffRequest::hashB),
    field("context_lines", &MCPDiffRequest::contextLines),
    field("max_bytes", &MCPDiffRequest::maxBytes),
};

constexpr auto kDiffRespBase = std::tuple{
    field("mode", &MCPDiffResponse::mode),
    field("identical", &MCPDiffResponse::identical),
    field("binary", &MCPDiffResponse::binary),
    field("additions", &MCPDiffResponse::additions),
    field("deletions", &MCPDiffResponse::deletions),
    field("truncated", &MCPDiffResponse::truncated),
    field("unified", &MCPDiffResponse::unified),
    field("hunks", &MCPDiffResponse::hunks),
};

constexpr auto kStatsReqFields = std::tuple{
    field("file_types", &MCPStatsRequest::fileTypes),
    field("verbose", &MCPStatsRequest::verbose),
};

constexpr auto kStatsRespBase = std::tuple{
    field("total_objects", &MCPStatsResponse::totalObjects),
    field("total_bytes", &MCPStatsResponse::totalBytes),
    field("unique_hashes", &MCPStatsResponse::uniqueHashes),
    field("deduplication_savings", &MCPStatsResponse::deduplicationSavings),
};

constexpr auto kAddDirReqFields = std::tuple{
    field("directory_path", &MCPAddDirectoryRequest::directoryPath),
    field("collection", &MCPAddDirectoryRequest::collection),
    field("include_patterns", &MCPAddDirectoryRequest::includePatterns),
    field("exclude_patterns", &MCPAddDirectoryRequest::excludePatterns),
    field("metadata", &MCPAddDirectoryRequest::metadata),
    field("recursive", &MCPAddDirectoryRequest::recursive),
    field("follow_symlinks", &MCPAddDirectoryRequest::followSymlinks),
    field("snapshot_id", &MCPAddDirectoryRequest::snapshotId),
    field("snapshot_label", &MCPAddDirectoryRequest::snapshotLabel),
    field("tags", &MCPAddDirectoryRequest::tags),
};

constexpr auto kAddDirRespFields = std::tuple{
    field("directory_path", &MCPAddDirectoryResponse::directoryPath),
    field("collection", &MCPAddDirectoryResponse::collection),
    field("files_processed", &MCPAddDirectoryResponse::filesProcessed),
    field("files_indexed", &MCPAddDirectoryResponse::filesIndexed),
    field("files_skipped", &MCPAddDirectoryResponse::filesSkipped),
    field("files_failed", &MCPAddDirectoryResponse::filesFailed),
    field("results", &MCPAddDirectoryResponse::results),
};

constexpr auto kGetByNameReqFields = std::tuple{
    field("name", &MCPGetByNameRequest::name),
    field("path", &MCPGetByNameRequest::path),
    field("subpath", &MCPGetByNameRequest::subpath),
    field("raw_content", &MCPGetByNameRequest::rawContent),
    field("extract_text", &MCPGetByNameRequest::extractText),
    field("latest", &MCPGetByNameRequest::latest),
    field("oldest", &MCPGetByNameRequest::oldest),
};

constexpr auto kGetByNameRespFields = std::tuple{
    field("hash", &MCPGetByNameResponse::hash),
    field("name", &MCPGetByNameResponse::name),
    field("path", &MCPGetByNameResponse::path),
    field("size", &MCPGetByNameResponse::size),
    field("mime_type", &MCPGetByNameResponse::mimeType),
    field("content", &MCPGetByNameResponse::content),
};

constexpr auto kDeleteByNameReqFields = std::tuple{
    field("name", &MCPDeleteByNameRequest::name),
    field("names", &MCPDeleteByNameRequest::names),
    field("pattern", &MCPDeleteByNameRequest::pattern),
    field("dry_run", &MCPDeleteByNameRequest::dryRun),
};

constexpr auto kDeleteByNameRespFields = std::tuple{
    field("deleted", &MCPDeleteByNameResponse::deleted),
    field("count", &MCPDeleteByNameResponse::count),
    field("dry_run", &MCPDeleteByNameResponse::dryRun),
};

constexpr auto kCatDocReqFields = std::tuple{
    field("hash", &MCPCatDocumentRequest::hash),
    field("name", &MCPCatDocumentRequest::name),
    field("raw_content", &MCPCatDocumentRequest::rawContent),
    field("extract_text", &MCPCatDocumentRequest::extractText),
    field("latest", &MCPCatDocumentRequest::latest),
    field("oldest", &MCPCatDocumentRequest::oldest),
};

constexpr auto kCatDocRespFields = std::tuple{
    field("content", &MCPCatDocumentResponse::content),
    field("hash", &MCPCatDocumentResponse::hash),
    field("name", &MCPCatDocumentResponse::name),
    field("size", &MCPCatDocumentResponse::size),
};

constexpr auto kUpdateMetaReqCommon = std::tuple{
    field("hash", &MCPUpdateMetadataRequest::hash),
    field("name", &MCPUpdateMetadataRequest::name),
    field("path", &MCPUpdateMetadataRequest::path),
    field("names", &MCPUpdateMetadataRequest::names),
    field("pattern", &MCPUpdateMetadataRequest::pattern),
    field("latest", &MCPUpdateMetadataRequest::latest),
    field("oldest", &MCPUpdateMetadataRequest::oldest),
    field("metadata", &MCPUpdateMetadataRequest::metadata),
    field("tags", &MCPUpdateMetadataRequest::tags),
    field("remove_tags", &MCPUpdateMetadataRequest::removeTags),
    field("dry_run", &MCPUpdateMetadataRequest::dryRun),
};

constexpr auto kUpdateMetaRespBase = std::tuple{
    field("success", &MCPUpdateMetadataResponse::success),
    field("message", &MCPUpdateMetadataResponse::message),
    field("matched", &MCPUpdateMetadataResponse::matched),
    field("updated", &MCPUpdateMetadataResponse::updated),
};

constexpr auto kRestoreColReqFields = std::tuple{
    field("collection", &MCPRestoreCollectionRequest::collection),
    field("output_directory", &MCPRestoreCollectionRequest::outputDirectory),
    field("layout_template", &MCPRestoreCollectionRequest::layoutTemplate),
    field("include_patterns", &MCPRestoreCollectionRequest::includePatterns),
    field("exclude_patterns", &MCPRestoreCollectionRequest::excludePatterns),
    field("overwrite", &MCPRestoreCollectionRequest::overwrite),
    field("create_dirs", &MCPRestoreCollectionRequest::createDirs),
    field("dry_run", &MCPRestoreCollectionRequest::dryRun),
};

constexpr auto kRestoreColRespFields = std::tuple{
    field("files_restored", &MCPRestoreCollectionResponse::filesRestored),
    field("restored_paths", &MCPRestoreCollectionResponse::restoredPaths),
    field("dry_run", &MCPRestoreCollectionResponse::dryRun),
};

constexpr auto kRestoreSnapReqFields = std::tuple{
    field("snapshot_id", &MCPRestoreSnapshotRequest::snapshotId),
    field("snapshot_label", &MCPRestoreSnapshotRequest::snapshotLabel),
    field("output_directory", &MCPRestoreSnapshotRequest::outputDirectory),
    field("layout_template", &MCPRestoreSnapshotRequest::layoutTemplate),
    field("include_patterns", &MCPRestoreSnapshotRequest::includePatterns),
    field("exclude_patterns", &MCPRestoreSnapshotRequest::excludePatterns),
    field("overwrite", &MCPRestoreSnapshotRequest::overwrite),
    field("create_dirs", &MCPRestoreSnapshotRequest::createDirs),
    field("dry_run", &MCPRestoreSnapshotRequest::dryRun),
};

constexpr auto kRestoreSnapRespFields = std::tuple{
    field("files_restored", &MCPRestoreSnapshotResponse::filesRestored),
    field("restored_paths", &MCPRestoreSnapshotResponse::restoredPaths),
    field("dry_run", &MCPRestoreSnapshotResponse::dryRun),
};

constexpr auto kRestoreReqFields = std::tuple{
    field("collection", &MCPRestoreRequest::collection),
    field("snapshot_id", &MCPRestoreRequest::snapshotId),
    field("snapshot_label", &MCPRestoreRequest::snapshotLabel),
    field("output_directory", &MCPRestoreRequest::outputDirectory),
    field("layout_template", &MCPRestoreRequest::layoutTemplate),
    field("include_patterns", &MCPRestoreRequest::includePatterns),
    field("exclude_patterns", &MCPRestoreRequest::excludePatterns),
    field("overwrite", &MCPRestoreRequest::overwrite),
    field("create_dirs", &MCPRestoreRequest::createDirs),
    field("dry_run", &MCPRestoreRequest::dryRun),
};

constexpr auto kRestoreRespFields = std::tuple{
    field("files_restored", &MCPRestoreResponse::filesRestored),
    field("restored_paths", &MCPRestoreResponse::restoredPaths),
    field("dry_run", &MCPRestoreResponse::dryRun),
};

constexpr auto kListSnapsReqFields = std::tuple{
    field("collection", &MCPListSnapshotsRequest::collection),
    field("with_labels", &MCPListSnapshotsRequest::withLabels),
};

constexpr auto kListSnapsRespFields =
    std::tuple{field("snapshots", &MCPListSnapshotsResponse::snapshots)};

constexpr auto kSuggestCtxReqCommon = std::tuple{
    field("use_session", &MCPSuggestContextRequest::useSession),
    field("session", &MCPSuggestContextRequest::sessionName),
    field("global_search", &MCPSuggestContextRequest::globalSearch),
};

constexpr auto kDedupeMemberFields = std::tuple{
    field("document_id", &MCPSemanticDedupeResponse::Member::documentId),
    field("role", &MCPSemanticDedupeResponse::Member::role),
    field("decision", &MCPSemanticDedupeResponse::Member::decision),
    field("reason", &MCPSemanticDedupeResponse::Member::reason),
    field("similarity_to_canonical", &MCPSemanticDedupeResponse::Member::similarityToCanonical),
    field("title_overlap", &MCPSemanticDedupeResponse::Member::titleOverlap),
    field("path_overlap", &MCPSemanticDedupeResponse::Member::pathOverlap),
    field("pair_score", &MCPSemanticDedupeResponse::Member::pairScore),
};

constexpr auto kDedupeGroupBase = std::tuple{
    field("group_key", &MCPSemanticDedupeResponse::Group::groupKey),
    field("algorithm_version", &MCPSemanticDedupeResponse::Group::algorithmVersion),
    field("status", &MCPSemanticDedupeResponse::Group::status),
    field("review_state", &MCPSemanticDedupeResponse::Group::reviewState),
    field("canonical_document_id", &MCPSemanticDedupeResponse::Group::canonicalDocumentId),
    field("member_count", &MCPSemanticDedupeResponse::Group::memberCount),
    field("max_pair_score", &MCPSemanticDedupeResponse::Group::maxPairScore),
    field("threshold", &MCPSemanticDedupeResponse::Group::threshold),
    field("evidence_json", &MCPSemanticDedupeResponse::Group::evidenceJson),
};

constexpr auto kGraphAliasFields = std::tuple{
    field("node_key", &MCPKgIngestAliasInput::nodeKey),
    field("alias", &MCPKgIngestAliasInput::alias),
    field("source", &MCPKgIngestAliasInput::source),
    field("confidence", &MCPKgIngestAliasInput::confidence),
};

} // namespace

// Flat DTO codecs (single descriptor table per struct).
YAMS_MCP_FLAT_CODEC(MCPDownloadJobRequest, kDownloadJobReqFields)
YAMS_MCP_FLAT_CODEC(MCPDownloadJobResponse, kDownloadJobRespFields)
YAMS_MCP_FLAT_CODEC(MCPStoreDocumentResponse, kStoreDocRespFields)
YAMS_MCP_FLAT_CODEC(MCPSessionPinResponse, kSessionPinRespFields)
YAMS_MCP_FLAT_CODEC(MCPSessionUnpinRequest, kSessionUnpinReqFields)
YAMS_MCP_FLAT_CODEC(MCPSessionUnpinResponse, kSessionUnpinRespFields)
YAMS_MCP_FLAT_CODEC(MCPStatsRequest, kStatsReqFields)
YAMS_MCP_FLAT_CODEC(MCPAddDirectoryRequest, kAddDirReqFields)
YAMS_MCP_FLAT_CODEC(MCPAddDirectoryResponse, kAddDirRespFields)
YAMS_MCP_FLAT_CODEC(MCPGetByNameRequest, kGetByNameReqFields)
YAMS_MCP_FLAT_CODEC(MCPGetByNameResponse, kGetByNameRespFields)
YAMS_MCP_FLAT_CODEC(MCPDeleteByNameRequest, kDeleteByNameReqFields)
YAMS_MCP_FLAT_CODEC(MCPDeleteByNameResponse, kDeleteByNameRespFields)
YAMS_MCP_FLAT_CODEC(MCPCatDocumentRequest, kCatDocReqFields)
YAMS_MCP_FLAT_CODEC(MCPCatDocumentResponse, kCatDocRespFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreCollectionRequest, kRestoreColReqFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreCollectionResponse, kRestoreColRespFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreSnapshotRequest, kRestoreSnapReqFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreSnapshotResponse, kRestoreSnapRespFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreRequest, kRestoreReqFields)
YAMS_MCP_FLAT_CODEC(MCPRestoreResponse, kRestoreRespFields)
YAMS_MCP_FLAT_CODEC(MCPListSnapshotsRequest, kListSnapsReqFields)
YAMS_MCP_FLAT_CODEC(MCPListSnapshotsResponse, kListSnapsRespFields)

// MCPSearchRequest
MCPSearchRequest MCPSearchRequest::fromJson(const json& j) {
    MCPSearchRequest req;
    if (const auto it = j.find("query"); it != j.end() && it->is_string()) {
        req.query = normalizeQuery(it->get_ref<const std::string&>());
    }
    req.limit = parseSizeTolerant(j, "limit", 10);
    req.similarity = static_cast<float>(parseDoubleTolerant(j, "similarity", 0.7));
    const int context = parseIntTolerant(j, "context", 0);
    req.beforeContext = (context > 0) ? context : parseIntTolerant(j, "before_context", 0);
    req.afterContext = (context > 0) ? context : parseIntTolerant(j, "after_context", 0);
    req.context = context;

    readTuple(j, req, kSearchReqCommon);
    readFieldValue(j, "use_session", req.useSession);
    readFieldValue(j, "session", req.sessionName);
    if (const auto it = j.find("path_pattern"); it != j.end() && !it->is_null()) {
        req.pathPattern = it->get<std::string>();
    } else if (const auto pit = j.find("path"); pit != j.end() && !pit->is_null()) {
        req.pathPattern = pit->get<std::string>();
    }
    return req;
}

json MCPSearchRequest::toJson() const {
    return writeTupleObj(*this, kSearchReqCommon)
        .set("query", query)
        .set("limit", limit)
        .set("similarity", similarity)
        .set("before_context", beforeContext)
        .set("after_context", afterContext)
        .set("context", context)
        .set("path_pattern", pathPattern)
        .finish();
}

// MCPSearchResponse
MCPSearchResponse MCPSearchResponse::fromJson(const json& j) {
    MCPSearchResponse resp;
    readFieldValue(j, "total", resp.total);
    readFieldValue(j, "type", resp.type);
    readFieldValue(j, "execution_time_ms", resp.executionTimeMs);
    readFieldValue(j, "trace_id", resp.traceId);
    readFieldValue(j, "query_info", resp.queryInfo);
    readFieldValue(j, "paths", resp.paths);
    readStringMap(j, "search_stats", resp.searchStats);
    resp.pathsOnly = j.contains("paths");

    if (const auto it = j.find("results"); it != j.end() && it->is_array()) {
        resp.results.reserve(it->size());
        for (const auto& result : *it) {
            Result r;
            readFieldValue(result, "id", r.id);
            readFieldValue(result, "title", r.title);
            readFieldValue(result, "path", r.path);
            readFieldValue(result, "score", r.score);
            readFieldValue(result, "snippet", r.snippet);
            readFieldValue(result, "snippet_truncated", r.snippetTruncated);
            if (const auto h = result.find("hash"); h != result.end() && h->is_string())
                r.hash = h->get_ref<const std::string&>();
            if (const auto ls = result.find("line_start"); ls != result.end() && !ls->is_null())
                r.lineStart = ls->get<uint64_t>();
            if (const auto le = result.find("line_end"); le != result.end() && !le->is_null())
                r.lineEnd = le->get<uint64_t>();
            if (const auto cs = result.find("char_start"); cs != result.end() && !cs->is_null())
                r.charStart = cs->get<uint64_t>();
            if (const auto ce = result.find("char_end"); ce != result.end() && !ce->is_null())
                r.charEnd = ce->get<uint64_t>();
            if (const auto df = result.find("diff"); df != result.end() && !df->is_null())
                r.diff = *df;
            if (const auto lf = result.find("local_input_file");
                lf != result.end() && lf->is_string())
                r.localInputFile = lf->get_ref<const std::string&>();
            if (const auto sb = result.find("score_breakdown"); sb != result.end()) {
                const auto& b = *sb;
                if (const auto v = b.find("vector_score"); v != b.end())
                    r.vectorScore = v->get<float>();
                if (const auto v = b.find("keyword_score"); v != b.end())
                    r.keywordScore = v->get<float>();
                if (const auto v = b.find("kg_entity_score"); v != b.end())
                    r.kgEntityScore = v->get<float>();
                if (const auto v = b.find("structural_score"); v != b.end())
                    r.structuralScore = v->get<float>();
            }
            resp.results.push_back(std::move(r));
        }
    }
    return resp;
}

json MCPSearchResponse::toJson() const {
    JsonObj j;
    j.set("total", total)
        .set("type", type)
        .set("execution_time_ms", executionTimeMs)
        .setIfNotEmpty("trace_id", traceId)
        .setIfNotEmpty("query_info", queryInfo)
        .setIfNonEmptyContainer("search_stats", searchStats);
    const bool pathsMode = pathsOnly || !paths.empty();
    if (pathsMode) {
        j.set("paths", paths);
    }

    json resultsArray = makeReservedArray(results.size());
    auto& arr = resultsArray.get_ref<json::array_t&>();
    for (const auto& result : results) {
        JsonObj r;
        r.set("id", result.id);
        addRetrievalReference(r, result.hash);
        r.setIfNotEmpty("title", result.title).setIfNotEmpty("path", result.path);
        if (pathsMode) {
            arr.push_back(r.finish());
            continue;
        }
        r.set("score", result.score)
            .setIfNotEmpty("snippet", result.snippet)
            .setIfPresent("line_start", result.lineStart)
            .setIfPresent("line_end", result.lineEnd)
            .setIfPresent("char_start", result.charStart)
            .setIfPresent("char_end", result.charEnd)
            .setIfTrue("snippet_truncated", result.snippetTruncated)
            .setIfPresent("diff", result.diff)
            .setIfPresent("local_input_file", result.localInputFile);
        if (result.vectorScore || result.keywordScore || result.kgEntityScore ||
            result.structuralScore) {
            JsonObj breakdown;
            breakdown.setIfPresent("vector_score", result.vectorScore)
                .setIfPresent("keyword_score", result.keywordScore)
                .setIfPresent("kg_entity_score", result.kgEntityScore)
                .setIfPresent("structural_score", result.structuralScore);
            r.set("score_breakdown", breakdown.finish());
        }
        arr.push_back(r.finish());
    }
    return j.set("results", std::move(resultsArray)).finish();
}

// MCPGrepRequest
MCPGrepRequest MCPGrepRequest::fromJson(const json& j) {
    MCPGrepRequest req;
    readTuple(j, req, kGrepReqCommon);
    readFieldValue(j, "name", req.name);
    readFieldValue(j, "session", req.sessionName);
    readFieldValue(j, "cwd", req.cwd);
    readFieldValue(j, "tags", req.tags);
    readFieldValue(j, "match_all_tags", req.matchAllTags);
    req.afterContext = parseIntTolerant(j, "after_context", 0);
    req.beforeContext = parseIntTolerant(j, "before_context", 0);
    req.context = parseIntTolerant(j, "context", 0);
    if (j.contains("max_count")) {
        if (const int mc = parseIntTolerant(j, "max_count", -1); mc >= 0) {
            req.maxCount = mc;
        }
    }
    return req;
}

json MCPGrepRequest::toJson() const {
    return writeTupleObj(*this, kGrepReqCommon)
        .setIfNotEmpty("name", name)
        .set("after_context", afterContext)
        .set("before_context", beforeContext)
        .set("context", context)
        .setIfPresent("max_count", maxCount)
        .setIfNonEmptyContainer("tags", tags)
        .setIfTrue("match_all_tags", matchAllTags)
        .setIfNotEmpty("session", sessionName)
        .setIfNotEmpty("cwd", cwd)
        .finish();
}

// MCPGrepResponse
MCPGrepResponse MCPGrepResponse::fromJson(const json& j) {
    MCPGrepResponse resp;
    readFieldValue(j, "output", resp.output);
    readFieldValue(j, "match_count", resp.matchCount);
    readFieldValue(j, "file_count", resp.fileCount);
    readFieldValue(j, "regex_matches", resp.regexMatches);
    readFieldValue(j, "semantic_matches", resp.semanticMatches);
    readFieldValue(j, "execution_time_ms", resp.executionTimeMs);
    readFieldValue(j, "query_info", resp.queryInfo);
    readFieldValue(j, "output_truncated", resp.outputTruncated);
    readFieldValue(j, "output_max_bytes", resp.outputMaxBytes);
    readStringMap(j, "search_stats", resp.searchStats);

    if (const auto it = j.find("matches"); it != j.end() && it->is_array()) {
        resp.matches.reserve(it->size());
        for (const auto& m : *it) {
            Match gm;
            readFieldValue(m, "file", gm.file);
            readFieldValue(m, "line_number", gm.lineNumber);
            readFieldValue(m, "line_text", gm.lineText);
            readFieldValue(m, "context_before", gm.contextBefore);
            readFieldValue(m, "context_after", gm.contextAfter);
            readFieldValue(m, "match_type", gm.matchType);
            readFieldValue(m, "confidence", gm.confidence);
            readFieldValue(m, "match_id", gm.matchId);
            readFieldValue(m, "file_matches", gm.fileMatches);
            if (const auto h = m.find("hash"); h != m.end() && h->is_string()) {
                gm.hash = h->get_ref<const std::string&>();
            }
            resp.matches.push_back(std::move(gm));
        }
    }
    return resp;
}

json MCPGrepResponse::toJson() const {
    JsonObj j;
    j.set("output", output)
        .set("match_count", matchCount)
        .set("file_count", fileCount)
        .set("regex_matches", regexMatches)
        .set("semantic_matches", semanticMatches)
        .set("execution_time_ms", executionTimeMs)
        .setIfNotEmpty("query_info", queryInfo)
        .setIfNonEmptyContainer("search_stats", searchStats)
        .setIfTrue("output_truncated", outputTruncated)
        .setIfPositive("output_max_bytes", outputMaxBytes);

    if (!matches.empty()) {
        json arrJson = makeReservedArray(matches.size());
        auto& arr = arrJson.get_ref<json::array_t&>();
        for (const auto& m : matches) {
            JsonObj jm;
            jm.set("file", m.file)
                .set("line_number", m.lineNumber)
                .set("line_text", m.lineText)
                .set("context_before", m.contextBefore)
                .set("context_after", m.contextAfter)
                .set("match_type", m.matchType)
                .set("confidence", m.confidence)
                .setIfNotEmpty("match_id", m.matchId)
                .setIfPositive("file_matches", m.fileMatches);
            addRetrievalReference(jm, m.hash);
            arr.push_back(jm.finish());
        }
        j.set("matches", std::move(arrJson));
    }
    return j.finish();
}

// MCPDownloadRequest
MCPDownloadRequest MCPDownloadRequest::fromJson(const json& j) {
    MCPDownloadRequest req;
    readTuple(j, req, kDownloadReqCommon);
    if (const auto it = j.find("metadata"); it != j.end() && it->is_object()) {
        for (auto mit = it->begin(); mit != it->end(); ++mit) {
            const auto& v = mit.value();
            if (v.is_string()) {
                req.metadata.emplace(mit.key(), v.get_ref<const std::string&>());
            } else if (v.is_number_unsigned()) {
                req.metadata.emplace(mit.key(), std::to_string(v.get<unsigned long long>()));
            } else if (v.is_number_integer()) {
                req.metadata.emplace(mit.key(), std::to_string(v.get<long long>()));
            } else if (v.is_number_float()) {
                req.metadata.emplace(mit.key(), std::to_string(v.get<double>()));
            } else if (v.is_boolean()) {
                req.metadata.emplace(mit.key(), v.get<bool>() ? "true" : "false");
            } else {
                req.metadata.emplace(mit.key(), v.dump());
            }
        }
    }
    return req;
}

json MCPDownloadRequest::toJson() const {
    JsonObj meta;
    for (const auto& [k, v] : metadata) {
        meta.set(k, v);
    }
    return writeTupleObj(*this, kDownloadReqCommon).set("metadata", meta.finish()).finish();
}

// MCPDownloadResponse
MCPDownloadResponse MCPDownloadResponse::fromJson(const json& j) {
    MCPDownloadResponse resp;
    readTuple(j, resp, kDownloadRespBase);
    if (const auto it = j.find("http_status"); it != j.end())
        resp.httpStatus = it->get<int>();
    if (const auto it = j.find("etag"); it != j.end())
        resp.etag = it->get<std::string>();
    if (const auto it = j.find("last_modified"); it != j.end())
        resp.lastModified = it->get<std::string>();
    if (const auto it = j.find("checksum_ok"); it != j.end())
        resp.checksumOk = it->get<bool>();
    if (const auto it = j.find("content_type"); it != j.end())
        resp.contentType = it->get<std::string>();
    if (const auto it = j.find("suggested_name"); it != j.end())
        resp.suggestedName = it->get<std::string>();
    return resp;
}

json MCPDownloadResponse::toJson() const {
    return writeTupleObj(*this, kDownloadRespBase)
        .setIfPresent("http_status", httpStatus)
        .setIfPresent("etag", etag)
        .setIfPresent("last_modified", lastModified)
        .setIfPresent("checksum_ok", checksumOk)
        .setIfPresent("content_type", contentType)
        .setIfPresent("suggested_name", suggestedName)
        .finish();
}

MCPListDownloadJobsRequest MCPListDownloadJobsRequest::fromJson(const json& j) {
    (void)j;
    return {};
}

json MCPListDownloadJobsRequest::toJson() const {
    return json::object();
}

MCPListDownloadJobsResponse MCPListDownloadJobsResponse::fromJson(const json& j) {
    MCPListDownloadJobsResponse resp;
    if (const auto it = j.find("jobs"); it != j.end() && it->is_array()) {
        resp.jobs.reserve(it->size());
        for (const auto& item : *it) {
            if (item.is_object()) {
                resp.jobs.push_back(MCPDownloadJobResponse::fromJson(item));
            }
        }
    }
    return resp;
}

json MCPListDownloadJobsResponse::toJson() const {
    json arrJson = makeReservedArray(jobs.size());
    auto& arr = arrJson.get_ref<json::array_t&>();
    for (const auto& job : jobs) {
        arr.push_back(job.toJson());
    }
    return JsonObj{}.set("jobs", std::move(arrJson)).finish();
}

MCPDownloadJobsRequest MCPDownloadJobsRequest::fromJson(const json& j) {
    MCPDownloadJobsRequest req;
    req.action = "status";
    readTuple(j, req, kDownloadJobsReqFields);
    return req;
}

json MCPDownloadJobsRequest::toJson() const {
    return writeTupleObj(*this, kDownloadJobsReqFields).finish();
}

MCPDownloadJobsResponse MCPDownloadJobsResponse::fromJson(const json& j) {
    MCPDownloadJobsResponse resp;
    readFieldValue(j, "action", resp.action);
    if (const auto it = j.find("job"); it != j.end() && it->is_object()) {
        resp.job = MCPDownloadJobResponse::fromJson(*it);
    }
    if (const auto it = j.find("jobs"); it != j.end() && it->is_array()) {
        resp.jobs.reserve(it->size());
        for (const auto& item : *it) {
            if (item.is_object()) {
                resp.jobs.push_back(MCPDownloadJobResponse::fromJson(item));
            }
        }
    }
    return resp;
}

json MCPDownloadJobsResponse::toJson() const {
    JsonObj j;
    j.set("action", action);
    if (!job.jobId.empty()) {
        j.set("job", job.toJson());
    }
    if (!jobs.empty()) {
        json arrJson = makeReservedArray(jobs.size());
        auto& arr = arrJson.get_ref<json::array_t&>();
        for (const auto& item : jobs) {
            arr.push_back(item.toJson());
        }
        j.set("jobs", std::move(arrJson));
    }
    return j.finish();
}

// MCPStoreDocumentRequest
MCPStoreDocumentRequest MCPStoreDocumentRequest::fromJson(const json& j) {
    MCPStoreDocumentRequest req;
    auto normalized = detail::normalizeAddParams(j);
    req.inputError = normalized.error.value_or(std::string{});
    if (!req.inputError.empty()) {
        return req;
    }
    const auto& params = normalized.params;
    readTuple(params, req, kStoreDocReqCommon);
    if (const auto it = params.find("expect_hash"); it != params.end() && it->is_string()) {
        if (const auto& val = it->get_ref<const std::string&>(); !val.empty()) {
            req.expectHash = val;
        }
    }
    return req;
}

json MCPStoreDocumentRequest::toJson() const {
    auto j = writeTupleObj(*this, kStoreDocReqCommon);
    if (expectHash.has_value() && !expectHash->empty()) {
        j.set("expect_hash", *expectHash);
    }
    return j.finish();
}

// MCPRetrieveDocumentRequest
MCPRetrieveDocumentRequest MCPRetrieveDocumentRequest::fromJson(const json& j) {
    MCPRetrieveDocumentRequest req;
    req.includeContent = true;
    readTuple(j, req, kRetrieveDocReqCommon);
    if (const auto it = j.find("version"); it != j.end() && !it->is_null()) {
        if (it->is_number_unsigned()) {
            const auto u = it->get<uint64_t>();
            req.version = u <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                              ? static_cast<int64_t>(u)
                              : std::numeric_limits<int64_t>::max();
        } else if (it->is_number_integer()) {
            req.version = it->get<int64_t>();
        }
    }
    return req;
}

json MCPRetrieveDocumentRequest::toJson() const {
    return writeTupleObj(*this, kRetrieveDocReqCommon).setIfPresent("version", version).finish();
}

// MCPRetrieveDocumentResponse
MCPRetrieveDocumentResponse MCPRetrieveDocumentResponse::fromJson(const json& j) {
    MCPRetrieveDocumentResponse resp;
    readTuple(j, resp, kRetrieveDocRespBase);
    readFieldValue(j, "content_truncated", resp.contentTruncated);
    readFieldValue(j, "content_bytes", resp.contentBytes);
    readFieldValue(j, "content_max_bytes", resp.contentMaxBytes);
    if (const auto it = j.find("compression_algorithm"); it != j.end() && !it->is_null())
        resp.compressionAlgorithm = static_cast<uint8_t>(it->get<uint32_t>());
    if (const auto it = j.find("compression_level"); it != j.end() && !it->is_null())
        resp.compressionLevel = static_cast<uint8_t>(it->get<uint32_t>());
    if (const auto it = j.find("uncompressed_size"); it != j.end() && !it->is_null())
        resp.uncompressedSize = it->get<uint64_t>();
    if (const auto it = j.find("compressed_crc32"); it != j.end() && !it->is_null())
        resp.compressedCrc32 = it->get<uint32_t>();
    if (const auto it = j.find("uncompressed_crc32"); it != j.end() && !it->is_null())
        resp.uncompressedCrc32 = it->get<uint32_t>();
    if (const auto it = j.find("compression_header"); it != j.end() && !it->is_null())
        resp.compressionHeader = it->get<std::string>();
    if (const auto it = j.find("content"); it != j.end())
        resp.content = it->get<std::string>();
    readStringMap(j, "metadata", resp.metadata);
    readJsonArrayField(j, "related", resp.related);
    return resp;
}

json MCPRetrieveDocumentResponse::toJson() const {
    return writeTupleObj(*this, kRetrieveDocRespBase)
        .setIfPresent("content", content)
        .setIfTrue("content_truncated", contentTruncated)
        .setIfPositive("content_bytes", contentBytes)
        .setIfPositive("content_max_bytes", contentMaxBytes)
        .setIfNonEmptyContainer("metadata", metadata)
        .setIfNonEmptyContainer("related", related)
        .setIfPresent("compression_algorithm", compressionAlgorithm)
        .setIfPresent("compression_level", compressionLevel)
        .setIfPresent("uncompressed_size", uncompressedSize)
        .setIfPresent("compressed_crc32", compressedCrc32)
        .setIfPresent("uncompressed_crc32", uncompressedCrc32)
        .setIfPresent("compression_header", compressionHeader)
        .finish();
}

// MCPListDocumentsRequest
MCPListDocumentsRequest MCPListDocumentsRequest::fromJson(const json& j) {
    MCPListDocumentsRequest req;
    readTuple(j, req, kListDocsReqCommon);
    if (const auto it = j.find("metadata_filters"); it != j.end() && it->is_object()) {
        for (const auto& [k, v] : it->items()) {
            if (v.is_string()) {
                req.metadataFilters.emplace(k, v.get_ref<const std::string&>());
            } else if (!v.is_null()) {
                req.metadataFilters.emplace(k, v.dump());
            }
        }
    }
    return req;
}

json MCPListDocumentsRequest::toJson() const {
    return writeTupleObj(*this, kListDocsReqCommon)
        .set("metadata_filters", metadataFilters)
        .finish();
}

// MCPSessionPinRequest
MCPSessionPinRequest MCPSessionPinRequest::fromJson(const json& j) {
    MCPSessionPinRequest req;
    readFieldValue(j, "path", req.path);
    readFieldValue(j, "tags", req.tags);
    if (const auto it = j.find("metadata"); it != j.end() && it->is_object()) {
        req.metadata = *it;
    } else {
        req.metadata = json::object();
    }
    return req;
}

json MCPSessionPinRequest::toJson() const {
    return JsonObj{}.set("path", path).set("tags", tags).set("metadata", metadata).finish();
}

// MCPListDocumentsResponse
MCPListDocumentsResponse MCPListDocumentsResponse::fromJson(const json& j) {
    MCPListDocumentsResponse resp;
    readJsonArrayField(j, "documents", resp.documents);
    readFieldValue(j, "total", resp.total);
    readFieldValue(j, "query_info", resp.queryInfo);
    readStringMap(j, "list_stats", resp.listStats);
    return resp;
}

json MCPListDocumentsResponse::toJson() const {
    return JsonObj{}
        .set("documents", documents)
        .set("total", total)
        .setIfNotEmpty("query_info", queryInfo)
        .setIfNonEmptyContainer("list_stats", listStats)
        .finish();
}

// MCPFileHistoryRequest
MCPFileHistoryRequest MCPFileHistoryRequest::fromJson(const json& j) {
    MCPFileHistoryRequest req;
    readFieldValue(j, "filepath", req.filepath);
    if (req.filepath.empty())
        readFieldValue(j, "name", req.filepath);
    if (req.filepath.empty())
        readFieldValue(j, "path", req.filepath);
    return req;
}

json MCPFileHistoryRequest::toJson() const {
    return JsonObj{}.set("filepath", filepath).finish();
}

// MCPFileHistoryResponse
MCPFileHistoryResponse MCPFileHistoryResponse::fromJson(const json& j) {
    MCPFileHistoryResponse resp;
    readFieldValue(j, "filepath", resp.filepath);
    readFieldValue(j, "found", resp.found);
    readFieldValue(j, "total_versions", resp.totalVersions);
    readFieldValue(j, "message", resp.message);
    if (const auto it = j.find("versions"); it != j.end() && it->is_array()) {
        resp.versions.reserve(it->size());
        for (const auto& item : *it) {
            if (!item.is_object())
                continue;
            VersionEntry entry;
            readTuple(item, entry, kFileHistoryEntryFields);
            resp.versions.push_back(std::move(entry));
        }
    }
    return resp;
}

json MCPFileHistoryResponse::toJson() const {
    json versionsArr = makeReservedArray(versions.size());
    auto& arr = versionsArr.get_ref<json::array_t&>();
    for (const auto& v : versions) {
        arr.push_back(writeTupleObj(v, kFileHistoryEntryFields).finish());
    }
    return JsonObj{}
        .set("filepath", filepath)
        .set("found", found)
        .set("total_versions", totalVersions)
        .set("versions", std::move(versionsArr))
        .setIfNotEmpty("message", message)
        .finish();
}

// MCPDiffRequest
MCPDiffRequest MCPDiffRequest::fromJson(const json& j) {
    MCPDiffRequest req;
    readFieldValue(j, "name", req.name);
    if (req.name.empty())
        readFieldValue(j, "filepath", req.name);
    if (const auto it = j.find("from_version");
        it != j.end() && (it->is_number_integer() || it->is_number_unsigned())) {
        req.fromVersion = it->get<int64_t>();
    }
    if (const auto it = j.find("to_version");
        it != j.end() && (it->is_number_integer() || it->is_number_unsigned())) {
        req.toVersion = it->get<int64_t>();
    }
    readTuple(j, req, kDiffReqBase);
    return req;
}

json MCPDiffRequest::toJson() const {
    return writeTupleObj(*this, kDiffReqBase)
        .set("name", name)
        .setIfPresent("from_version", fromVersion)
        .setIfPresent("to_version", toVersion)
        .finish();
}

// MCPDiffResponse
MCPDiffResponse MCPDiffResponse::fromJson(const json& j) {
    MCPDiffResponse resp;
    readJsonObjectField(j, "from", resp.from);
    readJsonObjectField(j, "to", resp.to);
    readTuple(j, resp, kDiffRespBase);
    return resp;
}

json MCPDiffResponse::toJson() const {
    return writeTupleObj(*this, kDiffRespBase).set("from", from).set("to", to).finish();
}

// MCPStatsResponse
MCPStatsResponse MCPStatsResponse::fromJson(const json& j) {
    MCPStatsResponse resp;
    readTuple(j, resp, kStatsRespBase);
    readFieldValue(j, "additional_stats", resp.additionalStats);
    readJsonArrayField(j, "file_types", resp.fileTypes);
    return resp;
}

json MCPStatsResponse::toJson() const {
    return writeTupleObj(*this, kStatsRespBase)
        .setIfNonEmptyContainer("file_types", fileTypes)
        .setIfNonEmptyContainer("additional_stats", additionalStats)
        .finish();
}

// MCPUpdateMetadataRequest
MCPUpdateMetadataRequest MCPUpdateMetadataRequest::fromJson(const json& j) {
    MCPUpdateMetadataRequest req;
    readTuple(j, req, kUpdateMetaReqCommon);
    readFieldValue(j, "use_session", req.useSession);
    readFieldValue(j, "session", req.sessionName);
    return req;
}

json MCPUpdateMetadataRequest::toJson() const {
    return writeTupleObj(*this, kUpdateMetaReqCommon).finish();
}

// MCPUpdateMetadataResponse
MCPUpdateMetadataResponse MCPUpdateMetadataResponse::fromJson(const json& j) {
    MCPUpdateMetadataResponse resp;
    readTuple(j, resp, kUpdateMetaRespBase);
    readFieldValue(j, "updated_hashes", resp.updatedHashes);
    return resp;
}

json MCPUpdateMetadataResponse::toJson() const {
    return writeTupleObj(*this, kUpdateMetaRespBase)
        .setIfNonEmptyContainer("updated_hashes", updatedHashes)
        .finish();
}

// MCPListCollectionsRequest / Response
MCPListCollectionsRequest MCPListCollectionsRequest::fromJson([[maybe_unused]] const json& j) {
    return {};
}

json MCPListCollectionsRequest::toJson() const {
    return json::object();
}

MCPListCollectionsResponse MCPListCollectionsResponse::fromJson(const json& j) {
    MCPListCollectionsResponse resp;
    if (const auto it = j.find("collections"); it != j.end() && it->is_array()) {
        resp.collections.reserve(it->size());
        for (const auto& c : *it) {
            if (c.is_string()) {
                resp.collections.push_back(c.get_ref<const std::string&>());
            }
        }
    }
    return resp;
}

json MCPListCollectionsResponse::toJson() const {
    return JsonObj{}.set("collections", collections).finish();
}

// MCPSuggestContextRequest / Response
MCPSuggestContextRequest MCPSuggestContextRequest::fromJson(const json& j) {
    MCPSuggestContextRequest req;
    if (const auto it = j.find("query"); it != j.end() && it->is_string()) {
        req.query = normalizeQuery(it->get_ref<const std::string&>());
    }
    req.limit = parseSizeTolerant(j, "limit", 5);
    readTuple(j, req, kSuggestCtxReqCommon);
    return req;
}

json MCPSuggestContextRequest::toJson() const {
    return writeTupleObj(*this, kSuggestCtxReqCommon)
        .set("query", query)
        .set("limit", limit)
        .finish();
}

MCPSuggestContextResponse MCPSuggestContextResponse::fromJson(const json& j) {
    MCPSuggestContextResponse resp;
    readFieldValue(j, "query", resp.query);
    readFieldValue(j, "total", resp.total);
    if (const auto it = j.find("suggestions"); it != j.end() && it->is_array()) {
        resp.suggestions.reserve(it->size());
        for (const auto& item : *it) {
            Suggestion suggestion;
            readFieldValue(item, "snapshot_id", suggestion.snapshotId);
            readFieldValue(item, "label", suggestion.label);
            readFieldValue(item, "directory_path", suggestion.directoryPath);
            readFieldValue(item, "score", suggestion.score);
            readFieldValue(item, "supporting_result_count", suggestion.supportingResultCount);
            if (const auto sit = item.find("supporting_results");
                sit != item.end() && sit->is_array()) {
                suggestion.supportingResults.reserve(sit->size());
                for (const auto& sr : *sit) {
                    SupportingResult supporting;
                    readFieldValue(sr, "id", supporting.id);
                    readFieldValue(sr, "hash", supporting.hash);
                    readFieldValue(sr, "title", supporting.title);
                    readFieldValue(sr, "path", supporting.path);
                    readFieldValue(sr, "score", supporting.score);
                    readFieldValue(sr, "snippet", supporting.snippet);
                    suggestion.supportingResults.push_back(std::move(supporting));
                }
            }
            resp.suggestions.push_back(std::move(suggestion));
        }
    }
    return resp;
}

json MCPSuggestContextResponse::toJson() const {
    json suggestionsJson = makeReservedArray(suggestions.size());
    auto& sArr = suggestionsJson.get_ref<json::array_t&>();
    for (const auto& suggestion : suggestions) {
        json supportingJson = makeReservedArray(suggestion.supportingResults.size());
        auto& srArr = supportingJson.get_ref<json::array_t&>();
        for (const auto& supporting : suggestion.supportingResults) {
            srArr.push_back(JsonObj{}
                                .set("id", supporting.id)
                                .set("score", supporting.score)
                                .setIfNotEmpty("hash", supporting.hash)
                                .setIfNotEmpty("title", supporting.title)
                                .setIfNotEmpty("path", supporting.path)
                                .setIfNotEmpty("snippet", supporting.snippet)
                                .finish());
        }
        sArr.push_back(JsonObj{}
                           .set("snapshot_id", suggestion.snapshotId)
                           .set("score", suggestion.score)
                           .set("supporting_result_count", suggestion.supportingResultCount)
                           .set("supporting_results", std::move(supportingJson))
                           .setIfNotEmpty("label", suggestion.label)
                           .setIfNotEmpty("directory_path", suggestion.directoryPath)
                           .finish());
    }
    return JsonObj{}
        .set("query", query)
        .set("total", total)
        .set("suggestions", std::move(suggestionsJson))
        .finish();
}

// MCPSemanticDedupeRequest / Response
MCPSemanticDedupeRequest MCPSemanticDedupeRequest::fromJson(const json& j) {
    MCPSemanticDedupeRequest req;
    readFieldValue(j, "group_key", req.groupKey);
    req.limit = parseSizeTolerant(j, "limit", 25);
    if (const auto it = j.find("document_ids"); it != j.end() && it->is_array()) {
        req.documentIds.reserve(it->size());
        for (const auto& id : *it) {
            if (id.is_number_integer()) {
                req.documentIds.push_back(id.get<int64_t>());
            }
        }
    }
    return req;
}

json MCPSemanticDedupeRequest::toJson() const {
    return JsonObj{}
        .set("group_key", groupKey)
        .set("document_ids", documentIds)
        .set("limit", limit)
        .finish();
}

MCPSemanticDedupeResponse MCPSemanticDedupeResponse::fromJson(const json& j) {
    MCPSemanticDedupeResponse resp;
    readFieldValue(j, "total", resp.total);
    if (const auto it = j.find("groups"); it != j.end() && it->is_array()) {
        resp.groups.reserve(it->size());
        for (const auto& item : *it) {
            Group group;
            readTuple(item, group, kDedupeGroupBase);
            if (const auto mit = item.find("members"); mit != item.end() && mit->is_array()) {
                group.members.reserve(mit->size());
                for (const auto& memberItem : *mit) {
                    Member member;
                    readTuple(memberItem, member, kDedupeMemberFields);
                    group.members.push_back(std::move(member));
                }
            }
            resp.groups.push_back(std::move(group));
        }
    }
    return resp;
}

json MCPSemanticDedupeResponse::toJson() const {
    json groupsJson = makeReservedArray(groups.size());
    auto& gArr = groupsJson.get_ref<json::array_t&>();
    for (const auto& group : groups) {
        json membersJson = makeReservedArray(group.members.size());
        auto& mArr = membersJson.get_ref<json::array_t&>();
        for (const auto& member : group.members) {
            mArr.push_back(writeTupleObj(member, kDedupeMemberFields).finish());
        }
        gArr.push_back(
            writeTupleObj(group, kDedupeGroupBase).set("members", std::move(membersJson)).finish());
    }
    return JsonObj{}.set("total", total).set("groups", std::move(groupsJson)).finish();
}

// MCPGraphRequest
MCPGraphRequest MCPGraphRequest::fromJson(const json& j) {
    MCPGraphRequest req;
    readFieldValue(j, "action", req.action);
    readFieldValue(j, "hash", req.hash);
    readFieldValue(j, "name", req.name);
    readFieldValue(j, "node_key", req.nodeKey);
    readFieldValue(j, "list_types", req.listTypes);
    readFieldValue(j, "list_type", req.listType);
    readFieldValue(j, "isolated", req.isolated);
    readFieldValue(j, "relation_filters", req.relationFilters);
    readFieldValue(j, "relation", req.relation);
    readFieldValue(j, "reverse", req.reverse);
    readFieldValue(j, "hydrate_fully", req.hydrateFully);
    readFieldValue(j, "scope_snapshot", req.scopeSnapshot);
    readFieldValue(j, "symbol", req.symbol);
    readFieldValue(j, "file", req.file);
    readFieldValue(j, "from", req.fromSymbol);
    readFieldValue(j, "to", req.toSymbol);
    readFieldValue(j, "document_hash", req.documentHash);
    readFieldValue(j, "skip_existing_nodes", req.skipExistingNodes);
    readFieldValue(j, "skip_existing_edges", req.skipExistingEdges);
    readFieldValue(j, "ns", req.ns);
    readFieldValue(j, "dry_run", req.dryRun);
    readFieldValue(j, "include_foreign_edges", req.includeForeignEdges);
    readFieldValue(j, "strict", req.strict);

    req.nodeId = static_cast<int64_t>(parseIntTolerant(j, "node_id", -1));
    req.depth = parseIntTolerant(j, "depth", 1);
    req.limit = parseSizeTolerant(j, "limit", 100);
    req.offset = parseSizeTolerant(j, "offset", 0);
    req.line = static_cast<int32_t>(parseIntTolerant(j, "line", -1));

    const bool includePropsShorthand = detail::jsonValueOr(j, "include_properties", false);
    req.includeNodeProperties =
        detail::jsonValueOr(j, "include_node_properties", includePropsShorthand);
    req.includeEdgeProperties =
        detail::jsonValueOr(j, "include_edge_properties", includePropsShorthand);

    if (const auto it = j.find("nodes"); it != j.end() && it->is_array()) {
        req.nodes.reserve(it->size());
        for (const auto& n : *it) {
            MCPKgIngestNodeInput node;
            readFieldValue(n, "node_key", node.nodeKey);
            readFieldValue(n, "label", node.label);
            readFieldValue(n, "type", node.type);
            readFieldValue(n, "properties", node.properties);
            req.nodes.push_back(std::move(node));
        }
    }
    if (const auto it = j.find("edges"); it != j.end() && it->is_array()) {
        req.edges.reserve(it->size());
        for (const auto& e : *it) {
            MCPKgIngestEdgeInput edge;
            readFieldValue(e, "src_node_key", edge.srcNodeKey);
            readFieldValue(e, "dst_node_key", edge.dstNodeKey);
            readFieldValue(e, "relation", edge.relation);
            readFieldValue(e, "weight", edge.weight);
            readFieldValue(e, "properties", edge.properties);
            req.edges.push_back(std::move(edge));
        }
    }
    if (const auto it = j.find("aliases"); it != j.end() && it->is_array()) {
        req.aliases.reserve(it->size());
        for (const auto& a : *it) {
            MCPKgIngestAliasInput alias;
            readTuple(a, alias, kGraphAliasFields);
            req.aliases.push_back(std::move(alias));
        }
    }
    return req;
}

json MCPGraphRequest::toJson() const {
    JsonObj j;
    j.set("action", action)
        .set("hash", hash)
        .set("name", name)
        .set("node_key", nodeKey)
        .set("node_id", nodeId)
        .set("list_types", listTypes)
        .set("list_type", listType)
        .set("isolated", isolated)
        .set("relation_filters", relationFilters)
        .set("relation", relation)
        .set("depth", depth)
        .set("limit", limit)
        .set("offset", offset)
        .set("reverse", reverse)
        .set("include_node_properties", includeNodeProperties)
        .set("include_edge_properties", includeEdgeProperties)
        .set("hydrate_fully", hydrateFully)
        .set("scope_snapshot", scopeSnapshot);

    if (!nodes.empty()) {
        json jnodes = makeReservedArray(nodes.size());
        auto& arr = jnodes.get_ref<json::array_t&>();
        for (const auto& n : nodes) {
            JsonObj jn;
            jn.set("node_key", n.nodeKey).set("label", n.label).set("type", n.type);
            if (!n.properties.is_null())
                jn.set("properties", n.properties);
            arr.push_back(jn.finish());
        }
        j.set("nodes", std::move(jnodes));
    }
    if (!edges.empty()) {
        json jedges = makeReservedArray(edges.size());
        auto& arr = jedges.get_ref<json::array_t&>();
        for (const auto& e : edges) {
            JsonObj je;
            je.set("src_node_key", e.srcNodeKey)
                .set("dst_node_key", e.dstNodeKey)
                .set("relation", e.relation)
                .set("weight", e.weight);
            if (!e.properties.is_null())
                je.set("properties", e.properties);
            arr.push_back(je.finish());
        }
        j.set("edges", std::move(jedges));
    }
    if (!aliases.empty()) {
        json jaliases = makeReservedArray(aliases.size());
        auto& arr = jaliases.get_ref<json::array_t&>();
        for (const auto& a : aliases) {
            arr.push_back(writeTupleObj(a, kGraphAliasFields).finish());
        }
        j.set("aliases", std::move(jaliases));
    }

    return j.setIfNotEmpty("document_hash", documentHash)
        .set("skip_existing_nodes", skipExistingNodes)
        .set("skip_existing_edges", skipExistingEdges)
        .setIfNotEmpty("ns", ns)
        .setIfTrue("dry_run", dryRun)
        .setIfTrue("include_foreign_edges", includeForeignEdges)
        .setIfTrue("strict", strict)
        .finish();
}

// MCPGraphResponse
MCPGraphResponse MCPGraphResponse::fromJson(const json& j) {
    MCPGraphResponse resp;
    readFieldValue(j, "action", resp.action);
    readFieldValue(j, "origin", resp.origin);
    readFieldValue(j, "connected_nodes", resp.connectedNodes);
    readFieldValue(j, "node_type_counts", resp.nodeTypeCounts);
    readFieldValue(j, "total_nodes_found", resp.totalNodesFound);
    readFieldValue(j, "total_edges_traversed", resp.totalEdgesTraversed);
    readFieldValue(j, "truncated", resp.truncated);
    readFieldValue(j, "max_depth_reached", resp.maxDepthReached);
    readFieldValue(j, "query_time_ms", resp.queryTimeMs);
    readFieldValue(j, "kg_available", resp.kgAvailable);
    readFieldValue(j, "warning", resp.warning);
    readFieldValue(j, "nodes_inserted", resp.nodesInserted);
    readFieldValue(j, "nodes_skipped", resp.nodesSkipped);
    readFieldValue(j, "edges_inserted", resp.edgesInserted);
    readFieldValue(j, "edges_skipped", resp.edgesSkipped);
    readFieldValue(j, "aliases_inserted", resp.aliasesInserted);
    readFieldValue(j, "aliases_skipped", resp.aliasesSkipped);
    readFieldValue(j, "success", resp.success);
    readFieldValue(j, "errors", resp.errors);
    readFieldValue(j, "nodes_updated", resp.nodesUpdated);
    readFieldValue(j, "edges_updated", resp.edgesUpdated);
    readFieldValue(j, "nodes_removed", resp.nodesRemoved);
    readFieldValue(j, "edges_removed", resp.edgesRemoved);
    readFieldValue(j, "dry_run", resp.dryRun);
    readFieldValue(j, "foreign_edges_removed", resp.foreignEdgesRemoved);
    readFieldValue(j, "refused", resp.refused);
    readFieldValue(j, "aliases_updated", resp.aliasesUpdated);
    readJsonArrayField(j, "unresolved_edges", resp.unresolvedEdges);
    readJsonArrayField(j, "ns_conflicts", resp.nsConflicts);
    return resp;
}

json MCPGraphResponse::toJson() const {
    JsonObj j;
    j.set("action", action);

    if (action == "ingest") {
        j.set("nodes_inserted", nodesInserted)
            .set("nodes_skipped", nodesSkipped)
            .set("edges_inserted", edgesInserted)
            .set("edges_skipped", edgesSkipped)
            .set("aliases_inserted", aliasesInserted)
            .set("aliases_skipped", aliasesSkipped)
            .set("nodes_updated", nodesUpdated)
            .set("edges_updated", edgesUpdated)
            .set("unresolved_edges", unresolvedEdges.is_array() ? unresolvedEdges : json::array())
            .set("aliases_updated", aliasesUpdated)
            .set("ns_conflicts", nsConflicts.is_array() ? nsConflicts : json::array())
            .set("success", success)
            .setIfNonEmptyContainer("errors", errors);
    } else if (action == "remove") {
        j.set("nodes_removed", nodesRemoved)
            .set("edges_removed", edgesRemoved)
            .set("foreign_edges_removed", foreignEdgesRemoved)
            .set("refused", refused)
            .set("dry_run", dryRun)
            .set("success", success)
            .setIfNonEmptyContainer("errors", errors);
    } else if (!navResult.is_null()) {
        for (auto it = navResult.begin(); it != navResult.end(); ++it) {
            j.set(it.key(), it.value());
        }
        j.set("kg_available", kgAvailable).setIfNotEmpty("warning", warning);
    } else {
        j.set("origin", origin).set("connected_nodes", connectedNodes);
        if (!nodeTypeCounts.is_null() && !nodeTypeCounts.empty()) {
            j.set("node_type_counts", nodeTypeCounts);
        }
        j.set("total_nodes_found", totalNodesFound)
            .set("total_edges_traversed", totalEdgesTraversed)
            .set("truncated", truncated)
            .set("max_depth_reached", maxDepthReached)
            .set("query_time_ms", queryTimeMs)
            .set("kg_available", kgAvailable)
            .setIfNotEmpty("warning", warning);
    }
    return j.finish();
}

} // namespace yams::mcp
