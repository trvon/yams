#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace yams::metadata {

struct DocumentQueryOptions;

namespace repository {

/// True when `key` can be safely interpolated into a SQLite JSON path expression `$.\"<key>\"`.
[[nodiscard]] inline bool isSafeJsonPathKey(std::string_view key) noexcept {
    if (key.empty()) {
        return false;
    }
    for (unsigned char c : key) {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                        (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == ':' ||
                        c == '/';
        if (!ok) {
            return false;
        }
    }
    return true;
}

struct BindParam {
    enum class Type { Text, Int } type;
    std::string text;
    int64_t integer{0};
};

void addTextParam(std::vector<BindParam>& params, std::string value);
void addIntParam(std::vector<BindParam>& params, int64_t value);

void appendDocumentQueryFilters(const DocumentQueryOptions& options, bool joinFtsForContains,
                                bool hasPathIndexing, std::vector<std::string>& conditions,
                                std::vector<BindParam>& params, bool logExactPath,
                                bool hasExpiresAt = true);
void appendMetadataValueCountDocumentFilters(const DocumentQueryOptions& options,
                                             bool joinFtsForContains, bool hasPathIndexing,
                                             std::vector<std::string>& conditions,
                                             std::vector<BindParam>& params,
                                             bool hasExpiresAt = true);

} // namespace repository
} // namespace yams::metadata
