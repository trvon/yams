#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yams/core/types.h>

namespace yams::cli {

namespace detail {

inline bool isValidMetadataKeyChar(char ch) {
    const bool isAlpha = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
    const bool isDigit = (ch >= '0' && ch <= '9');
    return isAlpha || isDigit || ch == '_' || ch == '.' || ch == ':' || ch == '/' || ch == '-';
}

// If `raw` starting at `pos` (after skipping optional leading ASCII spaces/tabs) begins with a
// valid non-empty metadata key (`[A-Za-z0-9_.:/-]+`) immediately followed by `=`, writes the key
// bounds `[keyStart, eqPos)` and returns true.
inline bool matchMetadataKeyPrefix(std::string_view raw, size_t pos, size_t& keyStart,
                                   size_t& eqPos) {
    while (pos < raw.size() && (raw[pos] == ' ' || raw[pos] == '\t')) {
        ++pos;
    }
    const size_t start = pos;
    while (pos < raw.size() && isValidMetadataKeyChar(raw[pos])) {
        ++pos;
    }
    if (pos == start || pos >= raw.size() || raw[pos] != '=') {
        return false;
    }
    keyStart = start;
    eqPos = pos;
    return true;
}

} // namespace detail

// Parse one or more `--metadata` / `--expect-meta` arguments into ordered (key, value) pairs.
// Supports repeatable flags (`-m k1=v1 -m k2=v2`) and comma-separated pairs (`-m "k1=v1,k2=v2"`),
// splitting on `,` only when the following segment starts with a valid non-empty key
// (`[A-Za-z0-9_.:/-]+`) followed by `=`. Commas inside free-text values are preserved.
inline yams::Result<std::vector<std::pair<std::string, std::string>>>
parseMetadataArgs(const std::vector<std::string>& rawArgs,
                  std::string_view flagName = "--metadata") {
    std::vector<std::pair<std::string, std::string>> parsed;
    parsed.reserve(rawArgs.size());

    for (const auto& raw : rawArgs) {
        std::string_view view(raw);
        size_t keyStart = 0;
        size_t eqPos = 0;
        if (!detail::matchMetadataKeyPrefix(view, 0, keyStart, eqPos)) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               std::string(flagName) +
                                   " entries must be formatted as key=value: " + raw};
        }

        while (true) {
            const std::string key(view.substr(keyStart, eqPos - keyStart));
            const size_t valueStart = eqPos + 1;

            size_t scan = valueStart;
            size_t nextKeyStart = 0;
            size_t nextEqPos = 0;
            size_t valueEnd = view.size();
            bool hasNext = false;

            while (scan < view.size()) {
                const size_t commaPos = view.find(',', scan);
                if (commaPos == std::string_view::npos) {
                    break;
                }
                if (detail::matchMetadataKeyPrefix(view, commaPos + 1, nextKeyStart, nextEqPos)) {
                    valueEnd = commaPos;
                    hasNext = true;
                    break;
                }
                scan = commaPos + 1;
            }

            parsed.emplace_back(key, std::string(view.substr(valueStart, valueEnd - valueStart)));
            if (!hasNext) {
                break;
            }
            keyStart = nextKeyStart;
            eqPos = nextEqPos;
        }
    }

    return parsed;
}

} // namespace yams::cli
