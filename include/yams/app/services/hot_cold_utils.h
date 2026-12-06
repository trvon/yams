#pragma once

#include <spdlog/spdlog.h>
#include <cctype>
#include <optional>
#include <string>
#include <string_view>

#include <yams/config/config_helpers.h>

namespace yams::app::services {

enum class HotColdMode { HotOnly, ColdOnly, Auto };

inline std::optional<HotColdMode> getEnvMode(std::string_view envVar) {
    auto val = yams::config::getenv_optional(envVar);
    if (!val)
        return std::nullopt;

    std::string mode = *val;
    // Normalize to lowercase
    for (char& c : mode) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }

    if (mode == "hot_only" || mode == "hot") {
        return HotColdMode::HotOnly;
    } else if (mode == "cold_only" || mode == "cold") {
        return HotColdMode::ColdOnly;
    } else if (mode == "auto") {
        return HotColdMode::Auto;
    }
    // Invalid - log warning
    spdlog::warn("Invalid {} value '{}', defaulting to 'auto'", envVar, *val);
    return std::nullopt;
}

inline HotColdMode getListMode() {
    if (auto mode = getEnvMode("YAMS_LIST_MODE"))
        return *mode;
    return HotColdMode::Auto;
}

inline HotColdMode getRetrievalMode() {
    if (auto mode = getEnvMode("YAMS_RETRIEVAL_MODE"))
        return *mode;
    return HotColdMode::Auto;
}

inline bool isForceHot(HotColdMode mode) {
    return mode == HotColdMode::HotOnly;
}

} // namespace yams::app::services
