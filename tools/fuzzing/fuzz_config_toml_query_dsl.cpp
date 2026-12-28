// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/config/detail/config_parse_utils.h>
#include <yams/search/query_qualifiers.hpp>
#include <yams/search/query_router.h>

#include <spdlog/spdlog.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

extern "C" int LLVMFuzzerInitialize(int*, char***) {
    spdlog::set_level(spdlog::level::off);
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size == 0 || size > 16384) {
        return 0;
    }

    std::string_view input(reinterpret_cast<const char*>(data), size);

    // 1. Fuzz config scalar parsers (unsigned/signed integral and strict finite double).
    (void)yams::config::detail::parseUnsignedIntegral<std::uint64_t>(input);
    (void)yams::config::detail::parseSignedIntegral<std::int64_t>(input);
    if (auto d = yams::config::detail::parseDoubleViaStrtod(input); d.has_value()) {
        if (!std::isfinite(*d)) {
            __builtin_trap();
        }
    }

    // 2. Fuzz search query qualifier DSL & structured metadata extractor.
    auto parsed = yams::search::parseQueryQualifiers(std::string(input));
    if (parsed.normalizedQuery.size() > input.size() + 64) {
        __builtin_trap();
    }
    auto structured = yams::search::extractStructuredMetadataQuery(input);
    if (structured.residualQuery.size() > input.size() + 64) {
        __builtin_trap();
    }

    // 3. Fuzz QueryRouter classification heuristics.
    yams::search::QueryRouter router;
    (void)router.route(input);
    if (!parsed.normalizedQuery.empty()) {
        (void)router.route(parsed.normalizedQuery);
    }

    return 0;
}
