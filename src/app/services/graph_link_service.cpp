#include <yams/app/services/graph_link_service.hpp>

#include <yams/common/hash_predicates.h>
#include <yams/metadata/kg_relation_summary.h>
#include <yams/metadata/path_utils.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cmath>

namespace yams::app::services {

namespace {

Error invalid(std::string message) {
    return Error{ErrorCode::InvalidArgument, std::move(message)};
}

using json = nlohmann::json;

Result<std::string>
validatePropertyPairs(std::string_view ns, std::string_view note,
                      const std::vector<std::pair<std::string, std::string>>& propPairs) {
    json obj = json::object();
    for (const auto& [key, val] : propPairs) {
        if (key.empty()) {
            return invalid("Invalid edge property: expected non-empty key");
        }
        if (key == "ns" && val.empty()) {
            return invalid("Edge property 'ns' must not be empty");
        }
        obj[key] = val;
    }

    if (!note.empty()) {
        if (auto it = obj.find("note"); it != obj.end() && it->get<std::string>() != note) {
            return invalid("Conflicting values for edge property 'note' (--note vs --prop)");
        }
        obj["note"] = std::string(note);
    }

    if (!ns.empty()) {
        if (auto it = obj.find("ns"); it != obj.end() && it->get<std::string>() != ns) {
            return invalid("Conflicting values for edge namespace (--ns vs --prop ns=...)");
        }
        obj["ns"] = std::string(ns);
    }

    if (obj.empty()) {
        return std::string{};
    }
    return obj.dump();
}

} // namespace

bool isWindowsDrivePath(std::string_view value) {
    if (value.size() < 2) {
        return false;
    }
    const bool isDriveLetter = std::isalpha(static_cast<unsigned char>(value[0])) != 0;
    if (!isDriveLetter || value[1] != ':') {
        return false;
    }
    return value.size() == 2 || value[2] == '\\' || value[2] == '/';
}

bool hasKnownGraphNodeKeyPrefix(std::string_view ref) {
    if (ref.empty() || isWindowsDrivePath(ref)) {
        return false;
    }
    static constexpr std::array<std::string_view, 8> kKnownPrefixes = {
        "doc:", "blob:", "path:", "tag:", "entity:", "nl_entity:", "topology:", "segment:"};
    for (const auto prefix : kKnownPrefixes) {
        if (ref.starts_with(prefix) && ref.size() > prefix.size()) {
            return true;
        }
    }
    return false;
}

bool isFallbackGraphNodeKeyCandidate(std::string_view ref) {
    if (ref.empty() || isWindowsDrivePath(ref)) {
        return false;
    }
    const auto colon = ref.find(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 >= ref.size()) {
        return false;
    }
    const auto prefix = ref.substr(0, colon);
    for (unsigned char ch : prefix) {
        if (ch == '/' || ch == '\\' || std::isspace(ch) != 0) {
            return false;
        }
    }
    return true;
}

GraphLinkRefKind classifyGraphLinkEndpoint(std::string_view ref) {
    if (hasKnownGraphNodeKeyPrefix(ref)) {
        return GraphLinkRefKind::KnownNodeKey;
    }
    if (yams::common::looksLikePartialHashArgument(ref)) {
        return GraphLinkRefKind::HashCandidate;
    }
    return GraphLinkRefKind::DocumentNameOrPath;
}

Result<std::string> normalizeGraphLinkRelation(std::string_view relation) {
    auto normalized = yams::metadata::normalizeRelationName(std::string(relation));
    if (normalized.empty()) {
        return invalid("Edge relation must not be empty");
    }
    return normalized;
}

Result<float> validateGraphLinkWeight(float weight) {
    if (!std::isfinite(weight) || weight < 0.0f) {
        return invalid("Edge weight must be a finite non-negative number");
    }
    return weight;
}

Result<std::string> buildGraphLinkPropertiesJson(std::string_view ns, std::string_view note,
                                                 const std::vector<std::string>& propPairs) {
    std::vector<std::pair<std::string, std::string>> pairs;
    pairs.reserve(propPairs.size());
    for (const auto& pair : propPairs) {
        const auto eq = pair.find('=');
        if (eq == std::string::npos || eq == 0) {
            return invalid("Invalid --prop '" + pair + "': expected key=value");
        }
        pairs.emplace_back(pair.substr(0, eq), pair.substr(eq + 1));
    }
    return buildGraphLinkPropertiesJsonFromPairs(ns, note, pairs);
}

Result<std::string> buildGraphLinkPropertiesJsonFromPairs(
    std::string_view ns, std::string_view note,
    const std::vector<std::pair<std::string, std::string>>& properties) {
    return validatePropertyPairs(ns, note, properties);
}

Result<std::string> effectiveGraphLinkNamespace(std::string_view ns,
                                                std::string_view propertiesJson) {
    if (!ns.empty()) {
        return std::string(ns);
    }
    if (propertiesJson.empty()) {
        return std::string{};
    }
    auto parsed = json::parse(propertiesJson, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return invalid("Edge properties are not a JSON object");
    }
    if (auto it = parsed.find("ns"); it != parsed.end()) {
        if (!it->is_string() || it->get_ref<const std::string&>().empty()) {
            return invalid("Edge property 'ns' must be a non-empty string");
        }
        return it->get<std::string>();
    }
    return std::string{};
}

std::vector<std::string> buildGraphDocumentNameCandidates(const std::string& name,
                                                          const std::filesystem::path& cwd) {
    std::vector<std::string> candidates;
    if (name.empty()) {
        return candidates;
    }

    try {
        const std::filesystem::path input(name);
        std::error_code ec;
        bool pathLike = false;
        std::filesystem::path resolved;
        if (input.is_absolute()) {
            pathLike = true;
            resolved = input;
        } else if (!cwd.empty()) {
            resolved = cwd / input;
            pathLike = input.has_parent_path() || std::filesystem::exists(resolved, ec);
        }
        if (pathLike) {
            // Same normalization ingestion applies to stored paths (lexical + symlinks resolved).
            auto stored = yams::metadata::computePathDerivedValues(
                              resolved.lexically_normal().generic_string())
                              .normalizedPath;
            if (!stored.empty()) {
                candidates.push_back(std::move(stored));
            }
        }
    } catch (const std::exception& e) {
        spdlog::trace("graph: path normalization failed for '{}': {}", name, e.what());
    }

    if (std::ranges::find(candidates, name) == candidates.end()) {
        candidates.push_back(name);
    }
    return candidates;
}

} // namespace yams::app::services
