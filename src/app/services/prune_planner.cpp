#include <yams/api/content_store.h>
#include <yams/app/services/prune_planner.h>
#include <yams/core/magic_numbers.hpp>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <limits>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>

namespace yams::app::services {

namespace {

constexpr std::size_t kPruneSignatureBytes = 4096;

// Extensions compare without a leading dot and without case: metadata stores ".LOG" or ".log",
// while users pass "log", ".log" or "LOG".
std::string normalizeExtension(std::string_view ext) {
    if (ext.starts_with('.')) {
        ext.remove_prefix(1);
    }
    std::string out;
    out.reserve(ext.size());
    for (const char c : ext) {
        out.push_back((c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c);
    }
    return out;
}

template <typename MatchPred>
magic::PruneCategory classifyPruneCandidate(const metadata::DocumentInfo& doc,
                                            const std::shared_ptr<api::IContentStore>& contentStore,
                                            bool allowSignatureProbe,
                                            const MatchPred& matchesCategory) {
    auto category = magic::getPruneCategory(doc.filePath, doc.fileExtension, doc.mimeType);
    // For extensionless files, a definitive signature is more specific than a generic path rule
    // such as a parent build directory.
    const bool needsSignature =
        doc.fileExtension.empty() || std::filesystem::path(doc.filePath).extension().empty();
    if (!needsSignature) {
        return category;
    }

    // Skip blob reads when metadata already carries a specific MIME type (anything other than
    // empty or generic application/octet-stream).
    const bool hasSpecificMime =
        !doc.mimeType.empty() && doc.mimeType != "application/octet-stream";
    if (hasSpecificMime) {
        const auto mimeCategory = magic::getPruneCategory({}, {}, doc.mimeType);
        return mimeCategory != magic::PruneCategory::None ? mimeCategory : category;
    }

    // Only probe magic bytes if the signature result can change whether this document matches:
    // either requested categories can match a signature-derived category (BuildExecutable or
    // BuildObject), or the path-derived category already matches and a binary signature would
    // override and exclude it (e.g., an ELF binary under .cache/ when pruning --category cache).
    const bool mayChangeMatch = allowSignatureProbe || matchesCategory(category);
    if (!mayChangeMatch || !contentStore || doc.sha256Hash.empty()) {
        return category;
    }

    auto bytes = contentStore->retrieveBytesPrefix(doc.sha256Hash, kPruneSignatureBytes);
    if (!bytes || bytes.value().empty()) {
        return category;
    }
    const auto* data = reinterpret_cast<const uint8_t*>(bytes.value().data());
    const auto detectedMime =
        magic::detect_mime_type(std::span<const uint8_t>(data, bytes.value().size()));
    const auto signatureCategory = magic::getPruneCategory({}, {}, detectedMime);
    return signatureCategory != magic::PruneCategory::None ? signatureCategory : category;
}

std::vector<PruneCandidate>
buildPruneCandidates(std::span<const metadata::DocumentInfo> docs, const PruneConfig& config,
                     std::chrono::system_clock::time_point now,
                     const std::unordered_set<std::string>& normalizedExtensions,
                     const std::shared_ptr<api::IContentStore>& contentStore) {
    std::vector<PruneCandidate> candidates;

    auto matchesCategory = [&](magic::PruneCategory category) -> bool {
        if (config.categories.empty())
            return true;
        return std::ranges::any_of(config.categories, [category](const auto& cat) {
            return magic::matchesPruneGroup(category, cat);
        });
    };

    // Signature sniffing via magic::detect_mime_type -> magic::getPruneCategory({}, {}, mime) can
    // only yield BuildExecutable or BuildObject. Skip content reads when neither is requested.
    const bool allowSignatureProbe = config.categories.empty() ||
                                     matchesCategory(magic::PruneCategory::BuildExecutable) ||
                                     matchesCategory(magic::PruneCategory::BuildObject);

    auto meetsAgeCriteria = [&](const metadata::DocumentInfo& doc) -> bool {
        if (config.minAge.count() == 0)
            return true;
        auto fileAge = std::chrono::duration_cast<std::chrono::seconds>(now - doc.modifiedTime);
        return fileAge >= config.minAge;
    };

    auto meetsSizeCriteria = [&](const metadata::DocumentInfo& doc) -> bool {
        return doc.fileSize >= config.minSize && doc.fileSize <= config.maxSize;
    };

    auto meetsExtensionCriteria = [&](const metadata::DocumentInfo& doc) -> bool {
        if (normalizedExtensions.empty())
            return true;
        return normalizedExtensions.contains(normalizeExtension(doc.fileExtension));
    };

    for (const auto& doc : docs) {
        if (!meetsAgeCriteria(doc))
            continue;
        if (!meetsSizeCriteria(doc))
            continue;
        if (!meetsExtensionCriteria(doc))
            continue;
        const auto category =
            classifyPruneCandidate(doc, contentStore, allowSignatureProbe, matchesCategory);
        if (!matchesCategory(category))
            continue;

        PruneCandidate candidate;
        candidate.hash = doc.sha256Hash;
        candidate.path = doc.filePath;
        candidate.fileSize = doc.fileSize;
        candidate.modifiedTime = doc.modifiedTime;
        candidate.category = magic::getPruneCategoryName(category);

        candidates.push_back(std::move(candidate));
    }

    return candidates;
}

} // namespace

Result<std::vector<PruneCandidate>>
queryPruneCandidates(metadata::MetadataRepository& repo, const PruneConfig& config,
                     const std::shared_ptr<api::IContentStore>& contentStore) {
    const auto now = std::chrono::system_clock::now();

    std::unordered_set<std::string> normalizedExtensions;
    metadata::DocumentQueryOptions queryOptions;
    if (repo.supportsDocumentPaths()) {
        queryOptions.usePathLocations = true;
        queryOptions.currentPathsOnly = true;
    }

    if (config.minAge.count() > 0) {
        const auto cutoff = std::chrono::floor<std::chrono::seconds>(now - config.minAge);
        queryOptions.modifiedBefore = cutoff.time_since_epoch().count();
    }
    if (config.minSize > 0) {
        queryOptions.minFileSize = config.minSize;
    }
    if (config.maxSize < std::numeric_limits<int64_t>::max()) {
        queryOptions.maxFileSize = config.maxSize;
    }
    if (!config.extensions.empty()) {
        queryOptions.extensionsCaseInsensitive = true;
        normalizedExtensions.reserve(config.extensions.size());
        queryOptions.extensions.reserve(config.extensions.size() * 2);
        for (const auto& ext : config.extensions) {
            auto norm = normalizeExtension(ext);
            if (normalizedExtensions.insert(norm).second) {
                queryOptions.extensions.push_back(norm);
                if (!norm.empty()) {
                    queryOptions.extensions.push_back("." + norm);
                }
            }
        }
    }

    auto docsResult = repo.queryDocuments(queryOptions);
    if (!docsResult) {
        return Error{docsResult.error().code,
                     "Failed to query documents for prune: " + docsResult.error().message};
    }

    auto& allDocs = docsResult.value();
    spdlog::debug("Prune query: scanning {} documents", allDocs.size());

    auto candidates =
        buildPruneCandidates(allDocs, config, now, normalizedExtensions, contentStore);

    spdlog::info("Prune query: found {} candidates", candidates.size());
    return candidates;
}

} // namespace yams::app::services
