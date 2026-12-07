#include <spdlog/spdlog.h>
#include <algorithm>
#include <cstdlib>
#include <iterator>
#include <stdexcept>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/versioning_util.h>

namespace yams::metadata {

namespace {

Result<void> appendRetentionCandidatesForDocs(IMetadataRepository& repo,
                                              const std::vector<DocumentInfo>& documents,
                                              std::size_t keepLatest,
                                              std::vector<VersionRetentionCandidate>& candidates) {
    if (documents.empty()) {
        return {};
    }

    std::vector<int64_t> ids;
    ids.reserve(documents.size());
    for (const auto& document : documents) {
        ids.push_back(document.id);
    }
    auto metadataResult = repo.getMetadataForDocuments(ids);
    if (!metadataResult) {
        return metadataResult.error();
    }

    std::unordered_map<std::string, std::vector<VersionRetentionCandidate>> series;
    std::unordered_set<int64_t> latestDocumentIds;
    for (const auto& document : documents) {
        const auto metadataIt = metadataResult.value().find(document.id);
        if (metadataIt == metadataResult.value().end()) {
            continue;
        }
        const auto seriesIt = metadataIt->second.find("series_key");
        if (seriesIt == metadataIt->second.end() || seriesIt->second.asString().empty()) {
            continue;
        }

        int64_t version = 0;
        if (const auto latestIt = metadataIt->second.find("is_latest");
            latestIt != metadataIt->second.end() && latestIt->second.asBoolean()) {
            latestDocumentIds.insert(document.id);
        }
        if (const auto versionIt = metadataIt->second.find("version");
            versionIt != metadataIt->second.end()) {
            try {
                version = versionIt->second.asInteger();
            } catch (const std::exception&) { // NOLINT(bugprone-empty-catch)
                // Sort malformed versions behind well-formed history. The latest
                // marker below still ensures the current document is protected.
            }
        }
        series[seriesIt->second.asString()].push_back(
            {document, version, seriesIt->second.asString()});
    }

    for (auto& entry : series) {
        auto& versions = entry.second;
        std::sort(versions.begin(), versions.end(),
                  [&latestDocumentIds](const auto& left, const auto& right) {
                      const bool leftLatest = latestDocumentIds.contains(left.document.id);
                      const bool rightLatest = latestDocumentIds.contains(right.document.id);
                      if (leftLatest != rightLatest) {
                          return leftLatest;
                      }
                      if (left.version != right.version) {
                          return left.version > right.version;
                      }
                      return left.document.indexedTime > right.document.indexedTime;
                  });
        if (versions.size() > keepLatest) {
            for (auto it = std::next(versions.begin(), static_cast<std::ptrdiff_t>(keepLatest));
                 it != versions.end(); ++it) {
                if (!latestDocumentIds.contains(it->document.id)) {
                    candidates.push_back(*it);
                }
            }
        }
    }
    return {};
}

} // namespace

Result<std::vector<VersionRetentionCandidate>>
selectVersionRetentionCandidates(IMetadataRepository& repo, const VersionRetentionPolicy& policy) {
    if (policy.keepLatest == 0) {
        return Error{ErrorCode::InvalidArgument, "keepLatest must be at least one"};
    }

    std::vector<VersionRetentionCandidate> candidates;
    if (policy.seriesKey) {
        DocumentQueryOptions options;
        options.metadataFilters.emplace_back("series_key", *policy.seriesKey);
        auto documentsResult = repo.queryDocuments(options);
        if (!documentsResult) {
            return documentsResult.error();
        }
        if (auto res = appendRetentionCandidatesForDocs(repo, documentsResult.value(),
                                                        policy.keepLatest, candidates);
            !res) {
            return res.error();
        }
        if (policy.maxCandidates > 0 && candidates.size() > policy.maxCandidates) {
            candidates.resize(policy.maxCandidates);
        }
        return candidates;
    }

    auto overCapSeries = repo.findOverCapVersionSeries(policy.keepLatest, policy.maxCandidates);
    if (!overCapSeries) {
        if (overCapSeries.error().code != ErrorCode::NotImplemented) {
            return overCapSeries.error();
        }
        auto documentsResult = repo.queryDocuments(DocumentQueryOptions{});
        if (!documentsResult) {
            return documentsResult.error();
        }
        if (auto res = appendRetentionCandidatesForDocs(repo, documentsResult.value(),
                                                        policy.keepLatest, candidates);
            !res) {
            return res.error();
        }
        if (policy.maxCandidates > 0 && candidates.size() > policy.maxCandidates) {
            candidates.resize(policy.maxCandidates);
        }
        return candidates;
    }

    if (overCapSeries.value().empty()) {
        return candidates;
    }

    std::unordered_set<int64_t> seenDocIds;
    if (policy.maxCandidates > 0) {
        // Bounded mode: hydrate one over-cap series at a time and stop as soon as we have
        // collected enough candidates so large backlogs never scan remaining series.
        candidates.reserve(policy.maxCandidates);
        for (const auto& seriesKey : overCapSeries.value()) {
            DocumentQueryOptions options;
            options.metadataFilters.emplace_back("series_key", seriesKey);
            auto seriesDocs = repo.queryDocuments(options);
            if (!seriesDocs) {
                return seriesDocs.error();
            }
            std::vector<DocumentInfo> uniqueDocs;
            uniqueDocs.reserve(seriesDocs.value().size());
            for (auto& doc : seriesDocs.value()) {
                if (seenDocIds.insert(doc.id).second) {
                    uniqueDocs.push_back(std::move(doc));
                }
            }
            if (auto res = appendRetentionCandidatesForDocs(repo, uniqueDocs, policy.keepLatest,
                                                            candidates);
                !res) {
                return res.error();
            }
            if (candidates.size() >= policy.maxCandidates) {
                candidates.resize(policy.maxCandidates);
                break;
            }
        }
        return candidates;
    }

    std::vector<DocumentInfo> documents;
    for (const auto& seriesKey : overCapSeries.value()) {
        DocumentQueryOptions options;
        options.metadataFilters.emplace_back("series_key", seriesKey);
        auto seriesDocs = repo.queryDocuments(options);
        if (!seriesDocs) {
            return seriesDocs.error();
        }
        for (auto& doc : seriesDocs.value()) {
            if (seenDocIds.insert(doc.id).second) {
                documents.push_back(std::move(doc));
            }
        }
    }

    if (auto res = appendRetentionCandidatesForDocs(repo, documents, policy.keepLatest, candidates);
        !res) {
        return res.error();
    }
    return candidates;
}

static std::string normalizeVersionLookupKey(const std::string& nameOrPath) {
    std::string normalized = nameOrPath;
    std::replace(normalized.begin(), normalized.end(), '\\', '/');
    while (normalized.size() > 2 && normalized[0] == '.' && normalized[1] == '/') {
        normalized.erase(0, 2);
    }
    return normalized;
}

Result<std::vector<DocumentVersionEntry>>
collectDocumentVersionHistory(IMetadataRepository& repo, const std::string& nameOrPath) {
    const std::string normalized = normalizeVersionLookupKey(nameOrPath);
    if (normalized.empty()) {
        return Error{ErrorCode::InvalidArgument, "Document path or name must not be empty"};
    }

    std::vector<DocumentInfo> docs;
    std::unordered_set<int64_t> seenIds;
    auto addDoc = [&](const DocumentInfo& doc) {
        if (seenIds.insert(doc.id).second) {
            docs.push_back(doc);
        }
    };
    auto addDocs = [&](const std::vector<DocumentInfo>& list) {
        for (const auto& doc : list) {
            addDoc(doc);
        }
    };

    bool anySucceeded = false;
    std::optional<Error> lastError;

    {
        DocumentQueryOptions opts;
        opts.exactPath = normalized;
        opts.currentPathsOnly = false;
        auto res = repo.queryDocuments(opts);
        if (res) {
            anySucceeded = true;
            addDocs(res.value());
        } else {
            lastError = res.error();
        }
    }

    {
        DocumentQueryOptions opts;
        opts.metadataFilters.emplace_back("series_key", normalized);
        opts.currentPathsOnly = false;
        auto res = repo.queryDocuments(opts);
        if (res) {
            anySucceeded = true;
            addDocs(res.value());
        } else if (!lastError) {
            lastError = res.error();
        }
    }

    if (normalized.find('/') == std::string::npos) {
        DocumentQueryOptions opts;
        opts.fileName = normalized;
        opts.currentPathsOnly = false;
        auto res = repo.queryDocuments(opts);
        if (res) {
            anySucceeded = true;
            addDocs(res.value());
        } else if (!lastError) {
            lastError = res.error();
        }
    }

    {
        auto exactRes = repo.findDocumentByExactPath(normalized);
        if (exactRes) {
            anySucceeded = true;
            if (exactRes.value().has_value()) {
                addDoc(exactRes.value().value());
            }
        } else if (!lastError) {
            lastError = exactRes.error();
        }
    }

    if (!anySucceeded && lastError) {
        return *lastError;
    }

    std::vector<DocumentVersionEntry> entries;
    if (docs.empty()) {
        return entries;
    }

    std::vector<int64_t> ids;
    ids.reserve(docs.size());
    for (const auto& doc : docs) {
        ids.push_back(doc.id);
    }

    auto metaRes = repo.getMetadataForDocuments(ids);
    if (!metaRes) {
        return metaRes.error();
    }
    const auto& metaByDoc = metaRes.value();

    entries.reserve(docs.size());
    for (auto& doc : docs) {
        int64_t version = 0;
        if (const auto docMetaIt = metaByDoc.find(doc.id); docMetaIt != metaByDoc.end()) {
            bool seriesMatches = true;
            if (const auto seriesIt = docMetaIt->second.find("series_key");
                seriesIt != docMetaIt->second.end()) {
                const auto seriesVal = seriesIt->second.asString();
                const bool bareNameSuffixMatch =
                    normalized.find('/') == std::string::npos &&
                    seriesVal.size() > normalized.size() &&
                    seriesVal[seriesVal.size() - normalized.size() - 1] == '/' &&
                    seriesVal.compare(seriesVal.size() - normalized.size(), normalized.size(),
                                      normalized) == 0;
                if (!seriesVal.empty() && seriesVal != normalized && !bareNameSuffixMatch) {
                    seriesMatches = false;
                }
            }
            if (seriesMatches) {
                if (const auto verIt = docMetaIt->second.find("version");
                    verIt != docMetaIt->second.end()) {
                    try {
                        const int64_t parsed = verIt->second.asInteger();
                        if (parsed > 0) {
                            version = parsed;
                        }
                    } catch (const std::exception&) { // NOLINT(bugprone-empty-catch)
                        // Ignore malformed version metadata; fall back to indexedTime/id order.
                    }
                }
            }
        }
        entries.push_back(DocumentVersionEntry{std::move(doc), version});
    }

    std::sort(entries.begin(), entries.end(),
              [](const DocumentVersionEntry& a, const DocumentVersionEntry& b) {
                  if (a.version != b.version) {
                      return a.version < b.version;
                  }
                  if (a.document.indexedTime != b.document.indexedTime) {
                      return a.document.indexedTime < b.document.indexedTime;
                  }
                  return a.document.id < b.document.id;
              });

    return entries;
}

Result<std::string> resolveDocumentVersionHash(IMetadataRepository& repo,
                                               const std::string& nameOrPath,
                                               int64_t requestedVersion) {
    if (requestedVersion < 1) {
        return Error{ErrorCode::InvalidArgument, "Version number must be a positive integer"};
    }

    auto historyRes = collectDocumentVersionHistory(repo, nameOrPath);
    if (!historyRes) {
        return historyRes.error();
    }

    const auto& entries = historyRes.value();
    if (entries.empty()) {
        return Error{ErrorCode::NotFound, "Document not found with name: " + nameOrPath};
    }

    bool anyExplicitVersion = false;
    const DocumentVersionEntry* matched = nullptr;
    for (const auto& entry : entries) {
        if (entry.version > 0) {
            anyExplicitVersion = true;
            if (entry.version == requestedVersion) {
                matched = &entry;
            }
        }
    }

    if (matched != nullptr) {
        return matched->document.sha256Hash;
    }

    if (!anyExplicitVersion) {
        const auto idx = static_cast<std::size_t>(requestedVersion - 1);
        if (idx < entries.size()) {
            return entries[idx].document.sha256Hash;
        }
    }

    return Error{ErrorCode::NotFound,
                 "Version " + std::to_string(requestedVersion) + " not found for '" + nameOrPath +
                     "' (" + std::to_string(entries.size()) + " version(s) available)"};
}

static bool versioningEnabled() {
    if (const char* env = std::getenv("YAMS_ENABLE_VERSIONING")) { // NOLINT(concurrency-mt-unsafe)
        std::string_view v(env);
        return !(v == "0" || v == "false" || v == "FALSE");
    }
    return true;
}

static void applyVersioningMetadataWrites(
    MetadataRepository& repo,
    const std::vector<std::tuple<int64_t, std::string, MetadataValue>>& entries) {
    if (entries.empty()) {
        return;
    }

    if (entries.size() > 1) {
        auto batchResult = repo.setMetadataBatch(entries);
        if (batchResult) {
            return;
        }
        spdlog::debug("Versioning: metadata batch failed: {}; falling back to per-entry writes",
                      batchResult.error().message);
    }

    for (const auto& [documentId, key, value] : entries) {
        auto setResult = repo.setMetadata(documentId, key, value);
        if (!setResult) {
            spdlog::debug("Versioning: failed to set metadata doc={} key='{}': {}", documentId, key,
                          setResult.error().message);
        }
    }
}

int64_t applyPathSeriesVersioning(MetadataRepository& repo, const std::string& filePath,
                                  int64_t newDocumentId, std::optional<DocumentInfo> prevLatestHint,
                                  bool insertVersionEdge) {
    if (!versioningEnabled()) {
        return 0;
    }

    try {
        const auto seriesKey = filePath;

        // Collect all prior candidates via exact path + series_key metadata (avoiding SQL LIKE
        // wildcard bugs for paths containing '%' or '_').
        std::vector<DocumentInfo> priorDocs;
        std::unordered_set<int64_t> seenPriorIds;
        auto addPriorDoc = [&](const DocumentInfo& doc) {
            if (doc.id == newDocumentId) {
                return;
            }
            if (seenPriorIds.insert(doc.id).second) {
                priorDocs.push_back(doc);
            }
        };

        if (prevLatestHint.has_value()) {
            if (prevLatestHint->id == newDocumentId) {
                prevLatestHint.reset();
            } else {
                addPriorDoc(*prevLatestHint);
            }
        }

        {
            DocumentQueryOptions exactOpts;
            exactOpts.exactPath = seriesKey;
            auto exactRes = repo.queryDocuments(exactOpts);
            if (!exactRes) {
                spdlog::warn("Versioning: exactPath query failed for '{}': {}", filePath,
                             exactRes.error().message);
                return 0;
            }
            for (const auto& doc : exactRes.value()) {
                addPriorDoc(doc);
            }
        }

        {
            DocumentQueryOptions seriesOpts;
            seriesOpts.metadataFilters.emplace_back("series_key", seriesKey);
            auto seriesRes = repo.queryDocuments(seriesOpts);
            if (!seriesRes) {
                spdlog::warn("Versioning: series_key query failed for '{}': {}", filePath,
                             seriesRes.error().message);
                return 0;
            }
            for (const auto& doc : seriesRes.value()) {
                addPriorDoc(doc);
            }
        }

        std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>> metaByDoc;
        if (!priorDocs.empty()) {
            std::vector<int64_t> priorIds;
            priorIds.reserve(priorDocs.size());
            for (const auto& doc : priorDocs) {
                priorIds.push_back(doc.id);
            }
            auto metaRes = repo.getMetadataForDocuments(priorIds);
            if (!metaRes) {
                spdlog::warn("Versioning: getMetadataForDocuments failed for '{}': {}", filePath,
                             metaRes.error().message);
                return 0;
            }
            metaByDoc = std::move(metaRes).value();
        }

        int64_t maxVersion = 0;
        std::optional<DocumentInfo> selectedPrevLatest;
        int64_t selectedLatestVersion = -1;
        std::optional<DocumentInfo> highestVersionDoc;
        int64_t highestVersion = -1;
        std::unordered_set<int64_t> staleLatestSet;
        std::vector<int64_t> staleLatestIds;

        auto markStaleLatest = [&](int64_t docId) {
            if (docId != newDocumentId && staleLatestSet.insert(docId).second) {
                staleLatestIds.push_back(docId);
            }
        };

        for (const auto& doc : priorDocs) {
            spdlog::trace("Versioning: existing candidate id={} path={}", doc.id, doc.filePath);

            int64_t docVersion = 0;
            bool docIsLatest = false;
            if (const auto metaIt = metaByDoc.find(doc.id); metaIt != metaByDoc.end()) {
                if (const auto verIt = metaIt->second.find("version");
                    verIt != metaIt->second.end()) {
                    try {
                        docVersion = verIt->second.asInteger();
                    } catch (const std::exception& ex) {
                        spdlog::debug(
                            "Versioning: ignoring invalid prior version metadata for doc {}: {}",
                            doc.id, ex.what());
                    } catch (...) {
                        spdlog::debug(
                            "Versioning: ignoring invalid prior version metadata for doc {}",
                            doc.id);
                    }
                }
                if (const auto latestIt = metaIt->second.find("is_latest");
                    latestIt != metaIt->second.end() &&
                    (latestIt->second.asBoolean() || latestIt->second.asString() == "true")) {
                    docIsLatest = true;
                }
            }

            if (docVersion > maxVersion) {
                maxVersion = docVersion;
            }
            if (!highestVersionDoc.has_value() || docVersion > highestVersion) {
                highestVersion = docVersion;
                highestVersionDoc = doc;
            }
            if (docIsLatest) {
                markStaleLatest(doc.id);
                if (!selectedPrevLatest.has_value() || docVersion > selectedLatestVersion) {
                    selectedLatestVersion = docVersion;
                    selectedPrevLatest = doc;
                }
            }
        }

        if (!selectedPrevLatest.has_value()) {
            if (prevLatestHint.has_value()) {
                selectedPrevLatest = prevLatestHint;
            } else if (highestVersionDoc.has_value()) {
                selectedPrevLatest = highestVersionDoc;
            }
        }
        if (selectedPrevLatest.has_value()) {
            markStaleLatest(selectedPrevLatest->id);
        }

        if (auto headRevRes = repo.getPathHeadRevision(seriesKey);
            headRevRes && headRevRes.value().has_value()) {
            maxVersion = std::max(maxVersion, *headRevRes.value());
        }

        int64_t newVersion = maxVersion > 0 ? (maxVersion + 1) : 1;
        if (selectedPrevLatest.has_value()) {
            newVersion = (maxVersion > 0 ? maxVersion : 1) + 1;
        }

        std::vector<std::tuple<int64_t, std::string, MetadataValue>> metadataEntries;
        metadataEntries.reserve(staleLatestIds.size() + 3U);
        for (const int64_t staleId : staleLatestIds) {
            metadataEntries.emplace_back(staleId, "is_latest", MetadataValue(false));
        }

        if (insertVersionEdge && selectedPrevLatest.has_value() &&
            selectedPrevLatest->id != newDocumentId) {
            DocumentRelationship rel;
            rel.parentId = selectedPrevLatest->id;
            rel.childId = newDocumentId;
            rel.relationshipType = RelationshipType::VersionOf;
            rel.createdTime =
                std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
            (void)repo.insertRelationship(rel);
        }

        metadataEntries.emplace_back(newDocumentId, "version", MetadataValue(newVersion));
        metadataEntries.emplace_back(newDocumentId, "is_latest", MetadataValue(true));
        metadataEntries.emplace_back(newDocumentId, "series_key", MetadataValue(seriesKey));
        applyVersioningMetadataWrites(repo, metadataEntries);

        spdlog::debug("Versioning: path='{}' new_id={} version={} prev_latest={} cleared_stale={}",
                      seriesKey, newDocumentId, newVersion,
                      selectedPrevLatest.has_value() ? selectedPrevLatest->id : 0,
                      staleLatestIds.size());

        return newVersion;
    } catch (const std::exception& ex) {
        spdlog::warn("Versioning: exception while updating lineage for '{}': {}", filePath,
                     ex.what());
        return 0;
    }
}

} // namespace yams::metadata
