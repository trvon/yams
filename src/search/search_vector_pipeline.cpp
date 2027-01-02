#include "search_vector_pipeline_internal.h"

#include <spdlog/spdlog.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_tracing.h>
#include <yams/vector/vector_database.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <type_traits>
#include <unordered_map>

namespace yams::search::detail {

void mergeVectorSearchDiagnostics(vector::VectorSearchDiagnostics& total,
                                  const vector::VectorSearchDiagnostics& sample) {
    const bool first = total.accumulatedSamples == 0;
    const auto add = [](auto& target, auto value) {
        const auto maximum = std::numeric_limits<std::remove_reference_t<decltype(target)>>::max();
        target = value > maximum - target ? maximum : target + value;
    };
    add(total.accumulatedSamples, std::max<size_t>(1, sample.accumulatedSamples));
    add(total.documentRefillAttempts, sample.documentRefillAttempts);
    total.usedAnn |= sample.usedAnn;
    total.usedExactScan |= sample.usedExactScan;
    total.usedCandidateIndexCache |= sample.usedCandidateIndexCache;
    total.collectVisitedDocumentHashes |= sample.collectVisitedDocumentHashes;
    total.visitedDocumentHashes.insert(sample.visitedDocumentHashes.begin(),
                                       sample.visitedDocumentHashes.end());
    total.rowsVisitedObserved = sample.rowsVisitedObserved && (first || total.rowsVisitedObserved);
    total.exactDistanceEvaluationsObserved = sample.exactDistanceEvaluationsObserved &&
                                             (first || total.exactDistanceEvaluationsObserved);
    total.annCandidateBudgetObserved =
        sample.annCandidateBudgetObserved && (first || total.annCandidateBudgetObserved);
    add(total.rowsVisited, sample.rowsVisited);
    add(total.exactDistanceEvaluations, sample.exactDistanceEvaluations);
    add(total.annCandidateBudget, sample.annCandidateBudget);
    add(total.candidateLookupCount, sample.candidateLookupCount);
    total.candidateIndexPayloadBytes =
        std::max(total.candidateIndexPayloadBytes, sample.candidateIndexPayloadBytes);
    add(total.materializedRows, sample.materializedRows);
    add(total.returnedRows, sample.returnedRows);
    add(total.candidateLookupNanoseconds, sample.candidateLookupNanoseconds);
    add(total.candidateProjectionNanoseconds, sample.candidateProjectionNanoseconds);
    add(total.pqLutNanoseconds, sample.pqLutNanoseconds);
    add(total.adcScoringNanoseconds, sample.adcScoringNanoseconds);
    add(total.topKSelectionNanoseconds, sample.topKSelectionNanoseconds);
    add(total.resultMaterializationNanoseconds, sample.resultMaterializationNanoseconds);
    add(total.exactRerankNanoseconds, sample.exactRerankNanoseconds);
}

TopologyProofObligationStatus
evaluateTopologyRouteWork(const vector::VectorSearchDiagnostics& diagnostics,
                          const SearchEngineConfig::TopologyRouteWorkBudget& budget) noexcept {
    using Status = TopologyProofObligationStatus;
    const bool budgetDeclared = budget.maxRowsVisited > 0 &&
                                budget.maxExactDistanceEvaluations > 0 &&
                                budget.maxAnnCandidates > 0;
    const bool workObserved = diagnostics.rowsVisitedObserved &&
                              diagnostics.exactDistanceEvaluationsObserved &&
                              diagnostics.annCandidateBudgetObserved;
    if (!budgetDeclared || !workObserved) {
        return Status::Unavailable;
    }
    if (diagnostics.rowsVisited > budget.maxRowsVisited ||
        diagnostics.exactDistanceEvaluations > budget.maxExactDistanceEvaluations ||
        diagnostics.annCandidateBudget > budget.maxAnnCandidates) {
        return Status::Violated;
    }
    return Status::Satisfied;
}

TopologyRouteWorkObservation
observeTopologyRouteWork(const vector::VectorSearchDiagnostics& diagnostics) noexcept {
    return TopologyRouteWorkObservation{
        .observed = diagnostics.rowsVisitedObserved &&
                    diagnostics.exactDistanceEvaluationsObserved &&
                    diagnostics.annCandidateBudgetObserved,
        .rowsVisited = diagnostics.rowsVisited,
        .exactDistanceEvaluations = diagnostics.exactDistanceEvaluations,
        .annCandidateBudget = diagnostics.annCandidateBudget,
    };
}

std::vector<std::size_t>
allocateBalancedRouteQuotas(const std::vector<std::unordered_set<std::string>>& routeGroups,
                            std::size_t limit) {
    std::vector<std::size_t> quotas(routeGroups.size(), 0);
    std::size_t remaining = limit;
    while (remaining > 0) {
        bool allocated = false;
        for (std::size_t route = 0; route < routeGroups.size() && remaining > 0; ++route) {
            if (quotas[route] >= routeGroups[route].size()) {
                continue;
            }
            ++quotas[route];
            --remaining;
            allocated = true;
        }
        if (!allocated) {
            break;
        }
    }
    return quotas;
}

namespace {

std::string truncateSearchSnippet(const std::string& content, size_t maxLen) {
    if (content.empty()) {
        return {};
    }
    if (content.size() <= maxLen) {
        return content;
    }
    std::string out = content.substr(0, maxLen);
    out.append("...");
    return out;
}

size_t vectorRawCandidateLimit(const SearchEngineConfig& config, size_t limit,
                               bool /*narrowedSearch*/) noexcept {
    if (limit == 0) {
        return limit;
    }

    using Agg = SearchEngineConfig::ChunkAggregation;
    if (config.chunkAggregation == Agg::MAX) {
        return limit;
    }

    const size_t multiplier = std::max<size_t>(2, config.chunkAggregationTopK);
    if (limit > std::numeric_limits<size_t>::max() / multiplier) {
        return std::numeric_limits<size_t>::max();
    }
    return limit * multiplier;
}

template <typename RecordRange>
std::optional<std::unordered_map<std::string, std::string>>
batchLoadDocumentPaths(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                       const RecordRange& records) {
    if (!metadataRepo) {
        return std::nullopt;
    }

    std::vector<std::string> hashes;
    hashes.reserve(records.size());
    for (const auto& record : records) {
        if (!record.document_hash.empty()) {
            hashes.push_back(record.document_hash);
        }
    }
    if (hashes.empty()) {
        return std::unordered_map<std::string, std::string>{};
    }

    auto docMapResult = metadataRepo->batchGetDocumentsByHash(hashes);
    if (!docMapResult) {
        return std::nullopt;
    }

    std::unordered_map<std::string, std::string> hashToPath;
    hashToPath.reserve(docMapResult.value().size());
    for (const auto& [hash, docInfo] : docMapResult.value()) {
        hashToPath.emplace(hash, docInfo.filePath);
    }
    return hashToPath;
}

std::vector<vector::VectorRecord>
aggregateChunkVectorScores(std::vector<vector::VectorRecord> vectorRecords,
                           const SearchEngineConfig& config, size_t limit) {
    using Agg = SearchEngineConfig::ChunkAggregation;
    const auto aggStrategy = config.chunkAggregation;

    struct DocAgg {
        size_t bestIdx{0};
        std::vector<float> scores;
    };
    std::unordered_map<std::string_view, DocAgg> aggByHash;
    aggByHash.reserve(vectorRecords.size());

    for (size_t i = 0; i < vectorRecords.size(); ++i) {
        const auto& vr = vectorRecords[i];
        if (vr.document_hash.empty() || !std::isfinite(vr.relevance_score)) {
            continue;
        }
        const std::string_view docHash{vr.document_hash};
        auto [it, inserted] = aggByHash.try_emplace(docHash, DocAgg{i, {}});
        if (!inserted && vr.relevance_score > vectorRecords[it->second.bestIdx].relevance_score) {
            it->second.bestIdx = i;
        }
        if (aggStrategy != Agg::MAX) {
            it->second.scores.push_back(vr.relevance_score);
        }
    }

    std::vector<vector::VectorRecord> deduped;
    deduped.reserve(aggByHash.size());

    // Single pass without further map lookups: moving vectorRecords[bestIdx] invalidates
    // string_view keys, so only map values are accessed here.
    for (auto& [hash, agg] : aggByHash) {
        (void)hash;
        auto& record = vectorRecords[agg.bestIdx];
        if (aggStrategy != Agg::MAX) {
            auto& scores = agg.scores;
            if (aggStrategy == Agg::SUM) {
                double sum = 0.0;
                for (float s : scores) {
                    sum += s;
                }
                record.relevance_score = static_cast<float>(std::min(sum, 1.0));
            } else if (aggStrategy == Agg::TOP_K_AVG || aggStrategy == Agg::WEIGHTED_TOP_K_AVG) {
                const size_t configuredTopK = std::max<size_t>(1, config.chunkAggregationTopK);
                const size_t k = std::min(scores.size(), configuredTopK);
                if (scores.size() > k) {
                    std::partial_sort(scores.begin(),
                                      scores.begin() + static_cast<std::ptrdiff_t>(k), scores.end(),
                                      std::greater<>());
                } else {
                    std::sort(scores.begin(), scores.end(), std::greater<>());
                }
                double sum = 0.0;
                if (aggStrategy == Agg::TOP_K_AVG) {
                    for (size_t i = 0; i < k; ++i) {
                        sum += scores[i];
                    }
                    record.relevance_score =
                        k > 0 ? static_cast<float>(sum / static_cast<double>(k)) : scores.front();
                } else {
                    const double decay = std::clamp(
                        static_cast<double>(config.chunkAggregationWeightDecay), 0.0, 1.0);
                    double weightedSum = 0.0;
                    double weightTotal = 0.0;
                    double weight = 1.0;
                    for (size_t i = 0; i < k; ++i) {
                        weightedSum += scores[i] * weight;
                        weightTotal += weight;
                        weight *= decay;
                    }
                    record.relevance_score = static_cast<float>(
                        weightTotal > 0.0 ? (weightedSum / weightTotal) : scores.front());
                }
            }
        }
        deduped.push_back(std::move(record));
    }

    auto vecCmp = [](const auto& a, const auto& b) {
        if (a.relevance_score != b.relevance_score) {
            return a.relevance_score > b.relevance_score;
        }
        if (a.document_hash != b.document_hash) {
            return a.document_hash < b.document_hash;
        }
        return a.chunk_id < b.chunk_id;
    };
    if (deduped.size() > limit) {
        std::partial_sort(deduped.begin(), deduped.begin() + static_cast<std::ptrdiff_t>(limit),
                          deduped.end(), vecCmp);
        deduped.resize(limit);
    } else {
        std::sort(deduped.begin(), deduped.end(), vecCmp);
    }
    return deduped;
}

std::vector<vector::EntityVectorRecord>
dedupeEntityVectorRecords(std::vector<vector::EntityVectorRecord> entityRecords, size_t limit) {
    if (entityRecords.empty()) {
        return entityRecords;
    }

    // Store indices into entityRecords so string_view keys stay valid throughout the loop.
    std::unordered_map<std::string_view, size_t> bestIdxByHash;
    bestIdxByHash.reserve(entityRecords.size());

    for (size_t i = 0; i < entityRecords.size(); ++i) {
        const auto& er = entityRecords[i];
        if (er.document_hash.empty() || !std::isfinite(er.relevance_score)) {
            continue;
        }
        auto [it, inserted] = bestIdxByHash.emplace(er.document_hash, i);
        if (!inserted && er.relevance_score > entityRecords[it->second].relevance_score) {
            it->second = i;
        }
    }

    std::vector<vector::EntityVectorRecord> deduped;
    deduped.reserve(bestIdxByHash.size());
    for (const auto& [_, bestIdx] : bestIdxByHash) {
        deduped.push_back(std::move(entityRecords[bestIdx]));
    }

    auto entityCmp = [](const auto& a, const auto& b) {
        if (a.relevance_score != b.relevance_score) {
            return a.relevance_score > b.relevance_score;
        }
        return a.node_key < b.node_key;
    };
    if (deduped.size() > limit) {
        std::partial_sort(deduped.begin(), deduped.begin() + static_cast<std::ptrdiff_t>(limit),
                          deduped.end(), entityCmp);
        deduped.resize(limit);
    } else {
        std::sort(deduped.begin(), deduped.end(), entityCmp);
    }
    return deduped;
}

Result<std::vector<ComponentResult>>
queryVectorIndexImpl(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                     const std::shared_ptr<vector::VectorDatabase>& vectorDb,
                     const std::vector<float>& embedding, const SearchEngineConfig& config,
                     size_t limit, const std::unordered_set<std::string>* candidates,
                     vector::CandidateFilterMode candidateFilterMode,
                     vector::VectorSearchDiagnostics* diagnostics) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!vectorDb || limit == 0) {
        return results;
    }

    try {
        vector::VectorSearchParams params;
        params.k = vectorRawCandidateLimit(config, limit, candidates != nullptr);
        params.search_snippet_only = true;
        params.deduplicate_by_document =
            (candidates == nullptr &&
             candidateFilterMode == vector::CandidateFilterMode::BackendDefault &&
             config.chunkAggregation == SearchEngineConfig::ChunkAggregation::MAX);
        params.similarity_threshold =
            candidateFilterMode == vector::CandidateFilterMode::ExactDocumentComplete
                ? -1.0F
                : config.similarityThreshold;
        if (candidates != nullptr) {
            params.candidate_hashes = *candidates;
            params.candidate_filter_mode = candidateFilterMode;
            // DocumentTopK's backend selection is MAX. Averaging needs all matching
            // chunk scores before document truncation; the PQ path already exact-scores
            // every allowed row in this mode, so bypass its redundant ADC selection.
            if (candidateFilterMode == vector::CandidateFilterMode::DocumentTopK &&
                config.chunkAggregation != SearchEngineConfig::ChunkAggregation::MAX) {
                params.candidate_filter_mode = vector::CandidateFilterMode::ExactDocumentComplete;
                params.similarity_threshold = -1.0F;
            }
        }

        const auto search = [&]() {
            vector::VectorSearchDiagnostics sample;
            sample.collectVisitedDocumentHashes =
                diagnostics && diagnostics->collectVisitedDocumentHashes;
            params.diagnostics = diagnostics ? &sample : nullptr;
            auto records = vectorDb->search(embedding, params);
            if (diagnostics) {
                mergeVectorSearchDiagnostics(*diagnostics, sample);
            }
            params.diagnostics = nullptr; // `sample` ends with this call
            return records;
        };
        auto vectorRecords = search();
        const auto rawCount = vectorRecords.size();
        if (!vectorRecords.empty()) {
            vectorRecords = aggregateChunkVectorScores(std::move(vectorRecords), config, limit);
        }
        // One bounded refill, only when chunk crowding filled the raw request. Keep
        // exact controls and explicit document-complete modes unchanged. This improves
        // document fill; it does not claim exhaustive document ranking.
        if (candidateFilterMode == vector::CandidateFilterMode::BackendDefault &&
            rawCount == params.k && vectorRecords.size() < limit &&
            rawCount > vectorRecords.size()) {
            const size_t available = vectorDb->getVectorCount();
            const size_t larger = params.k > std::numeric_limits<size_t>::max() / 2
                                      ? std::numeric_limits<size_t>::max()
                                      : params.k * 2;
            if (const auto next = std::min(available, larger); next > params.k) {
                params.k = next;
                auto expanded = aggregateChunkVectorScores(search(), config, limit);
                if (expanded.size() >= vectorRecords.size()) {
                    vectorRecords = std::move(expanded);
                }
                if (diagnostics) {
                    ++diagnostics->documentRefillAttempts;
                }
            }
        }
        if (vectorRecords.empty()) {
            return results;
        }

        const auto hashToPath = batchLoadDocumentPaths(metadataRepo, vectorRecords);

        for (const auto& vr : vectorRecords) {
            std::string filePath;
            if (hashToPath.has_value()) {
                auto it = hashToPath->find(vr.document_hash);
                if (it == hashToPath->end()) {
                    // Skip orphaned/deleted documents no longer present in metadata.
                    continue;
                }
                filePath = it->second;
            }

            ComponentResult result;
            result.documentHash = vr.document_hash;
            result.score = vr.relevance_score;
            result.source = ComponentResult::Source::Vector;
            result.rank = results.size();
            result.filePath = std::move(filePath);
            if (!vr.content.empty()) {
                result.snippet = truncateSearchSnippet(vr.content, 200);
            }

            results.push_back(std::move(result));
        }

        if (candidates != nullptr) {
            spdlog::debug("Vector search (narrowed to {} candidates) returned {} results",
                          candidates->size(), results.size());
        } else {
            spdlog::debug("queryVectorIndex: {} results (limit={}, threshold={})", results.size(),
                          limit, config.similarityThreshold);
        }
    } catch (const std::exception& e) {
        spdlog::warn("Vector search exception: {}", e.what());
        return results;
    }

    return results;
}

} // namespace

Result<std::vector<std::pair<std::string, std::int64_t>>> resolveMetadataDocumentIdsByHash(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    std::span<const std::string> documentHashes) {
    if (!metadataRepo) {
        return Error{ErrorCode::NotInitialized,
                     "metadata repository is required to resolve document hashes"};
    }

    std::vector<std::string> hashes;
    hashes.reserve(documentHashes.size());
    std::unordered_set<std::string> seen;
    seen.reserve(documentHashes.size());
    for (const auto& hash : documentHashes) {
        if (!hash.empty() && seen.insert(hash).second) {
            hashes.push_back(hash);
        }
    }
    if (hashes.empty()) {
        return std::vector<std::pair<std::string, std::int64_t>>{};
    }

    auto documents = metadataRepo->batchGetDocumentsByHash(hashes);
    if (!documents) {
        return Error{documents.error().code, documents.error().message};
    }

    std::vector<std::pair<std::string, std::int64_t>> resolved;
    resolved.reserve(documents.value().size());
    for (const auto& hash : hashes) {
        const auto it = documents.value().find(hash);
        if (it != documents.value().end()) {
            resolved.emplace_back(hash, it->second.id);
        }
    }
    return resolved;
}

AuxiliaryVectorMergeResult
mergeAuxiliaryVectorCandidates(std::vector<ComponentResult> components,
                               std::vector<AuxiliaryVectorCandidateBatch> subPhraseCandidates,
                               std::vector<AuxiliaryVectorCandidateBatch> graphTermCandidates,
                               const SearchEngineConfig& config) {
    AuxiliaryVectorMergeResult out;
    std::vector<ComponentResult> vectorResults;
    std::vector<ComponentResult> graphVectorResults;
    vectorResults.reserve(config.vectorMaxResults * 2);
    graphVectorResults.reserve(config.vectorMaxResults * 2);
    out.components.reserve(components.size());

    std::unordered_map<std::string, std::size_t> bestVectorByHash;
    std::unordered_map<std::string, std::size_t> bestGraphVectorByHash;
    std::unordered_set<std::string> corroboratedHashes;
    std::unordered_set<std::string> textAnchoredHashes;
    std::unordered_set<std::string> baselineTextAnchoredHashes;
    bestVectorByHash.reserve(config.vectorMaxResults * 2);
    bestGraphVectorByHash.reserve(config.vectorMaxResults * 2);
    corroboratedHashes.reserve(components.size() * 2);
    textAnchoredHashes.reserve(components.size() * 2);
    baselineTextAnchoredHashes.reserve(components.size() * 2);

    for (auto& candidate : components) {
        if (candidate.source == ComponentResult::Source::Vector ||
            candidate.source == ComponentResult::Source::EntityVector) {
            if (candidate.documentHash.empty()) {
                continue;
            }
            ++out.stats.baseVectorCount;
            corroboratedHashes.insert(candidate.documentHash);
            const auto [it, inserted] =
                bestVectorByHash.emplace(candidate.documentHash, vectorResults.size());
            if (inserted) {
                vectorResults.push_back(std::move(candidate));
            } else if (candidate.score > vectorResults[it->second].score) {
                vectorResults[it->second] = std::move(candidate);
            }
            continue;
        }
        if (candidate.source == ComponentResult::Source::GraphVector) {
            if (candidate.documentHash.empty()) {
                continue;
            }
            const auto [it, inserted] =
                bestGraphVectorByHash.emplace(candidate.documentHash, graphVectorResults.size());
            if (inserted) {
                graphVectorResults.push_back(std::move(candidate));
            } else if (candidate.score > graphVectorResults[it->second].score) {
                graphVectorResults[it->second] = std::move(candidate);
            }
            continue;
        }
        if (!candidate.documentHash.empty()) {
            if (isTextAnchoringComponent(candidate.source) ||
                candidate.source == ComponentResult::Source::KnowledgeGraph) {
                corroboratedHashes.insert(candidate.documentHash);
            }
            if (candidate.source == ComponentResult::Source::Text ||
                candidate.source == ComponentResult::Source::SimeonText ||
                candidate.source == ComponentResult::Source::GraphText ||
                candidate.source == ComponentResult::Source::PathTree ||
                candidate.source == ComponentResult::Source::KnowledgeGraph ||
                candidate.source == ComponentResult::Source::Tag ||
                candidate.source == ComponentResult::Source::Metadata) {
                textAnchoredHashes.insert(candidate.documentHash);
            }
            if (candidate.source == ComponentResult::Source::Text ||
                candidate.source == ComponentResult::Source::SimeonText ||
                candidate.source == ComponentResult::Source::PathTree ||
                candidate.source == ComponentResult::Source::KnowledgeGraph) {
                baselineTextAnchoredHashes.insert(candidate.documentHash);
            }
        }
        out.components.push_back(std::move(candidate));
    }

    const float decay = std::clamp(config.multiVectorScoreDecay, 0.1F, 1.0F);
    for (std::size_t batchIndex = 0; batchIndex < subPhraseCandidates.size(); ++batchIndex) {
        auto& batch = subPhraseCandidates[batchIndex];
        out.stats.multiVectorRawHitCount += batch.candidates.size();
        for (auto& candidate : batch.candidates) {
            if (candidate.documentHash.empty()) {
                continue;
            }
            candidate.score *= decay;
            candidate.debugInfo["multi_vector_phrase"] = batch.query;
            candidate.debugInfo["multi_vector_phrase_idx"] = std::to_string(batch.queryIndex);
            const auto [it, inserted] =
                bestVectorByHash.emplace(candidate.documentHash, vectorResults.size());
            if (inserted) {
                vectorResults.push_back(std::move(candidate));
                ++out.stats.multiVectorAddedNewCount;
                ++out.stats.multiVectorMergedCount;
            } else if (candidate.score > vectorResults[it->second].score) {
                vectorResults[it->second] = std::move(candidate);
                ++out.stats.multiVectorReplacedBaseCount;
                ++out.stats.multiVectorMergedCount;
            }
        }
    }

    const float graphPenalty = std::clamp(config.graphExpansionVectorPenalty, 0.1F, 1.0F);
    for (std::size_t batchIndex = 0; batchIndex < graphTermCandidates.size(); ++batchIndex) {
        auto& batch = graphTermCandidates[batchIndex];
        out.stats.graphVectorRawHitCount += batch.candidates.size();
        for (auto& candidate : batch.candidates) {
            if (candidate.documentHash.empty()) {
                continue;
            }
            if (config.graphVectorRequireCorroboration &&
                !corroboratedHashes.contains(candidate.documentHash)) {
                ++out.stats.graphVectorBlockedUncorroboratedCount;
                continue;
            }
            if (config.graphVectorRequireTextAnchoring &&
                !textAnchoredHashes.contains(candidate.documentHash)) {
                ++out.stats.graphVectorBlockedMissingTextAnchorCount;
                continue;
            }
            if (config.graphVectorRequireBaselineTextAnchoring &&
                !baselineTextAnchoredHashes.contains(candidate.documentHash)) {
                ++out.stats.graphVectorBlockedMissingBaselineTextAnchorCount;
                continue;
            }
            candidate.source = ComponentResult::Source::GraphVector;
            candidate.score *= graphPenalty * std::clamp(batch.weight, 0.2F, 1.0F);
            candidate.debugInfo["graph_vector_term"] = batch.query;
            candidate.debugInfo["graph_vector_term_idx"] = std::to_string(batch.queryIndex);
            const auto [it, inserted] =
                bestGraphVectorByHash.emplace(candidate.documentHash, graphVectorResults.size());
            if (inserted) {
                graphVectorResults.push_back(std::move(candidate));
                ++out.stats.graphVectorAddedNewCount;
            } else if (candidate.score > graphVectorResults[it->second].score) {
                graphVectorResults[it->second] = std::move(candidate);
                ++out.stats.graphVectorReplacedBaseCount;
            }
        }
    }

    const auto rankAndCap = [&](std::vector<ComponentResult>& results) {
        auto scoreCmp = [](const auto& lhs, const auto& rhs) { return lhs.score > rhs.score; };
        if (results.size() > config.vectorMaxResults) {
            std::partial_sort(results.begin(),
                              results.begin() +
                                  static_cast<std::ptrdiff_t>(config.vectorMaxResults),
                              results.end(), scoreCmp);
            results.resize(config.vectorMaxResults);
        } else {
            std::sort(results.begin(), results.end(), scoreCmp);
        }
        for (std::size_t rank = 0; rank < results.size(); ++rank) {
            results[rank].rank = rank;
        }
    };
    rankAndCap(vectorResults);
    rankAndCap(graphVectorResults);

    out.components.insert(out.components.end(), std::make_move_iterator(vectorResults.begin()),
                          std::make_move_iterator(vectorResults.end()));
    out.components.insert(out.components.end(), std::make_move_iterator(graphVectorResults.begin()),
                          std::make_move_iterator(graphVectorResults.end()));
    return out;
}

CandidateRescueMergeResult
mergeVectorCandidateRescues(std::vector<ComponentResult> baseline,
                            std::vector<ComponentResult> expansion,
                            const std::unordered_set<std::string>& existingCandidates) {
    CandidateRescueMergeResult out;
    out.results = std::move(baseline);
    out.results.reserve(out.results.size() + expansion.size());

    const auto candidateId = [](const ComponentResult& candidate) -> const std::string& {
        return candidate.documentHash.empty() ? candidate.filePath : candidate.documentHash;
    };

    std::unordered_set<std::string> seen;
    seen.reserve(out.results.size() + expansion.size());
    for (const auto& candidate : out.results) {
        const auto& id = candidateId(candidate);
        if (!id.empty()) {
            seen.insert(id);
        }
    }

    for (auto& candidate : expansion) {
        const auto& id = candidateId(candidate);
        if (id.empty() || !seen.insert(id).second) {
            ++out.duplicates;
            continue;
        }
        candidate.debugInfo["candidate_rescue"] = "1";
        const auto documentId = documentIdForTrace(candidate.filePath, candidate.documentHash);
        if (existingCandidates.contains(id)) {
            candidate.debugInfo["candidate_rescue_kind"] = "evidence";
            out.evidenceRescueDocumentHashes.push_back(id);
            out.evidenceRescueDocumentIds.push_back(documentId);
            ++out.evidenceRescues;
        } else {
            candidate.debugInfo["candidate_rescue_kind"] = "novel_document";
            out.novelDocumentHashes.push_back(id);
            out.novelDocumentIds.push_back(documentId);
            ++out.novelDocuments;
        }
        out.addedDocumentHashes.push_back(id);
        out.addedDocumentIds.push_back(documentId);
        out.results.push_back(std::move(candidate));
        ++out.added;
    }

    std::stable_sort(out.results.begin(), out.results.end(), [&](const auto& lhs, const auto& rhs) {
        if (lhs.score != rhs.score) {
            return lhs.score > rhs.score;
        }
        return candidateId(lhs) < candidateId(rhs);
    });
    for (std::size_t rank = 0; rank < out.results.size(); ++rank) {
        out.results[rank].rank = rank;
    }
    return out;
}

RoutedVectorFilterResult
filterVectorResultsByAllowedDocuments(std::vector<ComponentResult> globalResults,
                                      const std::unordered_set<std::string>& allowedDocuments) {
    RoutedVectorFilterResult out;
    if (globalResults.empty() || allowedDocuments.empty()) {
        out.results = std::move(globalResults);
        return out;
    }

    std::vector<ComponentResult> matched;
    matched.reserve(std::min(globalResults.size(), allowedDocuments.size()));
    for (auto& result : globalResults) {
        if (!result.documentHash.empty() && allowedDocuments.contains(result.documentHash)) {
            matched.push_back(std::move(result));
        }
    }
    if (matched.empty()) {
        out.results = std::move(globalResults);
        out.fellBackToGlobal = true;
        return out;
    }

    out.applied = true;
    out.matched = matched.size();
    out.removed = globalResults.size() - matched.size();
    for (std::size_t rank = 0; rank < matched.size(); ++rank) {
        matched[rank].rank = rank;
        matched[rank].debugInfo["topology_route_filter"] = "1";
    }
    out.results = std::move(matched);
    return out;
}

Result<std::vector<ComponentResult>>
queryVectorIndexPipeline(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                         const std::shared_ptr<vector::VectorDatabase>& vectorDb,
                         const std::vector<float>& embedding, const SearchEngineConfig& config,
                         size_t limit, vector::VectorSearchDiagnostics* diagnostics) {
    return queryVectorIndexImpl(metadataRepo, vectorDb, embedding, config, limit, nullptr,
                                vector::CandidateFilterMode::BackendDefault, diagnostics);
}

size_t testingVectorRawCandidateLimit(const SearchEngineConfig& config, size_t limit,
                                      bool narrowedSearch) noexcept {
    return vectorRawCandidateLimit(config, limit, narrowedSearch);
}

Result<std::vector<ComponentResult>>
queryVectorIndexPipeline(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                         const std::shared_ptr<vector::VectorDatabase>& vectorDb,
                         const std::vector<float>& embedding, const SearchEngineConfig& config,
                         size_t limit, const std::unordered_set<std::string>& candidates,
                         vector::CandidateFilterMode candidateFilterMode,
                         vector::VectorSearchDiagnostics* diagnostics) {
    return queryVectorIndexImpl(metadataRepo, vectorDb, embedding, config, limit, &candidates,
                                candidateFilterMode, diagnostics);
}

Result<std::vector<ComponentResult>>
queryEntityVectorsPipeline(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                           const std::shared_ptr<vector::VectorDatabase>& vectorDb,
                           const std::vector<float>& embedding, const SearchEngineConfig& config,
                           size_t limit) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!vectorDb) {
        return results;
    }

    try {
        vector::EntitySearchParams params;
        params.k = limit;
        params.similarity_threshold = config.similarityThreshold;
        params.include_embeddings = false;

        auto entityRecords =
            dedupeEntityVectorRecords(vectorDb->searchEntities(embedding, params), limit);
        if (entityRecords.empty()) {
            return results;
        }

        const auto hashToPath = batchLoadDocumentPaths(metadataRepo, entityRecords);

        for (const auto& er : entityRecords) {
            std::string resolvedPath;
            if (hashToPath.has_value()) {
                auto it = hashToPath->find(er.document_hash);
                if (it == hashToPath->end()) {
                    // Skip orphaned/deleted documents no longer present in metadata.
                    continue;
                }
                resolvedPath = it->second;
            }

            ComponentResult result;
            result.documentHash = er.document_hash;
            result.score = er.relevance_score;
            result.source = ComponentResult::Source::EntityVector;
            result.rank = results.size();

            if (!er.file_path.empty()) {
                result.filePath = er.file_path;
            } else if (!resolvedPath.empty()) {
                result.filePath = std::move(resolvedPath);
            }

            if (!er.qualified_name.empty()) {
                result.snippet = er.qualified_name;
            } else if (!er.node_key.empty()) {
                result.snippet = er.node_key;
            }

            result.debugInfo["node_key"] = er.node_key;
            if (!er.node_type.empty()) {
                result.debugInfo["node_type"] = er.node_type;
            }
            if (!er.qualified_name.empty()) {
                result.debugInfo["qualified_name"] = er.qualified_name;
            }

            results.push_back(std::move(result));
        }

        spdlog::debug("Entity vector search returned {} results", results.size());
    } catch (const std::exception& e) {
        spdlog::warn("Entity vector search exception: {}", e.what());
        return results;
    }

    return results;
}

} // namespace yams::search::detail
