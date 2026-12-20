// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/storage/corpus_stats.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <utility>
#include <vector>

namespace yams::storage {

nlohmann::json CorpusStats::toJson() const {
    nlohmann::json j;
    j["doc_count"] = docCount;
    j["total_size_bytes"] = totalSizeBytes;
    j["avg_doc_length_bytes"] = avgDocLengthBytes;
    j["code_ratio"] = codeRatio;
    j["prose_ratio"] = proseRatio;
    j["binary_ratio"] = binaryRatio;
    j["embedding_count"] = embeddingCount;
    j["embedding_coverage"] = embeddingCoverage;
    j["tag_count"] = tagCount;
    j["docs_with_tags"] = docsWithTags;
    j["tag_coverage"] = tagCoverage;
    j["symbol_count"] = symbolCount;
    j["symbol_density"] = symbolDensity;
    j["native_symbol_count"] = nativeSymbolCount;
    j["native_symbol_density"] = nativeSymbolDensity;
    j["ner_entity_count"] = nerEntityCount;
    j["ner_entity_density"] = nerEntityDensity;
    j["path_depth_avg"] = pathDepthAvg;
    j["path_depth_max"] = pathDepthMax;
    j["path_relative_depth_avg"] = pathRelativeDepthAvg;
    j["content_extracted_count"] = contentExtractedCount;
    j["content_extracted_coverage"] = contentExtractedCoverage;
    j["fts_indexed_count"] = ftsIndexedCount;
    j["fts_indexed_coverage"] = ftsIndexedCoverage;
    j["title_count"] = titleCount;
    j["title_coverage"] = titleCoverage;
    j["docs_with_language"] = docsWithLanguage;
    j["language_coverage"] = languageCoverage;
    j["kg_edge_count"] = kgEdgeCount;
    j["kg_edge_density"] = kgEdgeDensity;
    j["kg_relational_edge_count"] = kgRelationalEdgeCount;
    j["kg_relational_edge_density"] = kgRelationalEdgeDensity;
    j["kg_alias_count"] = kgAliasCount;
    j["kg_alias_density"] = kgAliasDensity;
    j["entity_vector_count"] = entityVectorCount;
    j["computed_at_ms"] = computedAtMs;
    j["used_online_overlay"] = usedOnlineOverlay;
    j["reconciled_computed_at_ms"] = reconciledComputedAtMs;
    j["path_depth_max_approximate"] = pathDepthMaxApproximate;

    // Extension breakdown (top 10)
    nlohmann::json extJson = nlohmann::json::object();
    std::vector<std::pair<std::string, int64_t>> sorted(extensionCounts.begin(),
                                                        extensionCounts.end());
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    int count = 0;
    for (const auto& [ext, cnt] : sorted) {
        if (++count > 10)
            break;
        extJson[ext] = cnt;
    }
    j["top_extensions"] = std::move(extJson);

    // Classification summary
    j["classification"] = nlohmann::json::object();
    j["classification"]["is_code_dominant"] = isCodeDominant();
    j["classification"]["is_prose_dominant"] = isProseDominant();
    j["classification"]["is_mixed"] = isMixed();
    j["classification"]["is_scientific"] = isScientific();
    j["classification"]["is_minimal"] = isMinimal();
    j["classification"]["is_small"] = isSmall();
    j["classification"]["is_large"] = isLarge();
    j["classification"]["has_kg"] = hasKnowledgeGraph();
    j["classification"]["has_paths"] = hasPaths();
    j["classification"]["has_tags"] = hasTags();
    j["classification"]["has_embeddings"] = hasEmbeddings();
    j["classification"]["has_extracted_content"] = hasExtractedContent();
    j["classification"]["has_fts_indexing"] = hasFtsIndexing();
    j["classification"]["has_titles"] = hasTitles();
    j["classification"]["has_rich_graph_topology"] = hasRichGraphTopology();

    return j;
}

CorpusStats CorpusStats::fromJson(const nlohmann::json& j) {
    CorpusStats stats;
    if (j.contains("doc_count"))
        stats.docCount = j["doc_count"].get<int64_t>();
    if (j.contains("total_size_bytes"))
        stats.totalSizeBytes = j["total_size_bytes"].get<int64_t>();
    if (j.contains("avg_doc_length_bytes"))
        stats.avgDocLengthBytes = j["avg_doc_length_bytes"].get<double>();
    if (j.contains("code_ratio"))
        stats.codeRatio = j["code_ratio"].get<double>();
    if (j.contains("prose_ratio"))
        stats.proseRatio = j["prose_ratio"].get<double>();
    if (j.contains("binary_ratio"))
        stats.binaryRatio = j["binary_ratio"].get<double>();
    if (j.contains("embedding_count"))
        stats.embeddingCount = j["embedding_count"].get<int64_t>();
    if (j.contains("embedding_coverage"))
        stats.embeddingCoverage = j["embedding_coverage"].get<double>();
    if (j.contains("tag_count"))
        stats.tagCount = j["tag_count"].get<int64_t>();
    if (j.contains("docs_with_tags"))
        stats.docsWithTags = j["docs_with_tags"].get<int64_t>();
    if (j.contains("tag_coverage"))
        stats.tagCoverage = j["tag_coverage"].get<double>();
    if (j.contains("symbol_count"))
        stats.symbolCount = j["symbol_count"].get<int64_t>();
    if (j.contains("symbol_density"))
        stats.symbolDensity = j["symbol_density"].get<double>();
    if (j.contains("native_symbol_count"))
        stats.nativeSymbolCount = j["native_symbol_count"].get<int64_t>();
    if (j.contains("native_symbol_density"))
        stats.nativeSymbolDensity = j["native_symbol_density"].get<double>();
    if (j.contains("ner_entity_count"))
        stats.nerEntityCount = j["ner_entity_count"].get<int64_t>();
    if (j.contains("ner_entity_density"))
        stats.nerEntityDensity = j["ner_entity_density"].get<double>();
    if (j.contains("path_depth_avg"))
        stats.pathDepthAvg = j["path_depth_avg"].get<double>();
    if (j.contains("path_depth_max"))
        stats.pathDepthMax = j["path_depth_max"].get<double>();
    if (j.contains("path_relative_depth_avg"))
        stats.pathRelativeDepthAvg = j["path_relative_depth_avg"].get<double>();
    if (j.contains("content_extracted_count"))
        stats.contentExtractedCount = j["content_extracted_count"].get<int64_t>();
    if (j.contains("content_extracted_coverage"))
        stats.contentExtractedCoverage = j["content_extracted_coverage"].get<double>();
    if (j.contains("fts_indexed_count"))
        stats.ftsIndexedCount = j["fts_indexed_count"].get<int64_t>();
    if (j.contains("fts_indexed_coverage"))
        stats.ftsIndexedCoverage = j["fts_indexed_coverage"].get<double>();
    if (j.contains("title_count"))
        stats.titleCount = j["title_count"].get<int64_t>();
    if (j.contains("title_coverage"))
        stats.titleCoverage = j["title_coverage"].get<double>();
    if (j.contains("docs_with_language"))
        stats.docsWithLanguage = j["docs_with_language"].get<int64_t>();
    if (j.contains("language_coverage"))
        stats.languageCoverage = j["language_coverage"].get<double>();
    if (j.contains("kg_edge_count"))
        stats.kgEdgeCount = j["kg_edge_count"].get<int64_t>();
    if (j.contains("kg_edge_density"))
        stats.kgEdgeDensity = j["kg_edge_density"].get<double>();
    if (j.contains("kg_relational_edge_count"))
        stats.kgRelationalEdgeCount = j["kg_relational_edge_count"].get<int64_t>();
    if (j.contains("kg_relational_edge_density"))
        stats.kgRelationalEdgeDensity = j["kg_relational_edge_density"].get<double>();
    if (j.contains("kg_alias_count"))
        stats.kgAliasCount = j["kg_alias_count"].get<int64_t>();
    if (j.contains("kg_alias_density"))
        stats.kgAliasDensity = j["kg_alias_density"].get<double>();
    if (j.contains("entity_vector_count"))
        stats.entityVectorCount = j["entity_vector_count"].get<int64_t>();
    if (j.contains("computed_at_ms"))
        stats.computedAtMs = j["computed_at_ms"].get<int64_t>();
    if (j.contains("used_online_overlay"))
        stats.usedOnlineOverlay = j["used_online_overlay"].get<bool>();
    if (j.contains("reconciled_computed_at_ms"))
        stats.reconciledComputedAtMs = j["reconciled_computed_at_ms"].get<int64_t>();
    if (j.contains("path_depth_max_approximate"))
        stats.pathDepthMaxApproximate = j["path_depth_max_approximate"].get<bool>();
    if (j.contains("top_extensions") && j["top_extensions"].is_object()) {
        for (auto& [key, val] : j["top_extensions"].items()) {
            stats.extensionCounts[key] = val.get<int64_t>();
        }
    }
    return stats;
}

} // namespace yams::storage
