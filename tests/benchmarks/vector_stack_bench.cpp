// Copyright (C) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/vector/vector_database.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <unordered_set>
#include <vector>

namespace {

using yams::vector::CandidateFilterMode;
using yams::vector::EmbeddingLevel;
using yams::vector::EntityEmbeddingType;
using yams::vector::EntitySearchParams;
using yams::vector::EntityVectorRecord;
using yams::vector::VectorDatabase;
using yams::vector::VectorDatabaseConfig;
using yams::vector::VectorRecord;
using yams::vector::VectorSearchDiagnostics;
using yams::vector::VectorSearchEngine;
using yams::vector::VectorSearchParams;

std::vector<float> makeDeterministicEmbedding(std::size_t dim, std::uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::normal_distribution<float> dist(0.0f, 1.0f);
    std::vector<float> vec(dim);
    double normSq = 0.0;
    for (float& v : vec) {
        v = dist(rng);
        normSq += static_cast<double>(v) * static_cast<double>(v);
    }
    const float invNorm = static_cast<float>(1.0 / std::sqrt(std::max(normSq, 1e-12)));
    for (float& v : vec) {
        v *= invNorm;
    }
    return vec;
}

std::uint64_t fnvMix(std::uint64_t h, std::string_view sv) noexcept {
    for (unsigned char c : sv) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

std::uint64_t fnvMixU64(std::uint64_t h, std::uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        h ^= (v >> (i * 8)) & 0xFFU;
        h *= 1099511628211ULL;
    }
    return h;
}

struct TempDirGuard {
    std::filesystem::path dir;
    TempDirGuard() {
        const auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              ("yams_vector_stack_bench_" + std::to_string(ts));
        std::filesystem::create_directories(dir);
    }
    ~TempDirGuard() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

struct BenchResult {
    double spqGlobalSearchUs = 0.0;
    double spqCandidateSearchUs = 0.0;
    double spqExactCandidateUs = 0.0;
    double spqAppendPersistUs = 0.0;
    double docCrudUs = 0.0;
    double entitySearchUs = 0.0;
    double vec0SearchUs = 0.0;
    std::string oracle;
};

BenchResult runBench(std::size_t scale) {
    BenchResult out;
    TempDirGuard tmp;

    constexpr std::size_t kSpqDim = 128;
    constexpr std::size_t kSpqDocs = 192;
    constexpr std::size_t kChunksPerDoc = 8; // 1,536 base rows
    const std::size_t kGlobalQueries = 160 * scale;
    const std::size_t kCandQueries = 120 * scale;
    const std::size_t kExactQueries = 40 * scale;

    std::uint64_t spqOracle = 14695981039346656037ULL;
    std::uint64_t incOracle = 14695981039346656037ULL;
    std::uint64_t crudOracle = 14695981039346656037ULL;
    std::uint64_t entOracle = 14695981039346656037ULL;
    std::uint64_t vec0Oracle = 14695981039346656037ULL;

    // 1. SimeonPqAdc build + global/dedupe/DocumentTopK/Exact candidate search + incremental append
    {
        VectorDatabaseConfig cfg;
        cfg.database_path = (tmp.dir / "spq.db").string();
        cfg.embedding_dim = kSpqDim;
        cfg.search_engine = VectorSearchEngine::SimeonPqAdc;
        cfg.simeon_pq_subquantizers = 16;
        cfg.simeon_pq_centroids = 64;
        cfg.simeon_pq_train_limit = 1024;
        cfg.simeon_pq_rerank_factor = 3;
        cfg.simeon_pq_seed = 0x51A7BEEFCAFE0001ULL;

        VectorDatabase db(cfg);
        if (!db.initialize()) {
            throw std::runtime_error("SPQ initialize failed: " + db.getLastError());
        }

        std::vector<VectorRecord> baseBatch;
        baseBatch.reserve(kSpqDocs * kChunksPerDoc);
        std::unordered_set<std::string> candidateHashes;
        for (std::size_t d = 0; d < kSpqDocs; ++d) {
            const std::string docHash = "doc_" + std::to_string(10000 + d);
            if (d % 4 == 0) {
                candidateHashes.insert(docHash);
            }
            for (std::size_t c = 0; c < kChunksPerDoc; ++c) {
                VectorRecord rec;
                rec.chunk_id = docHash + "_c" + std::to_string(c);
                rec.document_hash = docHash;
                rec.embedding =
                    makeDeterministicEmbedding(kSpqDim, 1000ULL + d * 31ULL + c * 997ULL);
                rec.embedding_dim = kSpqDim;
                rec.content = "chunk content for " + rec.chunk_id;
                rec.level = (c == 0) ? EmbeddingLevel::DOCUMENT : EmbeddingLevel::CHUNK;
                rec.model_id = "bench-model";
                rec.model_version = "1.0";
                baseBatch.push_back(std::move(rec));
            }
        }
        if (!db.insertVectorsBatch(baseBatch)) {
            throw std::runtime_error("SPQ insertVectorsBatch failed: " + db.getLastError());
        }
        if (!db.prepareSearchIndex()) {
            throw std::runtime_error("SPQ prepareSearchIndex failed: " + db.getLastError());
        }

        std::vector<std::vector<float>> queries;
        queries.reserve(std::max({kGlobalQueries, kCandQueries, kExactQueries}));
        for (std::size_t q = 0; q < std::max({kGlobalQueries, kCandQueries, kExactQueries}); ++q) {
            queries.push_back(makeDeterministicEmbedding(kSpqDim, 900000ULL + q * 17ULL));
        }

        // 1a. Global + document-deduped snippet search
        {
            const auto t0 = std::chrono::steady_clock::now();
            for (std::size_t q = 0; q < kGlobalQueries; ++q) {
                VectorSearchParams p;
                p.k = 10;
                p.similarity_threshold = -1.0f;
                p.search_snippet_only = (q % 2 == 0);
                p.deduplicate_by_document = (q % 2 == 1);
                VectorSearchDiagnostics diag;
                p.diagnostics = &diag;
                auto res = db.searchSimilarChecked(queries[q], p);
                if (!res) {
                    throw std::runtime_error("SPQ global search failed: " + res.error().message);
                }
                spqOracle = fnvMixU64(spqOracle, res.value().size());
                if (!res.value().empty()) {
                    spqOracle = fnvMix(spqOracle, res.value().front().chunk_id);
                }
            }
            const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            out.spqGlobalSearchUs =
                static_cast<double>(dt) / (1000.0 * static_cast<double>(kGlobalQueries));
        }

        // 1b. DocumentTopK candidate search
        {
            const auto t0 = std::chrono::steady_clock::now();
            for (std::size_t q = 0; q < kCandQueries; ++q) {
                VectorSearchParams p;
                p.k = 10;
                p.similarity_threshold = -1.0f;
                p.candidate_hashes = candidateHashes;
                p.candidate_filter_mode = CandidateFilterMode::DocumentTopK;
                p.search_snippet_only = true;
                VectorSearchDiagnostics diag;
                p.diagnostics = &diag;
                auto res = db.searchSimilarChecked(queries[q], p);
                if (!res) {
                    throw std::runtime_error("SPQ DocumentTopK search failed: " +
                                             res.error().message);
                }
                spqOracle = fnvMixU64(spqOracle, res.value().size());
                if (!res.value().empty()) {
                    spqOracle = fnvMix(spqOracle, res.value().front().document_hash);
                }
            }
            const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            out.spqCandidateSearchUs =
                static_cast<double>(dt) / (1000.0 * static_cast<double>(kCandQueries));
        }

        // 1c. Exact candidate search
        {
            const auto t0 = std::chrono::steady_clock::now();
            for (std::size_t q = 0; q < kExactQueries; ++q) {
                VectorSearchParams p;
                p.k = 10;
                p.similarity_threshold = -1.0f;
                p.candidate_hashes = candidateHashes;
                p.candidate_filter_mode = CandidateFilterMode::Exact;
                VectorSearchDiagnostics diag;
                p.diagnostics = &diag;
                auto res = db.searchSimilarChecked(queries[q], p);
                if (!res) {
                    throw std::runtime_error("SPQ Exact search failed: " + res.error().message);
                }
                spqOracle = fnvMixU64(spqOracle, res.value().size());
                if (!res.value().empty()) {
                    spqOracle = fnvMix(spqOracle, res.value().front().chunk_id);
                }
            }
            const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            out.spqExactCandidateUs =
                static_cast<double>(dt) / (1000.0 * static_cast<double>(kExactQueries));
        }

        // 1d. Incremental append + persist + search
        {
            std::vector<VectorRecord> appendBatch;
            appendBatch.reserve(240);
            for (std::size_t i = 0; i < 240; ++i) {
                const std::string docHash = "inc_doc_" + std::to_string(i / 4);
                VectorRecord rec;
                rec.chunk_id = docHash + "_c" + std::to_string(i % 4);
                rec.document_hash = docHash;
                rec.embedding = makeDeterministicEmbedding(kSpqDim, 500000ULL + i * 53ULL);
                rec.embedding_dim = kSpqDim;
                rec.content = "incremental chunk " + rec.chunk_id;
                rec.level = (i % 4 == 0) ? EmbeddingLevel::DOCUMENT : EmbeddingLevel::CHUNK;
                appendBatch.push_back(std::move(rec));
            }

            const auto t0 = std::chrono::steady_clock::now();
            if (!db.insertVectorsBatch(appendBatch)) {
                throw std::runtime_error("SPQ incremental insert failed");
            }
            if (!db.persistIndex()) {
                throw std::runtime_error("SPQ persistIndex failed");
            }
            const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            out.spqAppendPersistUs = static_cast<double>(dt) / 1000.0;

            for (std::size_t q = 0; q < 20; ++q) {
                const auto& appended = appendBatch[q * 11];
                VectorSearchParams p;
                p.k = 8;
                p.similarity_threshold = -1.0f;
                auto res = db.searchSimilarChecked(appended.embedding, p);
                if (!res) {
                    throw std::runtime_error("SPQ post-append search failed");
                }
                const bool found = std::ranges::any_of(res.value(), [&](const auto& record) {
                    return record.chunk_id == appended.chunk_id;
                });
                if (!found) {
                    throw std::runtime_error("SPQ incremental append was not searchable");
                }
                incOracle = fnvMixU64(incOracle, res.value().size());
                incOracle = fnvMix(incOracle, appended.chunk_id);
            }
        }
    }

    // 2. Document CRUD + pagination + streaming + update/delete
    {
        VectorDatabaseConfig cfg;
        cfg.database_path = (tmp.dir / "crud.db").string();
        cfg.embedding_dim = 64;
        cfg.search_engine = VectorSearchEngine::ExactScan;

        VectorDatabase db(cfg);
        if (!db.initialize()) {
            throw std::runtime_error("CRUD initialize failed");
        }

        const std::size_t kDocs = 120 * scale;
        std::vector<VectorRecord> batch;
        batch.reserve(kDocs * 2);
        std::vector<std::string> chunkIds;
        chunkIds.reserve(kDocs);
        for (std::size_t d = 0; d < kDocs; ++d) {
            const std::string docHash = "crud_doc_" + std::to_string(10000 + d);
            for (std::size_t c = 0; c < 2; ++c) {
                VectorRecord rec;
                rec.chunk_id = docHash + "_c" + std::to_string(c);
                rec.document_hash = docHash;
                rec.embedding = makeDeterministicEmbedding(64, 20000ULL + d * 13ULL + c);
                rec.embedding_dim = 64;
                rec.content = "crud content " + rec.chunk_id;
                rec.level = (c == 0) ? EmbeddingLevel::DOCUMENT : EmbeddingLevel::CHUNK;
                rec.metadata["lang"] = (d % 2 == 0) ? "cpp" : "rust";
                if (c == 0) {
                    chunkIds.push_back(rec.chunk_id);
                }
                batch.push_back(std::move(rec));
            }
        }

        const auto t0 = std::chrono::steady_clock::now();
        if (!db.insertVectorsBatch(batch)) {
            throw std::runtime_error("CRUD insertVectorsBatch failed");
        }
        auto fetched = db.getVectorsBatch(chunkIds);
        crudOracle = fnvMixU64(crudOracle, fetched.size());

        std::size_t streamed = 0;
        auto streamRes = db.forEachDocumentLevelVector([&](VectorRecord&& rec) {
            ++streamed;
            crudOracle = fnvMix(crudOracle, rec.document_hash);
            return true;
        });
        if (!streamRes) {
            throw std::runtime_error("CRUD forEachDocumentLevelVector failed");
        }
        crudOracle = fnvMixU64(crudOracle, streamed);

        auto page = db.getVectorsPage("", "", 64);
        if (!page) {
            throw std::runtime_error("CRUD getVectorsPage failed");
        }
        crudOracle = fnvMixU64(crudOracle, page.value().size());

        for (std::size_t i = 0; i < std::min<std::size_t>(20, chunkIds.size()); ++i) {
            auto updated = batch[i * 2];
            updated.content = "updated " + updated.chunk_id;
            if (!db.updateVector(updated.chunk_id, updated)) {
                throw std::runtime_error("CRUD updateVector failed");
            }
        }
        for (std::size_t i = 0; i < std::min<std::size_t>(20, kDocs); ++i) {
            if (!db.deleteVectorsByDocument("crud_doc_" + std::to_string(10000 + i))) {
                throw std::runtime_error("CRUD deleteVectorsByDocument failed");
            }
        }
        crudOracle = fnvMixU64(crudOracle, db.getStats().total_vectors);
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.docCrudUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(kDocs));
    }

    // 3. Entity vector CRUD & search
    {
        VectorDatabaseConfig cfg;
        cfg.database_path = (tmp.dir / "entity.db").string();
        cfg.embedding_dim = 64;
        cfg.search_engine = VectorSearchEngine::ExactScan;

        VectorDatabase db(cfg);
        if (!db.initialize()) {
            throw std::runtime_error("Entity initialize failed");
        }

        constexpr std::size_t kEntities = 320;
        std::vector<EntityVectorRecord> ents;
        ents.reserve(kEntities);
        for (std::size_t i = 0; i < kEntities; ++i) {
            EntityVectorRecord rec;
            rec.node_key = "sym::node_" + std::to_string(i);
            rec.embedding_type =
                (i % 2 == 0) ? EntityEmbeddingType::SIGNATURE : EntityEmbeddingType::CONTEXT;
            rec.embedding = makeDeterministicEmbedding(64, 70000ULL + i * 29ULL);
            rec.content = "entity body " + rec.node_key;
            rec.node_type = (i % 3 == 0) ? "function" : "class";
            rec.qualified_name = "yams::" + rec.node_key;
            rec.file_path = "src/file_" + std::to_string(i % 16) + ".cpp";
            rec.document_hash = "edoc_" + std::to_string(i % 16);
            ents.push_back(std::move(rec));
        }
        if (!db.insertEntityVectorsBatch(ents)) {
            throw std::runtime_error("insertEntityVectorsBatch failed");
        }

        const std::size_t kEntQueries = 120 * scale;
        std::vector<std::vector<float>> qvecs;
        qvecs.reserve(kEntQueries);
        for (std::size_t q = 0; q < kEntQueries; ++q) {
            qvecs.push_back(makeDeterministicEmbedding(64, 880000ULL + q * 19ULL));
        }

        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t q = 0; q < kEntQueries; ++q) {
            EntitySearchParams p;
            p.k = 8;
            p.similarity_threshold = -1.0f;
            p.include_embeddings = (q % 2 == 0);
            if (q % 3 == 0) {
                p.node_type = "function";
            }
            auto res = db.searchEntitiesChecked(qvecs[q], p);
            if (!res) {
                throw std::runtime_error("searchEntitiesChecked failed");
            }
            entOracle = fnvMixU64(entOracle, res.value().size());
            if (!res.value().empty()) {
                entOracle = fnvMix(entOracle, res.value().front().node_key);
            }
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.entitySearchUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(kEntQueries));
    }

    // 4. Vec0L2 build + search
    {
        VectorDatabaseConfig cfg;
        cfg.database_path = (tmp.dir / "vec0.db").string();
        cfg.embedding_dim = 64;
        cfg.search_engine = VectorSearchEngine::Vec0L2;

        VectorDatabase db(cfg);
        if (!db.initialize()) {
            throw std::runtime_error("Vec0 initialize failed");
        }

        constexpr std::size_t kVec0Rows = 512;
        std::vector<VectorRecord> rows;
        rows.reserve(kVec0Rows);
        std::unordered_set<std::string> vec0ChunkIds;
        vec0ChunkIds.reserve(kVec0Rows);
        for (std::size_t i = 0; i < kVec0Rows; ++i) {
            VectorRecord rec;
            rec.chunk_id = "v0_" + std::to_string(i);
            rec.document_hash = "v0_doc_" + std::to_string(i / 4);
            rec.embedding = makeDeterministicEmbedding(64, 420000ULL + i * 37ULL);
            rec.embedding_dim = 64;
            rec.content = "vec0 row " + rec.chunk_id;
            vec0ChunkIds.insert(rec.chunk_id);
            rows.push_back(std::move(rec));
        }
        if (!db.insertVectorsBatch(rows) || !db.prepareSearchIndex()) {
            throw std::runtime_error("Vec0 setup failed");
        }

        const std::size_t kVec0Queries = 100 * scale;
        std::vector<std::vector<float>> qvecs;
        qvecs.reserve(kVec0Queries);
        for (std::size_t q = 0; q < kVec0Queries; ++q) {
            qvecs.push_back(makeDeterministicEmbedding(64, 650000ULL + q * 23ULL));
        }

        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t q = 0; q < kVec0Queries; ++q) {
            VectorSearchParams p;
            p.k = 10;
            p.similarity_threshold = -1.0f;
            auto res = db.searchSimilarChecked(qvecs[q], p);
            if (!res) {
                throw std::runtime_error("Vec0 search failed: " + res.error().message);
            }
            if (res.value().size() != p.k ||
                !std::ranges::all_of(res.value(),
                                     [&](const auto& record) {
                                         return std::isfinite(record.relevance_score) &&
                                                vec0ChunkIds.contains(record.chunk_id);
                                     }) ||
                !std::ranges::is_sorted(res.value(), [](const auto& lhs, const auto& rhs) {
                    if (lhs.relevance_score != rhs.relevance_score) {
                        return lhs.relevance_score > rhs.relevance_score;
                    }
                    return lhs.chunk_id < rhs.chunk_id;
                })) {
                throw std::runtime_error("Vec0 search returned invalid ranked results");
            }
            // Vec0 uses an approximate HNSW graph whose parallel build may select different
            // valid neighbors. Hash stable result invariants rather than graph-specific IDs.
            vec0Oracle = fnvMixU64(vec0Oracle, q);
            vec0Oracle = fnvMixU64(vec0Oracle, res.value().size());
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.vec0SearchUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(kVec0Queries));
    }

    std::ostringstream oss;
    oss << std::hex << "spq=" << spqOracle << ";inc=" << incOracle << ";crud=" << crudOracle
        << ";ent=" << entOracle << ";v0=" << vec0Oracle;
    out.oracle = oss.str();
    return out;
}

} // namespace

int main(int argc, char** argv) {
    try {
        spdlog::set_level(spdlog::level::warn);
        std::size_t scale = 1;
        for (int i = 1; i < argc; ++i) {
            if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
                scale = std::max<std::size_t>(1, std::stoull(argv[++i]));
            }
        }

        const auto r = runBench(scale);
        std::cout << std::fixed << std::setprecision(4) << "{"
                  << "\"spq_global_search_us_per_op\":" << r.spqGlobalSearchUs << ","
                  << "\"spq_candidate_search_us_per_op\":" << r.spqCandidateSearchUs << ","
                  << "\"spq_exact_candidate_us_per_op\":" << r.spqExactCandidateUs << ","
                  << "\"spq_append_persist_us\":" << r.spqAppendPersistUs << ","
                  << "\"doc_crud_us_per_doc\":" << r.docCrudUs << ","
                  << "\"entity_search_us_per_op\":" << r.entitySearchUs << ","
                  << "\"vec0_search_us_per_op\":" << r.vec0SearchUs << ","
                  << "\"oracle\":\"" << r.oracle << "\"}\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "vector_stack_bench: " << error.what() << '\n';
        return 1;
    }
}
