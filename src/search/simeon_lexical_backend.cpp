#include <yams/search/simeon_lexical_backend.h>

#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>

#include <spdlog/spdlog.h>
#include <simeon/bm25.hpp>
#include <simeon/concept_mining.hpp>
#include <simeon/corpus_adapter.hpp>
#include <simeon/fragment_geometry.hpp>
#include <simeon/fusion.hpp>
#include <simeon/pmi.hpp>
#include <simeon/query_router.hpp>
#include <simeon/retrieval_strategy.hpp>
#include <simeon/simeon.hpp>

#if defined(__APPLE__)
#include <mach/mach.h>
#include <mach/mach_init.h>
#include <mach/task_info.h>
#include <malloc/malloc.h>
#elif defined(__GLIBC__)
#include <malloc.h>
#endif
#if defined(__linux__)
#include <unistd.h>
#endif

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <numeric>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace yams::search {

namespace {

// How often a running build re-reads the index memory grant.
constexpr std::size_t kIndexBudgetPollDocs = 256;

std::unique_ptr<simeon::Encoder> makeFixedHashFragmentEncoder() {
    return std::make_unique<simeon::Encoder>(simeon::simeon_v1_384_config());
}

const char* fragmentEncoderProfileLabel(SimeonLexicalBackend::FragmentEncoderProfile profile) {
    switch (profile) {
        case SimeonLexicalBackend::FragmentEncoderProfile::CorpusPmi:
            return "corpus_pmi";
        case SimeonLexicalBackend::FragmentEncoderProfile::FixedHash384:
            return "fixed_hash_384";
    }
    return "unknown";
}

// Reconcile fragment-geometry rerank scores with a BM25 baseline.
// score_fragment_geometry returns a z-scored blend (~[-3,+3]) for in-pool docs
// and -inf for out-of-pool docs. Backfilling -inf with raw BM25 (~[0,88]) and
// ranking off one vector buries the reranked pool beneath the non-candidates
// (raw BM25 ≫ z-blend). Instead: keep in-pool docs on their z-blend order and
// place every out-of-pool doc strictly BELOW the pool floor, ordered by a
// saturating BM25 map — non-candidates are worse by BM25 and must rank under
// the reranked pool. Operates in place on `geom`.
void reconcileGeomWithBm25(std::vector<float>& geom, const std::vector<float>& bm25) {
    float poolMin = std::numeric_limits<float>::infinity();
    for (float v : geom) {
        if (std::isfinite(v) && v < poolMin)
            poolMin = v;
    }
    const bool havePool = std::isfinite(poolMin);
    for (std::size_t i = 0; i < geom.size(); ++i) {
        if (std::isfinite(geom[i]))
            continue;
        const float b = (i < bm25.size() && std::isfinite(bm25[i])) ? bm25[i] : 0.0f;
        const float sat = b > 0.0f ? b / (b + 1.0f) : 0.0f; // monotonic in b, [0,1)
        geom[i] = havePool ? (poolMin - 1.0f + sat) : b;
    }
}

template <typename Bm25Idx>
std::vector<float> scoreFragmentGeometryWithBm25(
    std::string_view query, const Bm25Idx& idx, const simeon::Encoder& enc,
    std::span<const std::vector<simeon::SemanticFragment>> docFrags,
    const simeon::FragmentGeometryConfig& cfg, std::span<const float> precomputedBm25) {
    if constexpr (requires {
                      simeon::score_fragment_geometry(query, idx, enc, docFrags, cfg,
                                                      precomputedBm25);
                  }) {
        return simeon::score_fragment_geometry(query, idx, enc, docFrags, cfg, precomputedBm25);
    } else {
        (void)precomputedBm25;
        return simeon::score_fragment_geometry(query, idx, enc, docFrags, cfg);
    }
}

std::uint64_t rssBytesCurrent() noexcept {
#if defined(__APPLE__)
    mach_task_basic_info info{};
    mach_msg_type_number_t infoCount = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, reinterpret_cast<task_info_t>(&info),
                  &infoCount) == KERN_SUCCESS) {
        return info.resident_size;
    }
    return 0;
#elif defined(__linux__)
    // ru_maxrss is the peak, which never falls; resident pages come from statm.
    if (std::FILE* statm = std::fopen("/proc/self/statm", "r")) {
        unsigned long long totalPages = 0;
        unsigned long long residentPages = 0;
        const int read = std::fscanf(statm, "%llu %llu", &totalPages, &residentPages);
        std::fclose(statm);
        const long pageSize = sysconf(_SC_PAGESIZE);
        if (read == 2 && pageSize > 0) {
            return static_cast<std::uint64_t>(residentPages) * static_cast<std::uint64_t>(pageSize);
        }
    }
    return 0;
#else
    return 0;
#endif
}

void releaseTransientPages(const char* phase) {
    const auto before = rssBytesCurrent();
#if defined(__APPLE__)
    vm_address_t* zoneAddrs = nullptr;
    unsigned zoneCount = 0;
    if (malloc_get_all_zones(mach_task_self(), nullptr, &zoneAddrs, &zoneCount) == KERN_SUCCESS &&
        zoneAddrs != nullptr) {
        for (unsigned i = 0; i < zoneCount; ++i) {
            auto* zone = reinterpret_cast<malloc_zone_t*>(zoneAddrs[i]);
            if (zone == nullptr)
                continue;
            if (zone->pressure_relief != nullptr) {
                zone->pressure_relief(zone, 0);
            }
        }
    }
#elif defined(__GLIBC__)
    ::malloc_trim(0);
#endif
    const auto after = rssBytesCurrent();
    if (before > 0 && after > 0) {
        spdlog::info("[simeon-lexical] {} rss {} MiB -> {} MiB (released {} MiB)", phase,
                     before / (1024ull * 1024ull), after / (1024ull * 1024ull),
                     (before > after ? before - after : 0ull) / (1024ull * 1024ull));
    }
}

} // namespace

namespace {

simeon::Bm25Variant toSimeonVariant(SimeonLexicalBackend::Variant v) noexcept {
    switch (v) {
        case SimeonLexicalBackend::Variant::Atire:
            return simeon::Bm25Variant::Atire;
        case SimeonLexicalBackend::Variant::SabSmooth:
            return simeon::Bm25Variant::SubwordAwareBackoff;
    }
    return simeon::Bm25Variant::SubwordAwareBackoff;
}

const char* variantLabel(SimeonLexicalBackend::Variant v) noexcept {
    switch (v) {
        case SimeonLexicalBackend::Variant::Atire:
            return "Atire";
        case SimeonLexicalBackend::Variant::SabSmooth:
            return "SabSmooth";
    }
    return "?";
}

simeon::RouterConfig toRouterConfig(const SimeonLexicalBackend::RouterPreset& p) noexcept {
    simeon::RouterConfig rc;
    rc.oov_threshold = p.oov_threshold;
    rc.high_idf_threshold = p.high_idf_threshold;
    rc.cascade_min_terms = p.cascade_min_terms;
    rc.cascade_max_idf = p.cascade_max_idf;
    rc.atire_min_scq = p.atire_min_scq;
    rc.atire_max_clarity = p.atire_max_clarity;
    return rc;
}

std::size_t estimateUniqueWordCount(std::span<const std::string> docs) {
    std::unordered_set<std::string> uniq;
    std::string tok;
    for (const auto& doc : docs) {
        tok.clear();
        for (unsigned char c : doc) {
            if (std::isalnum(c)) {
                tok.push_back(static_cast<char>(std::tolower(c)));
            } else if (!tok.empty()) {
                if (tok.size() >= 3) {
                    uniq.insert(tok);
                }
                tok.clear();
            }
        }
        if (!tok.empty() && tok.size() >= 3) {
            uniq.insert(tok);
        }
    }
    return uniq.size();
}

bool exceedsBudget(std::size_t used, std::size_t add, std::size_t limit) noexcept {
    return limit > 0 && add > 0 && (add > limit || used > limit - add);
}

std::size_t clampChunkStart(std::string_view text, std::size_t start) {
    if (start == 0 || start >= text.size()) {
        return std::min(start, text.size());
    }
    const std::size_t search_floor = (start > 128) ? start - 128 : 0;
    for (std::size_t i = start; i > search_floor; --i) {
        const unsigned char c = static_cast<unsigned char>(text[i - 1]);
        if (std::isspace(c)) {
            return i;
        }
    }
    return start;
}

std::size_t clampChunkEnd(std::string_view text, std::size_t end) {
    if (end >= text.size()) {
        return text.size();
    }
    const std::size_t search_ceiling = std::min(text.size(), end + 128);
    for (std::size_t i = end; i < search_ceiling; ++i) {
        const unsigned char c = static_cast<unsigned char>(text[i]);
        if (std::isspace(c)) {
            return i;
        }
    }
    return end;
}

struct ChunkedEnhancementText {
    std::string owned;
    std::string_view view;
    bool chunked{false};
};

ChunkedEnhancementText buildEnhancementText(std::string_view text,
                                            const SimeonLexicalBackend::Config& cfg) {
    const auto chunkBytes = cfg.build_doc_chunk_bytes;
    const auto maxChunks = cfg.build_doc_max_chunks;
    if (text.empty() || chunkBytes == 0 || maxChunks == 0) {
        return {.owned = {}, .view = text, .chunked = false};
    }
    const std::size_t totalBudget = chunkBytes * maxChunks;
    if (text.size() <= totalBudget) {
        return {.owned = {}, .view = text, .chunked = false};
    }

    const std::size_t maxStart = text.size() > chunkBytes ? text.size() - chunkBytes : 0;
    std::string out;
    out.reserve(std::min<std::size_t>(text.size(), totalBudget + maxChunks));
    std::size_t lastEnd = 0;
    for (std::size_t i = 0; i < maxChunks; ++i) {
        const std::size_t startBase =
            (maxChunks == 1) ? 0 : (maxStart * i) / static_cast<std::size_t>(maxChunks - 1);
        const std::size_t start = clampChunkStart(text, startBase);
        const std::size_t end = clampChunkEnd(text, std::min(text.size(), start + chunkBytes));
        if (end <= start || (i > 0 && end <= lastEnd)) {
            continue;
        }
        if (!out.empty()) {
            out.push_back('\n');
        }
        const std::size_t sliceStart = (start < lastEnd) ? lastEnd : start;
        out.append(text.substr(sliceStart, end - sliceStart));
        lastEnd = end;
    }
    if (out.empty()) {
        out.assign(text.substr(0, std::min(text.size(), chunkBytes)));
    }
    ChunkedEnhancementText result;
    result.owned = std::move(out);
    result.view = result.owned;
    result.chunked = true;
    return result;
}

thread_local int g_scoreTimingDepth = 0;

} // namespace

struct SimeonLexicalBackend::ScoreTimingScope {
    const SimeonLexicalBackend& backend;
    std::chrono::steady_clock::time_point start;
    bool outermost;

    explicit ScoreTimingScope(const SimeonLexicalBackend& b)
        : backend(b), start(std::chrono::steady_clock::now()),
          outermost(g_scoreTimingDepth++ == 0) {}

    ScoreTimingScope(const ScoreTimingScope&) = delete;
    ScoreTimingScope& operator=(const ScoreTimingScope&) = delete;

    ~ScoreTimingScope() {
        --g_scoreTimingDepth;
        if (outermost) {
            const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - start)
                                    .count();
            backend.score_calls_.fetch_add(1, std::memory_order_relaxed);
            backend.score_micros_total_.fetch_add(static_cast<std::uint64_t>(micros),
                                                  std::memory_order_relaxed);
        }
    }
};

SimeonLexicalBackend::SimeonLexicalBackend(Config cfg) : cfg_(cfg) {}
SimeonLexicalBackend::~SimeonLexicalBackend() {
    // Ensure the detached build thread cannot outlive this instance. Native
    // jthread requests stop and joins; compat fallback auto-joins and exposes
    // a no-op stop token on libcs that lack std::jthread.
    if (build_thread_.joinable()) {
        build_thread_.request_stop();
        build_thread_.join();
    }
}

std::uint32_t SimeonLexicalBackend::concept_count() const noexcept {
    return concept_index_ ? concept_index_->size() : 0;
}

std::string SimeonLexicalBackend::fragmentEmbeddingSpaceIdentity() const {
    if (!fragmentGeometryReady() ||
        cfg_.fragment_encoder_profile != FragmentEncoderProfile::FixedHash384) {
        return {};
    }
    return std::string{simeon::simeon_v1_384_identity};
}

Result<void> SimeonLexicalBackend::buildAsync(std::shared_ptr<metadata::MetadataRepository> repo) {
    if (!repo) {
        return Error{ErrorCode::InvalidArgument, "SimeonLexicalBackend: null metadata repo"};
    }
    if (stopRequested_.load(std::memory_order_acquire)) {
        return Result<void>{};
    }
    bool expected = false;
    if (!building_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        return Result<void>{};
    }

    // If a previous build thread finished and was never reaped, join it now to
    // keep jthread-compatible invariants clean before we start a new one.
    if (build_thread_.joinable()) {
        build_thread_.join();
    }

    auto idsResult = repo->getAllFts5IndexedDocumentIds();
    if (!idsResult) {
        spdlog::warn("[simeon-lexical] enumerate doc ids failed: {}", idsResult.error().message);
        building_.store(false, std::memory_order_release);
        return Result<void>{};
    }

    auto ids = std::move(idsResult.value());
    if (ids.size() > cfg_.max_corpus_docs) {
        spdlog::info("[simeon-lexical] corpus {} docs > cap {} — staying on FTS5 only", ids.size(),
                     cfg_.max_corpus_docs);
        building_.store(false, std::memory_order_release);
        return Result<void>{};
    }

    if (ids.empty()) {
        simeon::Bm25Config bcfg;
        bcfg.variant = toSimeonVariant(cfg_.variant);
        bcfg.subword_gamma = cfg_.subword_gamma;
        auto primary = std::make_unique<simeon::Bm25Index>(bcfg);
        primary->finalize();
        index_ = std::move(primary);
        atire_index_.reset();
        router_.reset();
        pmi_.reset();
        fragment_encoder_.reset();
        doc_frags_.clear();
        doc_id_to_index_.clear();
        index_to_doc_id_.clear();
        doc_count_ = 0;
        clearScoreCache();
        ready_.store(true, std::memory_order_release);
        building_.store(false, std::memory_order_release);
        spdlog::info("[simeon-lexical] ready: variant={} router={} fragment_geometry=off docs=0 "
                     "missing=0 raw_bytes=0 processed_bytes=0 chunked_docs=0 build_ms=0",
                     variantLabel(cfg_.variant), cfg_.router_enabled ? "on" : "off");
        releaseTransientPages("post-build");
        return Result<void>{};
    }

    build_thread_ = yams::compat::jthread([this, repo = std::move(repo), ids = std::move(ids)](
                                              yams::compat::stop_token stop) mutable {
        YAMS_SET_THREAD_NAME("simeon-build");
        YAMS_ZONE_SCOPED_N("simeon::buildAsync");
        const auto t0 = std::chrono::steady_clock::now();
        // Destruction stops the jthread; daemon shutdown calls requestStop() earlier so the build
        // winds down while the rest of shutdown proceeds instead of blocking engine teardown.
        const auto stopRequested = [this, &stop]() {
            return stop.stop_requested() || stopRequested_.load(std::memory_order_acquire);
        };

        if (stopRequested()) {
            building_.store(false, std::memory_order_release);
            return;
        }

        // Index memory grant. It can only shrink during a build: each index's
        // simeon reservations are sized from the starting grant.
        const auto pollIndexCap = [this](std::size_t current) {
            if (!cfg_.index_budget_provider) {
                return current;
            }
            const std::size_t granted = cfg_.index_budget_provider();
            return granted == 0 ? current : std::min(current, granted);
        };
        std::size_t indexCap = std::max<std::size_t>(1, cfg_.max_index_bytes);
        if (cfg_.index_budget_provider) {
            const std::size_t granted = cfg_.index_budget_provider();
            if (granted > 0) {
                indexCap = granted;
            }
        }

        // Secondary index: Atire, only when routing is enabled AND the
        // primary isn't already Atire. Router dispatches between
        // {Atire, SabSmooth}, so the pair is always (Atire, SabSmooth).
        const bool build_atire = (cfg_.router_enabled || cfg_.bm25_variants_rrf) &&
                                 cfg_.variant != SimeonLexicalBackend::Variant::Atire;
        // The grant covers both indexes together; each index's own simeon cap
        // (and the reservations sized from it) gets its share.
        const std::size_t perIndexCap =
            build_atire ? std::max<std::size_t>(1, indexCap / 2) : indexCap;

        // Primary index: matches cfg_.variant (used by score()).
        simeon::Bm25Config bcfg;
        bcfg.variant = toSimeonVariant(cfg_.variant);
        bcfg.subword_gamma = cfg_.subword_gamma;
        bcfg.max_memory_bytes = perIndexCap;
        auto primary = std::make_unique<simeon::Bm25Index>(bcfg);
        primary->reserve_docs(ids.size());

        std::unique_ptr<simeon::Bm25Index> atire;
        if (build_atire) {
            simeon::Bm25Config acfg;
            acfg.variant = simeon::Bm25Variant::Atire;
            acfg.max_memory_bytes = perIndexCap;
            atire = std::make_unique<simeon::Bm25Index>(acfg);
            atire->reserve_docs(ids.size());
        }

        spdlog::info("[simeon-lexical] bm25_config: variant={} subword_gamma={} "
                     "router={} build_atire={} max_corpus_docs={} corpus_docs={}",
                     variantLabel(cfg_.variant), cfg_.subword_gamma,
                     cfg_.router_enabled ? "on" : "off", build_atire ? "yes" : "no",
                     cfg_.max_corpus_docs, ids.size());

        std::vector<std::pair<std::int64_t, std::uint32_t>> mapping;
        mapping.reserve(ids.size());
        const bool considerFragmentGeometry =
            cfg_.fragment_geometry_enabled && ids.size() >= cfg_.fragment_geometry_min_corpus_docs;
        const bool useCorpusPmi =
            cfg_.fragment_encoder_profile == FragmentEncoderProfile::CorpusPmi;
        std::vector<std::int64_t> dense_doc_ids;
        dense_doc_ids.reserve(ids.size());
        std::vector<std::string> pmi_sample_texts;
        // Strategy-router lead-field texts, filled in build pass 1 (reusing the
        // leadText already computed for the BM25 aux field) so no second
        // extract_lead_tokens pass / full-corpus text copy is needed.
        std::vector<std::string> docLeadTexts;
        if (considerFragmentGeometry && useCorpusPmi) {
            const auto reserveDocs =
                cfg_.fragment_geometry_pmi_sample_docs == 0
                    ? ids.size()
                    : std::min<std::size_t>(ids.size(), cfg_.fragment_geometry_pmi_sample_docs);
            pmi_sample_texts.reserve(reserveDocs);
        }

        // Concept mining reads the text BM25 indexed, kept from this pass. Its PMI divides
        // bigram counts by the index's unigram counts, so both must come from the same text.
        // Retained text is budgeted against both max_concept_corpus_bytes and the live indexCap
        // so large corpora skip concept mining instead of doubling peak RSS during build.
        bool mineConcepts = cfg_.concept_mining_enabled && ids.size() >= 100;
        std::vector<std::string> conceptTexts;
        std::size_t conceptTextBytes = 0;
        // Keeping the text is optional: if it cannot be allocated or would exceed the memory
        // budget, the build goes on and publishes the BM25 index without concepts. Nothing may
        // throw out of this thread.
        const auto dropConcepts = [&](std::string_view reason, std::size_t currentIndexBytes,
                                      std::size_t docsProcessed) {
            spdlog::warn("[simeon-lexical] concept mining skipped: {} "
                         "(docs={} index_bytes={} concept_text_bytes={} index_cap={} "
                         "concept_cap={})",
                         reason, docsProcessed, currentIndexBytes, conceptTextBytes, indexCap,
                         cfg_.max_concept_corpus_bytes);
            mineConcepts = false;
            conceptTextBytes = 0;
            const bool hadRetained = conceptTexts.capacity() > 0;
            std::vector<std::string>().swap(conceptTexts);
            if (hadRetained) {
                releaseTransientPages("concept-budget-skip");
            }
        };
        const auto abandonConcepts = [&](const std::exception& e) {
            spdlog::warn("[simeon-lexical] concept mining skipped: could not retain indexed "
                         "text ({})",
                         e.what());
            mineConcepts = false;
            conceptTextBytes = 0;
            std::vector<std::string>().swap(conceptTexts);
        };
        if (mineConcepts) {
            const bool reserveOverflow =
                ids.size() > std::numeric_limits<std::size_t>::max() / sizeof(std::string);
            const std::size_t reserveBytes = reserveOverflow
                                                 ? std::numeric_limits<std::size_t>::max()
                                                 : ids.size() * sizeof(std::string);
            if (reserveOverflow ||
                (cfg_.max_concept_corpus_bytes > 0 &&
                 reserveBytes > cfg_.max_concept_corpus_bytes) ||
                reserveBytes > indexCap) {
                dropConcepts("retained text + index exceeds memory budget", 0, 0);
            } else {
                try {
                    conceptTexts.reserve(ids.size());
                } catch (const std::exception& e) {
                    abandonConcepts(e);
                }
            }
        }

        std::uint32_t dense = 0;
        std::size_t missing = 0;
        std::size_t rawCorpusBytes = 0;
        std::size_t processedCorpusBytes = 0;
        std::size_t pmiSampleBytes = 0;
        std::size_t chunkedDocs = 0;
        for (auto docId : ids) {
            // Check stop before every document fetch so shutdown never waits on the corpus scan.
            if (stopRequested()) {
                building_.store(false, std::memory_order_release);
                return;
            }
            auto contentResult = repo->getContent(docId);
            if (!contentResult || !contentResult.value()) {
                ++missing;
                continue;
            }
            const auto& content = contentResult.value().value();
            const auto rawDocBytes = content.contentText.size();
            auto buildText = buildEnhancementText(content.contentText, cfg_);
            const auto buildDocBytes = buildText.view.size();
            if (buildText.chunked) {
                ++chunkedDocs;
            }
            if (exceedsBudget(processedCorpusBytes, buildDocBytes, cfg_.max_corpus_bytes)) {
                spdlog::warn("[simeon-lexical] corpus text budget exceeded (docs={} raw_bytes={} "
                             "processed_bytes={} cap={}) "
                             "- staying on FTS5 only",
                             dense, rawCorpusBytes + rawDocBytes,
                             processedCorpusBytes + buildDocBytes, cfg_.max_corpus_bytes);
                building_.store(false, std::memory_order_release);
                return;
            }
            rawCorpusBytes += rawDocBytes;
            processedCorpusBytes += buildDocBytes;
            std::string leadText;
            if (cfg_.strategy_router_enabled) {
                leadText = simeon::extract_lead_tokens(buildText.view, 64);
            }
            if (dense > 0 && dense % kIndexBudgetPollDocs == 0) {
                indexCap = pollIndexCap(indexCap);
            }
            // Checked before and after the document, so a built index never
            // holds more than the grant (it can pass it only while one
            // document is being added).
            const auto combinedBytes = [&] {
                return primary->memory_bytes() + (atire ? atire->memory_bytes() : 0);
            };
            std::size_t indexBytes = combinedBytes();
            bool withinGrant = indexBytes < indexCap &&
                               primary->try_add_doc(buildText.view, leadText) &&
                               (!atire || atire->try_add_doc(buildText.view, leadText));
            if (withinGrant) {
                indexBytes = combinedBytes();
                withinGrant = indexBytes <= indexCap;
            }
            if (!withinGrant) {
                spdlog::warn("[simeon-lexical] index memory budget reached (docs={} of {} "
                             "index_bytes={} cap={}) - staying on FTS5 only",
                             dense, ids.size(), indexBytes, indexCap);
                primary.reset();
                atire.reset();
                releaseTransientPages("index-budget-abort");
                building_.store(false, std::memory_order_release);
                return;
            }
            if (considerFragmentGeometry && useCorpusPmi) {
                const bool sampleDocsOk =
                    cfg_.fragment_geometry_pmi_sample_docs == 0 ||
                    pmi_sample_texts.size() < cfg_.fragment_geometry_pmi_sample_docs;
                const bool sampleBytesOk = !exceedsBudget(pmiSampleBytes, buildDocBytes,
                                                          cfg_.fragment_geometry_pmi_sample_bytes);
                if (sampleDocsOk && sampleBytesOk) {
                    pmi_sample_texts.emplace_back(buildText.view);
                    pmiSampleBytes += buildDocBytes;
                }
            }
            if (mineConcepts) {
                const std::size_t entryBytes = buildDocBytes + sizeof(std::string);
                const bool exceedsConceptCap =
                    cfg_.max_concept_corpus_bytes > 0 &&
                    exceedsBudget(conceptTextBytes, entryBytes, cfg_.max_concept_corpus_bytes);
                const bool exceedsCombinedCap =
                    indexBytes >= indexCap ||
                    exceedsBudget(conceptTextBytes, entryBytes, indexCap - indexBytes);
                if (exceedsConceptCap || exceedsCombinedCap) {
                    dropConcepts("retained text + index exceeds memory budget", indexBytes, dense);
                } else {
                    // Last use of buildText: one entry per indexed document, in dense-id order.
                    try {
                        conceptTexts.emplace_back(buildText.chunked ? std::move(buildText.owned)
                                                                    : std::string(buildText.view));
                        conceptTextBytes += entryBytes;
                    } catch (const std::exception& e) {
                        abandonConcepts(e);
                    }
                }
            }
            mapping.emplace_back(docId, dense++);
            dense_doc_ids.push_back(docId);
            if (cfg_.strategy_router_enabled) {
                docLeadTexts.push_back(std::move(leadText));
            }
        }
        if (stopRequested()) {
            // Owner is going away — drop locally owned indexes; do not publish
            // into member state (would be UAF on a destructed `this`).
            building_.store(false, std::memory_order_release);
            return;
        }
        primary->finalize();
        if (atire) {
            atire->finalize();
        }
        const std::size_t finalIndexBytes =
            primary->memory_bytes() + (atire ? atire->memory_bytes() : 0);
        releaseTransientPages("post-bm25-finalize");

        // Concept mining: discover word-bigram concepts via PMI and blend them into BM25
        // scores at query time. Document i here is dense id i in the index.
        if (mineConcepts) {
            indexCap = pollIndexCap(indexCap);
            if (finalIndexBytes > indexCap || conceptTextBytes > indexCap - finalIndexBytes) {
                dropConcepts("retained text + finalized index exceeds memory budget",
                             finalIndexBytes, dense);
            }
        }
        std::unique_ptr<simeon::ConceptIndex> conceptIdx;
        if (mineConcepts && !stopRequested()) {
            try {
                YAMS_ZONE_SCOPED_N("simeon::mine_concepts");
                const auto cmt0 = std::chrono::steady_clock::now();
                const std::vector<std::string_view> docViews(conceptTexts.begin(),
                                                             conceptTexts.end());
                simeon::ConceptConfig conceptConfig;
                conceptConfig.concept_weight = cfg_.concept_weight;
                conceptConfig.max_concepts = cfg_.concept_max_concepts;
                conceptIdx = std::make_unique<simeon::ConceptIndex>(simeon::mine_concepts(
                    *primary, std::span<const std::string_view>(docViews), conceptConfig));
                const auto cmMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                      std::chrono::steady_clock::now() - cmt0)
                                      .count();
                spdlog::info("[simeon-lexical] concept mining: {} concepts in {} ms",
                             conceptIdx->size(), cmMs);
            } catch (const std::exception& e) {
                spdlog::warn("[simeon-lexical] concept mining failed: {}", e.what());
                conceptIdx.reset();
            }
        }
        std::vector<std::string>().swap(conceptTexts);
        if (mineConcepts) {
            releaseTransientPages("post-concept-mining");
        }

        // Router uses the Atire index when available (matches simeon bench
        // convention — df/idf values are BM25-variant-independent, so the
        // choice is cosmetic). Build it whenever the lexical BM25 router or
        // the fragment-quality router may need query features.
        std::unique_ptr<simeon::QueryRouter> router;
        if (cfg_.router_enabled || cfg_.fragment_geometry_enabled) {
            const simeon::Bm25Index& rindex = atire ? *atire : *primary;
            router =
                std::make_unique<simeon::QueryRouter>(rindex, toRouterConfig(cfg_.router_preset));
        }

        // Strategy router: build TextAdapter + EntropyRouter with BM25 +
        // Keyphrase + LeadField strategies for query-adaptive lexical retrieval.
        std::unique_ptr<simeon::TextAdapter> textAdapter;
        std::vector<std::unique_ptr<simeon::RetrievalStrategy>> strategies;
        std::unique_ptr<simeon::StrategyRouter> strategyRouter;
        if (cfg_.strategy_router_enabled && !ids.empty()) {
            textAdapter = std::make_unique<simeon::TextAdapter>();
            // docLeadTexts was filled in pass 1 (no second extraction pass).
            if (!stopRequested() && primary) {
                strategies.push_back(std::make_unique<simeon::Bm25Strategy>(*primary));

                strategies.push_back(
                    std::make_unique<simeon::KeyphraseStrategy>(*primary, 0.25f, 0.30f));

                strategies.push_back(std::make_unique<simeon::LeadFieldStrategy>(
                    *primary, docLeadTexts, 0.85f, 0.15f));

                strategyRouter = std::make_unique<simeon::EntropyRouter>();
                spdlog::info("[simeon-lexical] strategy router: EntropyRouter "
                             "with {} strategies over {} docs",
                             strategies.size(), docLeadTexts.size());
            }
        }

        std::unique_ptr<simeon::PmiEmbeddings> pmi;
        std::unique_ptr<simeon::Encoder> fragmentEncoder;
        std::vector<std::vector<simeon::SemanticFragment>> docFrags;
        const std::size_t uniqueWordCount = useCorpusPmi && considerFragmentGeometry
                                                ? estimateUniqueWordCount(pmi_sample_texts)
                                                : 0;
        if (considerFragmentGeometry && !stopRequested()) {
            try {
                if (useCorpusPmi) {
                    if (uniqueWordCount < 64 || pmi_sample_texts.empty()) {
                        spdlog::info(
                            "[simeon-lexical] fragment geometry skipped: sample {} docs / {} "
                            "unique words below thresholds (min_docs={}, min_unique_words=64)",
                            pmi_sample_texts.size(), uniqueWordCount,
                            cfg_.fragment_geometry_min_corpus_docs);
                    } else {
                        std::vector<std::string_view> seedViews;
                        seedViews.reserve(pmi_sample_texts.size());
                        for (const auto& doc : pmi_sample_texts) {
                            seedViews.emplace_back(doc);
                        }

                        simeon::PmiConfig pcfg;
                        pcfg.target_rank = 32;
                        pcfg.min_token_count = 5;
                        pcfg.max_vocab_size = 20'000;
                        auto learned = simeon::PmiEmbeddings::learn(
                            std::span<const std::string_view>(seedViews), pcfg);

                        simeon::EncoderConfig ecfg;
                        ecfg.ngram_mode = simeon::NGramMode::WordOnly;
                        ecfg.ngram_min = 1;
                        ecfg.ngram_max = 1;
                        ecfg.sketch_dim = 0;
                        ecfg.output_dim = learned.dim();
                        ecfg.projection = simeon::ProjectionMode::None;
                        ecfg.l2_normalize = true;

                        pmi = std::make_unique<simeon::PmiEmbeddings>(std::move(learned));
                        ecfg.pmi_rows = pmi.get();
                        fragmentEncoder = std::make_unique<simeon::Encoder>(ecfg);
                    }
                } else {
                    fragmentEncoder = makeFixedHashFragmentEncoder();
                }

                std::vector<std::string>().swap(pmi_sample_texts);
                if (useCorpusPmi && fragmentEncoder) {
                    releaseTransientPages("post-pmi-learn");
                }

                if (fragmentEncoder) {
                    docFrags.resize(dense);
                }
                const auto fragmentDocCap =
                    cfg_.fragment_geometry_max_docs == 0
                        ? dense_doc_ids.size()
                        : std::min<std::size_t>(dense_doc_ids.size(),
                                                cfg_.fragment_geometry_max_docs);
                std::size_t fragmentBytes = 0;
                std::size_t fragmentDocsBuilt = 0;
                std::size_t fragmentChunkedDocs = 0;
                for (std::size_t i = 0;
                     fragmentEncoder && i < dense_doc_ids.size() && i < fragmentDocCap; ++i) {
                    if (stopRequested()) {
                        building_.store(false, std::memory_order_release);
                        return;
                    }
                    auto docResult = repo->getContent(dense_doc_ids[i]);
                    if (!docResult || !docResult.value()) {
                        continue;
                    }
                    const auto& doc = docResult.value().value().contentText;
                    auto buildText = buildEnhancementText(doc, cfg_);
                    const auto docBytes = buildText.view.size();
                    if (buildText.chunked) {
                        ++fragmentChunkedDocs;
                    }
                    if (exceedsBudget(fragmentBytes, docBytes,
                                      cfg_.fragment_geometry_max_corpus_bytes)) {
                        break;
                    }
                    fragmentBytes += docBytes;
                    docFrags[i] = simeon::build_doc_semantic_fragments_rich_covered(
                        *fragmentEncoder, buildText.view, *primary,
                        cfg_.fragment_build_top_sentences, cfg_.fragment_build_signature_terms,
                        0.60f, 0.80f);
                    std::span<std::vector<simeon::SemanticFragment>> oneDoc(&docFrags[i], 1);
                    simeon::compress_fragments_to_bf16(oneDoc, fragmentEncoder->output_dim());
                    ++fragmentDocsBuilt;
                }
                spdlog::info(
                    "[simeon-lexical] fragment geometry built: profile={} docs={} bytes={} "
                    "chunked_docs={} sample_bytes={} unique_words={}",
                    fragmentEncoderProfileLabel(cfg_.fragment_encoder_profile), fragmentDocsBuilt,
                    fragmentBytes, fragmentChunkedDocs, pmiSampleBytes, uniqueWordCount);
                if (fragmentDocsBuilt == 0) {
                    pmi.reset();
                    fragmentEncoder.reset();
                    docFrags.clear();
                }
            } catch (const std::exception& e) {
                spdlog::warn("[simeon-lexical] fragment geometry disabled: {}", e.what());
                pmi.reset();
                fragmentEncoder.reset();
                docFrags.clear();
            }
        }
        if (!pmi_sample_texts.empty()) {
            std::vector<std::string>().swap(pmi_sample_texts);
        }
        releaseTransientPages("post-fragment-build");

        if (stopRequested()) {
            building_.store(false, std::memory_order_release);
            return;
        }

        const auto t1 = std::chrono::steady_clock::now();
        const auto buildMs = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

        index_ = std::move(primary);
        atire_index_ = std::move(atire);
        router_ = std::move(router);
        pmi_ = std::move(pmi);
        concept_index_ = std::move(conceptIdx);
        fragment_encoder_ = std::move(fragmentEncoder);
        doc_frags_ = std::move(docFrags);
        text_adapter_ = std::move(textAdapter);
        strategies_ = std::move(strategies);
        strategy_router_ = std::move(strategyRouter);
        std::sort(mapping.begin(), mapping.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        mapping.shrink_to_fit();
        doc_id_to_index_ = std::move(mapping);
        index_to_doc_id_ = std::move(dense_doc_ids);
        doc_count_ = dense;
        clearScoreCache();
        ready_.store(true, std::memory_order_release);
        building_.store(false, std::memory_order_release);

        spdlog::info("[simeon-lexical] ready: variant={} router={} fragment_geometry={} docs={} "
                     "missing={} raw_bytes={} processed_bytes={} chunked_docs={} "
                     "index_bytes={} index_cap={} build_ms={}",
                     variantLabel(cfg_.variant), cfg_.router_enabled ? "on" : "off",
                     fragment_encoder_ ? "on" : "off", dense, missing, rawCorpusBytes,
                     processedCorpusBytes, chunkedDocs, finalIndexBytes, indexCap, buildMs);
        releaseTransientPages("post-build");
    });

    return Result<void>{};
}

std::optional<std::uint32_t> SimeonLexicalBackend::findDocIndex(std::int64_t id) const noexcept {
    const auto it = std::lower_bound(doc_id_to_index_.begin(), doc_id_to_index_.end(), id,
                                     [](const std::pair<std::int64_t, std::uint32_t>& entry,
                                        std::int64_t key) { return entry.first < key; });
    if (it == doc_id_to_index_.end() || it->first != id) {
        return std::nullopt;
    }
    return it->second;
}

Result<std::vector<float>>
SimeonLexicalBackend::score(std::string_view query,
                            std::span<const std::int64_t> candidate_doc_ids) const {
    if (!ready_.load(std::memory_order_acquire) || !index_) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }
    ScoreTimingScope scoreTiming(*this);

    // Hot-query score cache: avoid recomputing full-corpus BM25 for repeated
    // queries. LRU eviction keeps memory bounded. Cached only when
    // cfg_.score_cache_entries > 0 and no extra features are active.
    const bool cacheable = cfg_.score_cache_entries > 0 && !cfg_.bm25_variants_rrf &&
                           !cfg_.fragment_geometry_enabled &&
                           (!concept_index_ || cfg_.concept_weight <= 0.0f);
    const auto currentDocCount = doc_count_;
    const auto currentConceptCount = concept_index_ ? concept_index_->size() : 0u;
    const std::string queryKey(query);
    if (cacheable) {
        std::lock_guard<std::mutex> lock(score_cache_mutex_);
        auto it = score_cache_map_.find(queryKey);
        if (it != score_cache_map_.end()) {
            auto listIt = it->second;
            if (listIt->second.concept_count == currentConceptCount &&
                listIt->second.scores.size() == currentDocCount) {
                score_cache_list_.splice(score_cache_list_.begin(), score_cache_list_, listIt);
                score_cache_hits_.fetch_add(1, std::memory_order_relaxed);
                const auto& cached = score_cache_list_.begin()->second.scores;
                std::vector<float> out;
                out.reserve(candidate_doc_ids.size());
                for (auto id : candidate_doc_ids) {
                    const auto di = findDocIndex(id);
                    if (!di) {
                        out.push_back(0.0f);
                        continue;
                    }
                    out.push_back(*di < cached.size() ? cached[*di] : 0.0f);
                }
                return out;
            }
            score_cache_list_.erase(listIt);
            score_cache_map_.erase(it);
        }
    }

    std::vector<float> full(currentDocCount, 0.0f);
    std::vector<float> lexical;
    if (cfg_.bm25_variants_rrf && atire_index_) {
        const simeon::Bm25Index* variants[2] = {index_.get(), atire_index_.get()};
        simeon::score_bm25_variants_rrf(std::span<const simeon::Bm25Index* const>(variants, 2),
                                        query, std::span<float>{full});
    } else if (cfg_.fragment_geometry_enabled && fragment_encoder_ && !doc_frags_.empty()) {
        lexical.assign(currentDocCount, 0.0f);
        index_->score(query, std::span<float>{lexical});
        full = scoreFragmentGeometryWithBm25(query, *index_, *fragment_encoder_, doc_frags_,
                                             simeon::FragmentGeometryConfig{},
                                             std::span<const float>{lexical});
    } else {
        index_->score(query, std::span<float>{full});
    }

    // Blend concept scores when available (sparse: only matched-concept docs).
    if (concept_index_ && cfg_.concept_weight > 0.0f) {
        YAMS_ZONE_SCOPED_N("simeon::concept_blend");
        concept_index_->blend_into(query, std::span<float>{full}, cfg_.concept_weight);
    }

    std::vector<float> out;
    out.reserve(candidate_doc_ids.size());
    for (auto id : candidate_doc_ids) {
        const auto found = findDocIndex(id);
        if (!found) {
            out.push_back(0.0f);
            continue;
        }
        const auto di = *found;
        const float score =
            std::isfinite(full[di])
                ? full[di]
                : (di < lexical.size() && std::isfinite(lexical[di]) ? lexical[di] : 0.0f);
        out.push_back(score);
    }

    // Cache the full-corpus scores for future queries when cacheable.
    if (cacheable) {
        ScoreCacheEntry entry;
        entry.scores = std::move(full);
        entry.concept_count = currentConceptCount;

        std::lock_guard<std::mutex> lock(score_cache_mutex_);
        if (auto existing = score_cache_map_.find(queryKey); existing != score_cache_map_.end()) {
            score_cache_list_.erase(existing->second);
            score_cache_map_.erase(existing);
        }
        score_cache_list_.emplace_front(queryKey, std::move(entry));
        score_cache_map_[queryKey] = score_cache_list_.begin();
        // Evict oldest if over capacity.
        while (score_cache_list_.size() > cfg_.score_cache_entries) {
            score_cache_map_.erase(score_cache_list_.back().first);
            score_cache_list_.pop_back();
        }
    }

    return out;
}

Result<SimeonLexicalBackend::RescoreDecision>
SimeonLexicalBackend::scoreRouted(std::string_view query,
                                  std::span<const std::int64_t> candidate_doc_ids) const {
    if (!ready_.load(std::memory_order_acquire) || !index_) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }
    ScoreTimingScope scoreTiming(*this);

    const auto* lexicalRouter = router_.get();
    const bool fragmentGeometryReady =
        cfg_.fragment_geometry_enabled && fragment_encoder_ && !doc_frags_.empty();

    const auto score_bm25 = [&](const simeon::Bm25Index& chosen) {
        std::vector<float> scores(doc_count_, 0.0f);
        chosen.score(query, std::span<float>{scores});
        return scores;
    };

    const auto choose_bm25_recipe = [&](const simeon::QueryFeatures& features)
        -> std::pair<simeon::Recipe, const simeon::Bm25Index*> {
        if (!cfg_.router_enabled || lexicalRouter == nullptr) {
            return {simeon::Recipe::Bm25SabSmooth, index_.get()};
        }
        const auto recipe = lexicalRouter->choose(features);
        const simeon::Bm25Index* chosen = index_.get();
        if (recipe == simeon::Recipe::Bm25Atire) {
            chosen = atire_index_ ? atire_index_.get() : index_.get();
        }
        return {recipe, chosen};
    };

    std::vector<float> full(doc_count_, 0.0f);
    std::vector<float> lexical;
    const char* recipe_label = variantLabel(cfg_.variant);

    if (cfg_.bm25_variants_rrf && atire_index_) {
        const simeon::Bm25Index* variants[2] = {index_.get(), atire_index_.get()};
        simeon::score_bm25_variants_rrf(std::span<const simeon::Bm25Index* const>(variants, 2),
                                        query, std::span<float>{full});
        recipe_label = "Bm25VariantsRrf";
    } else if (fragmentGeometryReady && lexicalRouter != nullptr) {
        const auto features = lexicalRouter->features(query);
        const auto qualityRecipe = lexicalRouter->choose_quality(features);
        if (qualityRecipe == simeon::QualityRecipe::Bm25Only) {
            const auto [recipe, chosen] = choose_bm25_recipe(features);
            recipe_label =
                cfg_.router_enabled ? simeon::recipe_name(recipe) : variantLabel(cfg_.variant);
            full = score_bm25(*chosen);
        } else {
            simeon::FragmentGeometryConfig geomCfg;
            geomCfg.use_phss = true;
            geomCfg.phss_config.criterion = simeon::PhssConfig::Criterion::LargestGapApprox;
            geomCfg.top_fragments_per_doc =
                std::max<std::uint32_t>(geomCfg.top_fragments_per_doc, 8u);
            if (qualityRecipe == simeon::QualityRecipe::FragmentRichCovPhssApproxMax) {
                geomCfg.outer_maxsim = true;
                geomCfg.doc_scorer_kind = simeon::FragmentGeometryConfig::DocScorerKind::MaxSim;
            }
            recipe_label = simeon::quality_recipe_name(qualityRecipe);
            lexical = score_bm25(*index_);
            full = scoreFragmentGeometryWithBm25(query, *index_, *fragment_encoder_, doc_frags_,
                                                 geomCfg, std::span<const float>{lexical});
            // Keep the reranked pool above the BM25 tail (z-blend vs raw-BM25
            // scale mismatch would otherwise bury the candidates).
            reconcileGeomWithBm25(full, lexical);
        }
    } else if (cfg_.router_enabled && lexicalRouter != nullptr) {
        const auto features = lexicalRouter->features(query);
        const auto [recipe, chosen] = choose_bm25_recipe(features);
        recipe_label = simeon::recipe_name(recipe);
        full = score_bm25(*chosen);
    } else {
        full = score_bm25(*index_);
    }

    // Blend concept scores when available
    if (concept_index_ && cfg_.concept_weight > 0.0f) {
        YAMS_ZONE_SCOPED_N("simeon::concept_blend");
        concept_index_->blend_into(query, std::span<float>{full}, cfg_.concept_weight);
    }

    RescoreDecision decision;
    decision.recipe_name = recipe_label;
    // QuerySession requests the backend's own dense ID order. Retain that score
    // buffer directly instead of hashing every corpus ID to rebuild the same array.
    if (candidate_doc_ids.data() == index_to_doc_id_.data() &&
        candidate_doc_ids.size() == index_to_doc_id_.size()) {
        for (size_t di = 0; di < full.size(); ++di) {
            if (!std::isfinite(full[di])) {
                full[di] = di < lexical.size() && std::isfinite(lexical[di]) ? lexical[di] : 0.0f;
            }
        }
        decision.scores = std::move(full);
        return decision;
    }
    decision.scores.reserve(candidate_doc_ids.size());
    for (auto id : candidate_doc_ids) {
        const auto found = findDocIndex(id);
        if (!found) {
            decision.scores.push_back(0.0f);
            continue;
        }
        const auto di = *found;
        const float score =
            std::isfinite(full[di])
                ? full[di]
                : (di < lexical.size() && std::isfinite(lexical[di]) ? lexical[di] : 0.0f);
        decision.scores.push_back(score);
    }
    return decision;
}

Result<SimeonLexicalBackend::RescoreDecision>
SimeonLexicalBackend::scoreFragmentGeometry(std::string_view query,
                                            std::span<const std::int64_t> candidate_doc_ids) const {
    if (!ready_.load(std::memory_order_acquire) || !index_) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }
    if (!fragmentGeometryReady()) {
        return Error{ErrorCode::NotInitialized,
                     "SimeonLexicalBackend: fragment geometry is not ready"};
    }
    ScoreTimingScope scoreTiming(*this);

    // The topology selector must rank the complete eligible set. A smaller global BM25 pool would
    // leave a route-rescued candidate at -inf before it can be considered, so this experimental
    // path scores the complete built corpus before projecting to the caller's closed candidate set.
    simeon::FragmentGeometryConfig geometryConfig;
    geometryConfig.pool_size = static_cast<std::uint32_t>(doc_frags_.size());
    geometryConfig.use_phss = true;
    geometryConfig.phss_config.criterion = simeon::PhssConfig::Criterion::LargestGapApprox;
    geometryConfig.top_fragments_per_doc =
        std::max<std::uint32_t>(geometryConfig.top_fragments_per_doc, 8u);

    std::vector<float> lexical(doc_count_, 0.0f);
    index_->score(query, std::span<float>{lexical});
    auto full = scoreFragmentGeometryWithBm25(query, *index_, *fragment_encoder_, doc_frags_,
                                              geometryConfig, std::span<const float>{lexical});
    reconcileGeomWithBm25(full, lexical);

    RescoreDecision decision;
    decision.recipe_name = "FragmentRichCovPhssApprox";
    decision.scores.reserve(candidate_doc_ids.size());
    for (const auto id : candidate_doc_ids) {
        const auto found = findDocIndex(id);
        if (!found) {
            decision.scores.push_back(0.0f);
            continue;
        }
        const auto documentIndex = *found;
        const float score = documentIndex < full.size() && std::isfinite(full[documentIndex])
                                ? full[documentIndex]
                                : 0.0f;
        decision.scores.push_back(score);
    }
    return decision;
}

Result<SimeonLexicalBackend::RescoreDecision>
SimeonLexicalBackend::scoreStrategyRouted(std::string_view query,
                                          std::span<const std::int64_t> candidate_doc_ids) const {
    if (!ready_.load(std::memory_order_acquire) || !index_) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }
    ScoreTimingScope scoreTiming(*this);

    // Fall back to standard routed scoring when strategy router isn't active.
    if (!strategy_router_ || strategies_.empty()) {
        return scoreRouted(query, candidate_doc_ids);
    }

    std::vector<float> full(doc_count_, 0.0f);

    // Build query profile from the primary index for routing decisions.
    simeon::QueryProfile profile;
    {
        std::vector<float> tmp(doc_count_, 0.0f);
        index_->score(query, std::span<float>{tmp});
        auto [minIt, maxIt] = std::minmax_element(tmp.begin(), tmp.end());
        if (maxIt != tmp.end() && *maxIt > 0.0f) {
            double sum = 0.0;
            double sumSq = 0.0;
            for (float s : tmp) {
                if (s <= 0.0f)
                    continue;
                double sn = s / *maxIt;
                if (sn > 0.0) {
                    sum += sn * (-std::log(sn));
                }
                sumSq += 1.0;
            }
            profile.bm25_entropy = sumSq > 0.0 ? static_cast<float>(sum / sumSq) : 0.0f;
        }
    }
    profile.n_terms = 0;
    {
        bool inToken = false;
        for (char c : query) {
            if (c == ' ' || c == '\t') {
                inToken = false;
            } else if (!inToken) {
                ++profile.n_terms;
                inToken = true;
            }
        }
    }
    profile.keyphrases = simeon::extract_keyphrases(query);

    // Route: build strategy pointer span from our pool.
    std::vector<simeon::RetrievalStrategy*> pool;
    pool.reserve(strategies_.size());
    for (const auto& s : strategies_)
        pool.push_back(s.get());

    // Use TextAdapter for evidence if available.
    simeon::AdapterEvidence evidence;
    if (text_adapter_) {
        evidence = text_adapter_->process_query("query", query);
    }

    strategy_router_->route(query, profile, evidence,
                            std::span<simeon::RetrievalStrategy* const>(pool),
                            std::span<float>{full});
    const char* recipe_label = "StrategyRouted";

    // Blend concept scores when available.
    if (concept_index_ && cfg_.concept_weight > 0.0f) {
        YAMS_ZONE_SCOPED_N("simeon::concept_blend");
        concept_index_->blend_into(query, std::span<float>{full}, cfg_.concept_weight);
    }

    RescoreDecision decision;
    decision.recipe_name = recipe_label;
    if (candidate_doc_ids.data() == index_to_doc_id_.data() &&
        candidate_doc_ids.size() == index_to_doc_id_.size()) {
        for (auto& score : full) {
            if (!std::isfinite(score)) {
                score = 0.0f;
            }
        }
        decision.scores = std::move(full);
        return decision;
    }
    decision.scores.reserve(candidate_doc_ids.size());
    for (auto id : candidate_doc_ids) {
        const auto found = findDocIndex(id);
        if (!found) {
            decision.scores.push_back(0.0f);
            continue;
        }
        const auto di = *found;
        const float score = std::isfinite(full[di]) ? full[di] : 0.0f;
        decision.scores.push_back(score);
    }
    return decision;
}

Result<SimeonLexicalBackend::RescoreDecision>
SimeonLexicalBackend::scoreBanditRouted(std::string_view query, std::string_view arm_name,
                                        std::span<const std::int64_t> candidate_doc_ids) const {
    if (!ready_.load(std::memory_order_acquire) || !index_) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }
    ScoreTimingScope scoreTiming(*this);
    YAMS_ZONE_SCOPED_N("simeon::scoreBanditRouted");
    YAMS_PLOT("simeon_candidate_count", static_cast<int64_t>(candidate_doc_ids.size()));

    // Reused per-thread scratch — avoids a doc_count_-float malloc per query on
    // the live scoring path. Each scorer below std::fill()s it before writing.
    static thread_local std::vector<float> full;
    full.assign(doc_count_, 0.0f);
    const char* recipe_label = "Bm25SabSmooth";

    // Dispatch on bandit arm name. Each arm corresponds to a simeon scoring
    // recipe tested in the Omega benchmark. Training-free at inference.
    if (arm_name == "bm25_variants_rrf" && atire_index_) {
        const simeon::Bm25Index* variants[2] = {index_.get(), atire_index_.get()};
        simeon::score_bm25_variants_rrf(std::span<const simeon::Bm25Index* const>(variants, 2),
                                        query, std::span<float>{full});
        recipe_label = "Bm25VariantsRrf";
    } else if (arm_name == "atire" && atire_index_) {
        atire_index_->score(query, std::span<float>{full});
        recipe_label = "Bm25Atire";
    } else if (arm_name == "keyphrase" && strategy_router_ && !strategies_.empty()) {
        // Use the KeyphraseStrategy (#1) from the strategy router pool.
        simeon::AdapterEvidence ev;
        simeon::QueryProfile profile;
        std::vector<simeon::RetrievalStrategy*> pool;
        pool.reserve(strategies_.size());
        for (const auto& s : strategies_)
            pool.push_back(s.get());
        // Route to Keyphrase strategy directly (index 1 in the pool).
        auto& kp = (pool.size() > 1) ? pool[1] : pool[0];
        kp->score_indexed(query, 0, ev, std::span<float>{full});
        recipe_label = "Keyphrase";
    } else if (arm_name == "lead_field" && strategy_router_ && strategies_.size() > 2) {
        simeon::AdapterEvidence ev;
        auto& lead = strategies_[2];
        lead->score_indexed(query, 0, ev, std::span<float>{full});
        recipe_label = "LeadField";
    } else if (arm_name == "sab_smooth_rm3_adaptive" || arm_name == "sab_smooth_rm3_diverse") {
        return Error{ErrorCode::InvalidArgument,
                     "Simeon RM3 bandit arms were retired; use sab_smooth, keyphrase, "
                     "lead_field, bm25_variants_rrf, or atire"};
    } else {
        // Unrecognized or unavailable arm: fall back to plain SAB.
        index_->score(query, std::span<float>{full});
    }

    // Blend concept scores when available.
    if (concept_index_ && cfg_.concept_weight > 0.0f) {
        YAMS_ZONE_SCOPED_N("simeon::concept_blend");
        concept_index_->blend_into(query, std::span<float>{full}, cfg_.concept_weight);
    }

    RescoreDecision decision;
    decision.recipe_name = recipe_label;
    if (candidate_doc_ids.data() == index_to_doc_id_.data() &&
        candidate_doc_ids.size() == index_to_doc_id_.size()) {
        // The bandit scratch is thread-local and reused: the session must own a copy.
        decision.scores = full;
        for (auto& score : decision.scores) {
            if (!std::isfinite(score)) {
                score = 0.0f;
            }
        }
        return decision;
    }
    decision.scores.reserve(candidate_doc_ids.size());
    for (auto id : candidate_doc_ids) {
        const auto found = findDocIndex(id);
        if (!found) {
            decision.scores.push_back(0.0f);
            continue;
        }
        const auto di = *found;
        const float score = std::isfinite(full[di]) ? full[di] : 0.0f;
        decision.scores.push_back(score);
    }
    return decision;
}

Result<SimeonLexicalBackend::TopCandidateDecision>
SimeonLexicalBackend::searchTop(std::string_view query, std::size_t limit,
                                std::string_view arm_name) const {
    ScoreTimingScope scoreTiming(*this);
    QuerySession session(*this, query, arm_name);
    return session.searchTop(limit);
}

Result<void> SimeonLexicalBackend::QuerySession::ensureScored() {
    if (!scores_) {
        if (!backend_.ready()) {
            return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
        }
        scores_.emplace([&]() -> Result<RescoreDecision> {
            if (!arm_.empty()) {
                return backend_.scoreBanditRouted(query_, arm_, backend_.index_to_doc_id_);
            }
            if (backend_.hasStrategyRouter()) {
                return backend_.scoreStrategyRouted(query_, backend_.index_to_doc_id_);
            }
            return backend_.scoreRouted(query_, backend_.index_to_doc_id_);
        }());
    }
    if (!scores_->has_value()) {
        return scores_->error();
    }
    return {};
}

Result<SimeonLexicalBackend::RescoreDecision>
SimeonLexicalBackend::QuerySession::score(std::span<const std::int64_t> documentIds) {
    auto scored = ensureScored();
    if (!scored) {
        return scored.error();
    }
    RescoreDecision result;
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    result.recipe_name = scores_->value().recipe_name;
    result.scores.reserve(documentIds.size());
    for (const auto id : documentIds) {
        const auto found = backend_.findDocIndex(id);
        result.scores.push_back(
            !found ? 0.0F
                   // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                   : scores_->value().scores[*found]);
    }
    return result;
}

Result<SimeonLexicalBackend::TopCandidateDecision>
SimeonLexicalBackend::QuerySession::searchTop(std::size_t limit) {
    if (!backend_.ready()) {
        return Error{ErrorCode::NotInitialized, "SimeonLexicalBackend: not ready"};
    }

    TopCandidateDecision out;
    const auto& index_to_doc_id_ = backend_.index_to_doc_id_;
    if (limit == 0 || index_to_doc_id_.empty()) {
        return out;
    }

    auto scored = ensureScored();
    if (!scored) {
        return scored.error();
    }

    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    out.recipe_name = scores_->value().recipe_name;
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    const auto& scores = scores_->value().scores;
    if (scores.size() != index_to_doc_id_.size()) {
        return Error{ErrorCode::InternalError, "SimeonLexicalBackend: direct score size mismatch"};
    }

    std::vector<std::size_t> order(scores.size());
    std::iota(order.begin(), order.end(), std::size_t{0});
    const std::size_t topN = std::min(limit, order.size());
    std::partial_sort(order.begin(), order.begin() + static_cast<std::ptrdiff_t>(topN), order.end(),
                      [&](std::size_t lhs, std::size_t rhs) {
                          const float left = std::isfinite(scores[lhs]) ? scores[lhs] : 0.0f;
                          const float right = std::isfinite(scores[rhs]) ? scores[rhs] : 0.0f;
                          if (left != right) {
                              return left > right;
                          }
                          return index_to_doc_id_[lhs] < index_to_doc_id_[rhs];
                      });

    out.candidates.reserve(topN);
    for (std::size_t i = 0; i < topN; ++i) {
        const std::size_t idx = order[i];
        const float score = std::isfinite(scores[idx]) ? scores[idx] : 0.0f;
        if (score <= 0.0f) {
            continue;
        }
        out.candidates.push_back(
            TopCandidate{.document_id = index_to_doc_id_[idx], .score = score});
    }
    return out;
}

void SimeonLexicalBackend::clearScoreCache() {
    std::lock_guard<std::mutex> lock(score_cache_mutex_);
    score_cache_list_.clear();
    score_cache_map_.clear();
}

} // namespace yams::search
