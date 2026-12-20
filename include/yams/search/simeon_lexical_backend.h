#pragma once

#include <yams/compat/thread_stop_compat.h>
#include <yams/core/types.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace simeon {
class Bm25Index;
class ConceptIndex;
class Encoder;
class PmiEmbeddings;
class QueryRouter;
struct RouterConfig;
enum class Recipe : std::uint8_t;
class RetrievalStrategy;
class StrategyRouter;
class TextAdapter;
struct QueryProfile;
struct SemanticFragment;
} // namespace simeon

namespace yams::metadata {
class MetadataRepository;
}

namespace yams::search {

// In-memory simeon lexical / fragment-geometry reranker over the FTS5 candidate
// pool. Wraps simeon::Bm25Index plus optional PMI fragment geometry so the
// SearchEngine can rescore FTS5 hits with simeon's strongest training-free
// sparse retrieval stack.
//
// Activation is bundled with the existing simeon embedding opt-in:
// SearchEngine instantiates this only when
// ConfigResolver::resolveEmbeddingBackend() == "simeon". When simeon is off
// or build() has not completed, score() is a no-op and SearchEngine falls
// back to FTS5 BM25, byte-identical to pre-integration behavior.
//
// When `Config::router_enabled` is true, the backend additionally builds
// the Atire variant and exposes scoreRouted(), which picks between Atire
// and SabSmooth per-query via simeon::QueryRouter using the passE preset
// by default.
//
// Default is router_enabled=false. Rationale: simeon's own three-corpus
// evaluation.
// shows SAB-smooth γ=5 alone is within ~1.8 nDCG@10 points of the
// dual-build router on scifact, ties it on NFCorpus, and trails by 0.006
// on FiQA — for roughly 2× the BM25 steady-state memory. The dual-build
// is kept as an opt-in for callers who want the marginal lift.
class SimeonLexicalBackend {
public:
    enum class Variant : std::uint8_t {
        Atire,     // Robertson BM25 — matches FTS5 semantics, debug/diff aid
        SabSmooth, // SubwordAwareBackoff γ=5 — "best of simeon" default
    };

    enum class FragmentEncoderProfile : std::uint8_t {
        CorpusPmi,
        FixedHash384,
    };

    struct RouterPreset {
        // passE_scq0_clar3 — the shippable router config from simeon's BEIR
        // bench. NFCorpus +0.009 nDCG@10 vs single-variant SAB; ties MiniLM.
        // Keep the product default aligned with recorded benchmark evidence.
        float oov_threshold = 0.0f;
        float high_idf_threshold = 3.0f;
        std::uint32_t cascade_min_terms = 4u;
        float cascade_max_idf = 5.0f;
        float atire_min_scq = 0.0f;
        float atire_max_clarity = 3.0f;
    };

    struct Config {
        Variant variant = Variant::SabSmooth;
        float subword_gamma = 5.0f;
        std::size_t max_corpus_docs = 200'000;
        // Hard cap on raw corpus text bytes scanned into the in-memory simeon
        // lexical build. When exceeded, yams stays on FTS5-only instead of
        // attempting an unbounded in-memory lexical index build.
        // Real default is computed by ResourceGovernor::recommendLexicalCorpusBytes()
        // which scales with the daemon memory budget; 256 MiB is the floor used
        // when the governor is disabled or unavailable.
        std::size_t max_corpus_bytes = 256ULL * 1024ULL * 1024ULL;
        // Cap on the live heap of the in-memory BM25 indexes (primary plus
        // Atire), as counted by simeon::Bm25Index::memory_bytes(). When
        // reached, the build stops and yams stays on FTS5 only.
        // Real default is ResourceGovernor::recommendLexicalIndexBytes(),
        // supplied through index_budget_provider; 256 MiB is the floor used
        // without one.
        std::size_t max_index_bytes = 256ULL * 1024ULL * 1024ULL;
        // Re-reads the index budget during the build (every 256
        // docs), so a pressure rise reaches a running build; the grant only
        // shrinks mid-build. The daemon wires this to the ResourceGovernor.
        // Empty keeps max_index_bytes fixed.
        std::function<std::size_t()> index_budget_provider;
        // Chunk very large documents into a small number of evenly spaced
        // windows before feeding them into the in-memory simeon lexical
        // enhancement stack. This bounds char-ngram / fragment build pressure
        // without affecting the FTS5 full-text index.
        std::size_t build_doc_chunk_bytes = 16ULL * 1024ULL;
        std::size_t build_doc_max_chunks = 4;
        bool router_enabled = false;
        RouterPreset router_preset{};

        // Enable the new simeon strategy-routing framework (retrieval_strategy.hpp).
        // When true, replaces per-query QueryRouter selection with an EntropyRouter
        // that chooses among BM25, Keyphrase, and LeadField strategies based on
        // query BM25-score entropy. Requires router_enabled=false (they conflict).
        bool strategy_router_enabled = false;

        // When true, build both SabSmooth and Atire BM25 variants and RRF-fuse
        // their rankings instead of routing to a single variant. Shown to
        // improve nDCG@10 by +0.009 on NFCorpus in simeon benchmarks.
        bool bm25_variants_rrf = false;

        // Fragment-geometry reranking. OFF by default: the corpus-PMI PHSS arm
        // lost to plain SAB/lead-field retrieval, while the deterministic
        // fixed-hash arm has mixed corpus-specific holdout results. Opt-in for
        // controlled experiments; scoreRouted() remains quality-router gated.
        bool fragment_geometry_enabled = false;
        // CorpusPmi preserves the existing corpus-adaptive 32-dimensional
        // encoder. FixedHash384 is Simeon's deterministic `simeon-v1-384`
        // identity (4096-dimensional sketch + Achlioptas projection).
        FragmentEncoderProfile fragment_encoder_profile = FragmentEncoderProfile::CorpusPmi;
        std::size_t fragment_geometry_min_corpus_docs = 1000;
        // Fragment geometry is bounded separately from the lexical build. The
        // builder keeps only a bounded PMI sample in memory, then streams a
        // second pass to build fragment vectors/doc signatures for at most the
        // first `fragment_geometry_max_docs` docs and `fragment_geometry_max_corpus_bytes`
        // bytes. Remaining docs stay lexical-only.
        std::size_t fragment_geometry_max_docs = 20'000;
        std::size_t fragment_geometry_max_corpus_bytes = 64ULL * 1024ULL * 1024ULL;
        std::size_t fragment_geometry_pmi_sample_docs = 8192;
        std::size_t fragment_geometry_pmi_sample_bytes = 32ULL * 1024ULL * 1024ULL;
        std::uint32_t fragment_build_top_sentences = 6;
        std::uint32_t fragment_build_signature_terms = 8;

        // PMI-based concept mining: discovers word-bigram concepts from the
        // corpus at finalize time and blends them into BM25 scores at query
        // time. Training-free; enabled by default for prose corpora.
        bool concept_mining_enabled = false;
        float concept_weight = 0.5f;
        std::uint32_t concept_max_concepts = 200'000;
        // Hard cap on retained indexed text bytes held in RAM for concept mining.
        // Concept mining is also skipped gracefully whenever live BM25 index bytes
        // plus retained text bytes would exceed max_index_bytes (or the dynamic
        // index_budget_provider grant). 0 disables the standalone cap and bounds
        // concept mining solely by the index memory grant.
        std::size_t max_concept_corpus_bytes = 128ULL * 1024ULL * 1024ULL;

        // Reserved for backend-owned bandit flows. Normal SearchEngine bandit
        // routing is controlled per request by SearchEngineConfig::simeonBanditArm.
        // Direct scoreBanditRouted() calls are available whenever the backend is
        // ready and receive an explicit arm name from the caller.
        bool bandit_arm_enabled = false;

        // Hot-term score cache: memoizes full-corpus BM25 score vectors for
        // frequently repeated queries. When set >0, up to this many queries
        // are cached. Default 0 (disabled). Typical: 64 for interactive use,
        // 0 for bulk evaluation.
        std::size_t score_cache_entries = 0;
    };

    explicit SimeonLexicalBackend(Config cfg);
    ~SimeonLexicalBackend();

    SimeonLexicalBackend(const SimeonLexicalBackend&) = delete;
    SimeonLexicalBackend& operator=(const SimeonLexicalBackend&) = delete;

    // Kick off a background rebuild from the current document corpus.
    // Returns immediately; ready() flips to true when the thread finishes.
    // Safe to call once per backend instance; a second call while the
    // first is in flight is a no-op.
    Result<void> buildAsync(std::shared_ptr<metadata::MetadataRepository> repo);

    // Ask an in-flight build to stop at its next document boundary without joining it, and make
    // later buildAsync() calls no-ops. Called when the daemon begins shutting down so the build
    // thread has exited by the time the owning engine is destroyed. Thread-safe; idempotent.
    // Steps inside simeon itself (BM25 finalize, concept mining, PMI learning) are not
    // interruptible and finish before the stop is observed.
    void requestStop() noexcept { stopRequested_.store(true, std::memory_order_release); }

    bool ready() const noexcept { return ready_.load(std::memory_order_acquire); }
    bool building() const noexcept { return building_.load(std::memory_order_acquire); }
    bool hasStrategyRouter() const noexcept { return strategy_router_ != nullptr; }
    std::size_t doc_count() const noexcept { return doc_count_; }
    bool concept_mining_enabled() const noexcept { return cfg_.concept_mining_enabled; }
    std::uint32_t concept_count() const noexcept;
    const Config& config() const noexcept { return cfg_; }
    bool fragmentGeometryReady() const noexcept {
        // The build worker replaces these non-atomic fields before publishing ready_.
        // Readers must not inspect them until its one-shot publication completes.
        return ready() && !building() && fragment_encoder_ != nullptr && !doc_frags_.empty();
    }
    // Empty for corpus-trained PMI because that space requires an artifact
    // fingerprint before it can participate in a construction-bound proof.
    [[nodiscard]] std::string fragmentEmbeddingSpaceIdentity() const;

    // Rescore an FTS5 candidate pool. Runs the full-corpus
    // simeon::Bm25Index::score() internally and projects to the requested
    // subset. Returns one float per candidate_doc_id, same order; missing
    // doc_ids (not present in the simeon index) get 0.0f.
    Result<std::vector<float>> score(std::string_view query,
                                     std::span<const std::int64_t> candidate_doc_ids) const;

    struct RescoreDecision {
        // Short recipe label: "Bm25Atire" | "Bm25SabSmooth" | "CascadeLinearAlpha".
        // Debug-only; stash into response.debugStats["simeon_route"].
        const char* recipe_name = "Bm25SabSmooth";
        std::vector<float> scores;
    };

    struct TopCandidate {
        std::int64_t document_id = 0;
        float score = 0.0f;
    };

    struct TopCandidateDecision {
        const char* recipe_name = "Bm25SabSmooth";
        std::vector<TopCandidate> candidates;
    };

    /// Request-local, lazy scoring for one query and recipe. The backend must outlive
    /// this session and must not be rebuilt while it is in use. Sessions are not shared
    /// between threads or requests; failures are memoized as well as successful scores.
    class QuerySession {
    public:
        QuerySession(const SimeonLexicalBackend& backend, std::string_view query,
                     std::string_view arm = {})
            : backend_(backend), query_(query), arm_(arm) {}
        Result<RescoreDecision> score(std::span<const std::int64_t> documentIds);
        Result<TopCandidateDecision> searchTop(std::size_t limit);

    private:
        Result<void> ensureScored();
        const SimeonLexicalBackend& backend_;
        std::string query_;
        std::string arm_;
        std::optional<Result<RescoreDecision>> scores_;
    };

    // Router-driven rescore: computes pre-retrieval QueryFeatures, picks a
    // recipe via simeon::QueryRouter (passE preset by default), scores
    // against the selected BM25 variant. When router_enabled is false this
    // behaves exactly like score() + fixed recipe_name = config variant.
    //
    // CascadeLinearAlpha maps to the SabSmooth index at this layer; the search
    // pipeline owns the final cross-source fusion.
    Result<RescoreDecision> scoreRouted(std::string_view query,
                                        std::span<const std::int64_t> candidate_doc_ids) const;

    // Explicit fixed-hash fragment-geometry score. Unlike scoreRouted(), this never delegates
    // the query to the quality router's BM25-only arm: it evaluates the PHSS rich-coverage recipe
    // over the complete built corpus, then projects the result to candidate_doc_ids. This is an
    // experimental selector seam, not the default lexical retrieval path.
    Result<RescoreDecision>
    scoreFragmentGeometry(std::string_view query,
                          std::span<const std::int64_t> candidate_doc_ids) const;

    // Strategy-router driven rescore (new retrieval_strategy.hpp framework).
    // When strategy_router_enabled is true, uses an EntropyRouter to choose
    // among BM25, Keyphrase, and LeadField strategies per query. Falls back
    // to scoreRouted() when the strategy router is not configured.
    Result<RescoreDecision>
    scoreStrategyRouted(std::string_view query,
                        std::span<const std::int64_t> candidate_doc_ids) const;

    // Bandit-driven rescore: selects the simeon scoring recipe for `arm_name`.
    // The arm names are preset keys that map to tested (R_q, R_d, S) combos
    // from the simeon Omega search. Recognized presets include:
    //   "sab_smooth"              - plain SAB-smooth gamma=5
    //   "bm25_variants_rrf"       - RRF over SAB-smooth + ATIRE when available
    //   "atire"                   - ATIRE BM25 when available
    //   "keyphrase"               - keyphrase strategy when available
    //   "lead_field"              - lead-field strategy when available
    // Falls back to plain SAB when the arm name is unrecognized.
    // Training-free at inference: the arm name is selected by TunerMAB from
    // qrel-free proxy rewards.
    Result<RescoreDecision>
    scoreBanditRouted(std::string_view query, std::string_view arm_name,
                      std::span<const std::int64_t> candidate_doc_ids) const;

    // Generate top documents directly from the Simeon corpus. This is used for weak lexical
    // queries where FTS5 does not provide enough candidates to rescore.
    Result<TopCandidateDecision> searchTop(std::string_view query, std::size_t limit,
                                           std::string_view arm_name = {}) const;

    /// Number of score cache hits since last reset.
    [[nodiscard]] std::uint64_t scoreCacheHits() const noexcept {
        return score_cache_hits_.load(std::memory_order_relaxed);
    }

    /// Number of outermost scoring calls (score/scoreRouted/scoreBanditRouted/searchTop).
    [[nodiscard]] std::uint64_t scoreCalls() const noexcept {
        return score_calls_.load(std::memory_order_relaxed);
    }

    /// Cumulative wall time spent in outermost scoring calls, in microseconds.
    [[nodiscard]] std::uint64_t scoreMicrosTotal() const noexcept {
        return score_micros_total_.load(std::memory_order_relaxed);
    }

    /// Clear the score cache (e.g., after corpus rebuild).
    void clearScoreCache();

private:
    Config cfg_;
    std::atomic<bool> ready_{false};
    std::atomic<bool> building_{false};
    std::atomic<bool> stopRequested_{false};

    // Owning handle for the background build. compat::jthread uses native
    // std::jthread where available and falls back to an auto-joining
    // std::thread on libc++/SDK combinations that do not expose jthread.
    yams::compat::jthread build_thread_;

    // Populated by the background build thread; published once ready_ is
    // stored with release order.
    std::unique_ptr<simeon::Bm25Index>
        index_; // variant per cfg_.variant (or SabSmooth if router on)
    std::unique_ptr<simeon::Bm25Index> atire_index_; // built only when router_enabled
    std::unique_ptr<simeon::QueryRouter> router_;    // built only when router_enabled
    std::unique_ptr<simeon::PmiEmbeddings> pmi_;     // only for the CorpusPmi fragment profile
    std::unique_ptr<simeon::Encoder> fragment_encoder_;
    std::unique_ptr<simeon::ConceptIndex> concept_index_;
    std::vector<std::vector<simeon::SemanticFragment>> doc_frags_;

    // Strategy router (new retrieval_strategy.hpp framework)
    std::unique_ptr<simeon::TextAdapter> text_adapter_;
    std::vector<std::unique_ptr<simeon::RetrievalStrategy>> strategies_;
    std::unique_ptr<simeon::StrategyRouter> strategy_router_;
    // Sorted (doc_id, dense_index) pairs — single contiguous allocation instead of per-doc hash
    // map nodes. Lookups use std::lower_bound via findDocIndex().
    std::vector<std::pair<std::int64_t, std::uint32_t>> doc_id_to_index_;
    std::vector<std::int64_t> index_to_doc_id_;
    std::size_t doc_count_ = 0;

    [[nodiscard]] std::optional<std::uint32_t> findDocIndex(std::int64_t id) const noexcept;

    // Hot-query score cache: memoizes full-corpus BM25 score vectors.
    // Keyed by query string and evicted LRU when full. Access is serialized
    // with score_cache_mutex_ because score() is const but mutates cache state.
    struct ScoreCacheEntry {
        std::vector<float> scores;
        std::uint32_t concept_count = 0; // invalidated when concept index changes
    };
    mutable std::mutex score_cache_mutex_;
    mutable std::list<std::pair<std::string, ScoreCacheEntry>> score_cache_list_;
    mutable std::unordered_map<std::string,
                               std::list<std::pair<std::string, ScoreCacheEntry>>::iterator>
        score_cache_map_;
    mutable std::atomic<std::uint64_t> score_cache_hits_{0};
    mutable std::atomic<std::uint64_t> score_calls_{0};
    mutable std::atomic<std::uint64_t> score_micros_total_{0};

    struct ScoreTimingScope;
};

} // namespace yams::search
