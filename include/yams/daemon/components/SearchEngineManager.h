#pragma once

#include <atomic>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_set>
#include <vector>
#include "SearchEngineFsm.h"
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/thread_pool.hpp>
#include <yams/core/types.h> // For Result type
#include <yams/search/search_environment.hpp>

namespace yams::app::services {
class IGraphQueryService;
}

namespace yams::search {
class SearchEngine;
class SearchEngineBuilder;
} // namespace yams::search

namespace yams::metadata {
class MetadataRepository;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::vector {
class VectorDatabase;
class EmbeddingGenerator;
} // namespace yams::vector

namespace yams::embedding {
class IEmbeddingGenerator;
} // namespace yams::embedding

namespace yams::daemon {

/**
 * Phase 2.4: SearchEngineManager - Encapsulates all search engine lifecycle concerns
 *
 * Owns:
 * - SearchEngineFsm (state machine)
 * - SearchEngine pointer (actual engine)
 * - Build coordination logic (async build coroutine)
 * - Mutexes for safe concurrent access
 * - Cached snapshot for non-blocking reads
 *
 * ServiceManager delegates to this manager instead of managing engine directly.
 */
class SearchEngineManager {
public:
    struct LexicalDeltaSnapshot {
        std::uint64_t queuedEpoch{0};
        std::uint64_t publishedEpoch{0};
        std::uint64_t pendingDocs{0};
        std::uint64_t publishedDocs{0};
        std::uint64_t recentDocs{0};
    };

    SearchEngineManager();
    ~SearchEngineManager();

    // Non-copyable, non-movable
    SearchEngineManager(const SearchEngineManager&) = delete;
    SearchEngineManager& operator=(const SearchEngineManager&) = delete;

    /**
     * Build or rebuild the search engine asynchronously.
     *
     * @param metadataRepo Metadata repository dependency
     * @param vectorDatabase Vector database (required for SearchEngine)
     * @param embeddingGen Optional embedding generator (for vector search)
     * @param reason Human-readable reason for build (e.g., "user_initiated", "auto_repair")
     * @param workerExecutor Executor for blocking build operations
     * @return Awaitable that resolves to Result containing engine pointer or error
     */
    boost::asio::awaitable<Result<std::shared_ptr<yams::search::SearchEngine>>>
    buildEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                std::shared_ptr<yams::vector::VectorDatabase> vectorDatabase,
                std::shared_ptr<yams::vector::EmbeddingGenerator> embeddingGen,
                const std::string& reason, const boost::asio::any_io_executor& workerExecutor,
                bool enableSimeonLexicalBuild = true);

    /**
     * Get cached engine for non-blocking diagnostic reads.
     * Returns a shared_ptr so the engine stays alive for the caller's use
     * (raw-pointer caching raced with rebuild destruction under metrics polling).
     * Thread-safe via snapshot mutex (does NOT block on build operations).
     */
    std::shared_ptr<yams::search::SearchEngine> getCachedEngine() const;

    /**
     * Get current FSM snapshot (state, build reason, vector enabled, etc.)
     * Non-blocking, always succeeds.
     */
    SearchEngineSnapshot getSnapshot() const;

    /**
     * Get shared pointer to current engine (short shared_lock on engineMutex_).
     * Prefer getCachedEngine() for high-frequency status/diagnostic reads.
     */
    std::shared_ptr<yams::search::SearchEngine> getEngine() const;

    /**
     * Set search engine from external source (e.g., during initialization).
     * Updates FSM state and cached snapshot.
     */
    void setEngine(const std::shared_ptr<yams::search::SearchEngine>& engine, bool vectorEnabled);

    /**
     * Clear any owned engine and cached snapshot during shutdown.
     */
    void clearEngine();

    /**
     * @brief Ask the current engine's background work to stop ahead of clearEngine().
     *
     * Called when shutdown begins so the simeon-lexical build thread winds down while the rest
     * of shutdown runs, instead of blocking the engine destructor in Phase 6.7.
     */
    void requestShutdown();

    /**
     * Check if engine is currently building.
     */
    bool isBuilding() const { return fsm_.isBuilding(); }

    /**
     * Check if engine is ready for queries.
     */
    bool isReady() const { return fsm_.isReady(); }

    /**
     * Check if engine is waiting for indexing to drain before rebuild.
     */
    bool isAwaitingDrain() const { return fsm_.isAwaitingDrain(); }

    /**
     * Request a search engine rebuild. If waitForDrain is true, the rebuild
     * will be deferred until indexing completes (PostIngestQueue drained).
     * Returns true if the request was accepted (not already building/awaiting).
     */
    bool requestRebuild(const std::string& reason, bool includeVector, bool waitForDrain = true) {
        SearchEngineRebuildRequestedEvent ev;
        ev.reason = reason;
        ev.includeVectorSearch = includeVector;
        ev.waitForDrain = waitForDrain;
        return fsm_.dispatch(ev);
    }

    /**
     * Signal that indexing has drained. If the FSM is in AwaitingDrain state,
     * this will trigger the deferred rebuild.
     */
    void signalIndexingDrained() { fsm_.dispatch(SearchEngineIndexingDrainedEvent{}); }

    /**
     * Configure the file path used by the adaptive SearchTuner to persist/restore
     * its EWMA state across daemon restarts. Must be called before buildEngine().
     */
    void setTunerStatePath(std::filesystem::path path) { tunerStatePath_ = std::move(path); }
    void setEmbeddingBackend(std::string backend) { embeddingBackend_ = std::move(backend); }

    void noteLexicalDeltaQueued(std::size_t documentCount = 1);
    void noteLexicalDeltaPublished(std::size_t documentCount);
    [[nodiscard]] LexicalDeltaSnapshot getLexicalDeltaSnapshot() const noexcept;
    [[nodiscard]] std::vector<std::string> getRecentLexicalDeltaHashes() const;

    /**
     * Set callback to be invoked when the FSM determines a rebuild should start.
     */
    void setRebuildCallback(SearchEngineFsm::RebuildCallback callback) {
        fsm_.setRebuildCallback(std::move(callback));
    }

    /**
     * Executor for search fanout and query embedding work. This pool is intentionally separate
     * from the ingestion/repair WorkCoordinator so synchronous search execution cannot starve
     * list/get/cat/graph/grep, and is also where `RequestDispatcher::handleSearchRequest`
     * offloads the whole search coroutine (see `stopRuntime` for shutdown ordering).
     */
    boost::asio::any_io_executor getRuntimeExecutor();

    /**
     * Stop and join the search runtime pool during daemon shutdown, before the request executor
     * and database/vector managers are destroyed. Idempotent; the destructor reuses it.
     */
    void stopRuntime();

#ifdef YAMS_TESTING
    boost::asio::any_io_executor testingRuntimeExecutor() {
        return runtimeExecutor_.get_executor();
    }
#endif
    [[nodiscard]] std::optional<std::size_t> topologyMaxClustersSnapshot() const;

private:
    struct RuntimePolicy;

    void refreshSnapshot();

    // FSM for state tracking
    SearchEngineFsm fsm_;

    // Actual search engine (guarded by engineMutex_)
    std::shared_ptr<yams::search::SearchEngine> engine_;
    mutable std::shared_mutex engineMutex_;

    // Cached snapshot for non-blocking reads (guarded by snapshotMutex_).
    // Must be shared_ptr: raw pointer UAF when rebuild drops the last owner.
    mutable std::shared_mutex snapshotMutex_;
    std::shared_ptr<yams::search::SearchEngine> cachedEngine_;

    std::atomic<std::uint64_t> lexicalDeltaQueuedEpoch_{0};
    std::atomic<std::uint64_t> lexicalDeltaPublishedEpoch_{0};
    std::atomic<std::uint64_t> lexicalDeltaPendingDocs_{0};
    std::atomic<std::uint64_t> lexicalDeltaPublishedDocs_{0};
    mutable std::mutex lexicalDeltaMutex_;
    std::vector<std::string> pendingLexicalDeltaHashes_;
    std::deque<std::string> recentLexicalDeltaOrder_;
    std::unordered_set<std::string> recentLexicalDeltaSet_;
    std::filesystem::path tunerStatePath_;
    std::string embeddingBackend_;
    yams::search::SearchEnvironmentSnapshot compatibilityEnvironment_;
    std::unique_ptr<RuntimePolicy> runtimePolicy_;

    // Search fanout and query embedding work must not share the ingestion/repair executor.
    // Blocking downstream backpressure can otherwise prevent the futures awaited by every
    // request worker from ever starting.
    boost::asio::thread_pool runtimeExecutor_;
    std::atomic<bool> runtimeStopped_{false};
};

} // namespace yams::daemon
