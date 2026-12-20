// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors
//
// Regression coverage for Slice 1: search execution must not pin the RequestExecutor threads.
//
// hybridSearch()/metadataSearch() (and the hash/path lookup, snippet hydration, extract-scope,
// relation enrichment, and recordQuery phases) run synchronously on the coroutine's thread.
// Before the fix, RequestDispatcher::handleSearchRequest called searchService->search() directly
// on the RequestExecutor (default searchConcurrencyLimit threads), so a handful of slow searches
// could pin every IPC request thread and starve status/list/get/cat/graph.
//
// After the fix, handleSearchRequest hops the whole search() coroutine onto the dedicated search
// runtime pool (SearchEngineManager::runtimeExecutor_, the "yams-search-" threads), so
// RequestExecutor stays free to serve control requests.

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <boost/asio.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>

using namespace std::chrono_literals;
using namespace yams;
using namespace yams::daemon;

namespace {

std::shared_ptr<metadata::ConnectionPool> searchOffloadTestPool() {
    static std::shared_ptr<metadata::ConnectionPool> pool = [] {
        metadata::ConnectionPoolConfig cfg{};
        cfg.enableWAL = false;
        cfg.enableForeignKeys = false;
        auto p = std::make_shared<metadata::ConnectionPool>(":memory:", cfg);
        (void)p->initialize();
        return p;
    }();
    return pool;
}

// Blocks on findDocumentsByTags(), the first MetadataRepository call on the tagged metadata-search
// path, so a dispatched SearchRequest deterministically occupies its executor until released.
class BlockingSearchMetadataRepository final : public metadata::MetadataRepository {
public:
    BlockingSearchMetadataRepository() : metadata::MetadataRepository(*searchOffloadTestPool()) {}

    Result<std::vector<metadata::DocumentInfo>>
    findDocumentsByTags(const std::vector<std::string>& /*tags*/, bool /*matchAll*/) override {
        std::unique_lock<std::mutex> lk(mu_);
        entered_.fetch_add(1, std::memory_order_acq_rel);
        cv_.notify_all();
        cv_.wait(lk, [&] { return releaseRequested_; });
        return std::vector<metadata::DocumentInfo>{};
    }

    bool waitUntilEntered(std::size_t count, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, timeout,
                            [&] { return entered_.load(std::memory_order_acquire) >= count; });
    }

    void release() {
        {
            std::lock_guard<std::mutex> lk(mu_);
            releaseRequested_ = true;
        }
        cv_.notify_all();
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::atomic<std::size_t> entered_{0};
    bool releaseRequested_{false};
};

template <typename Fn> class ScopeExit {
public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ~ScopeExit() { fn_(); }

    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;

private:
    Fn fn_;
};

// RAII reset of a TuneAdvisor thread-count override.
class ThreadCountOverride {
public:
    ThreadCountOverride(uint32_t requestThreads, uint32_t searchThreads) {
        TuneAdvisor::setRequestExecutorThreads(requestThreads);
        TuneAdvisor::setSearchRuntimeThreads(searchThreads);
    }
    ~ThreadCountOverride() {
        TuneAdvisor::setRequestExecutorThreads(0);
        TuneAdvisor::setSearchRuntimeThreads(0);
    }
};

} // namespace

TEST_CASE("Search offload: blocked searches do not starve RequestExecutor status",
          "[daemon][search][offload][concurrency]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    // Two RequestExecutor threads == the number of dispatched searches: without the offload, both
    // searches pin every RequestExecutor thread and status cannot be served.
    ThreadCountOverride threadOverride{/*requestThreads=*/2, /*searchThreads=*/2};

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    // Surface the test repository as ready so RequestDispatcher::dispatch passes the readiness
    // gate; searchEngineReady stays false to force the metadata search path.
    state.readiness.contentStoreReady.store(true, std::memory_order_release);
    state.readiness.metadataRepoReady.store(true, std::memory_order_release);
    state.readiness.searchEngineReady.store(false, std::memory_order_release);

    auto repo = std::make_shared<BlockingSearchMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);

    constexpr std::size_t kSearchCount = 2;
    std::mutex doneMutex;
    std::condition_variable doneCv;
    std::size_t searchResponses{0}; // guarded by doneMutex

    // Declared after every coroutine-captured local so it runs FIRST on unwind: it releases the
    // blocking repo and joins the search/status coroutines via shutdown() before dispatcher, repo,
    // or the captured mutex/condition_variable/atomics are destroyed.
    ScopeExit cleanup([&] {
        repo->release();
        serviceManager.shutdown();
    });

    for (std::size_t i = 0; i < kSearchCount; ++i) {
        boost::asio::co_spawn(
            serviceManager.getCliExecutor(),
            [&dispatcher, &doneMutex, &doneCv, &searchResponses,
             i]() -> boost::asio::awaitable<void> {
                SearchRequest req;
                req.query = "blocked-search-" + std::to_string(i);
                req.tags = {"blockme"};
                req.matchAllTags = true;
                auto resp = co_await dispatcher.dispatch(
                    Request{std::in_place_type<SearchRequest>, std::move(req)});
                {
                    std::lock_guard<std::mutex> lk(doneMutex);
                    if (std::holds_alternative<SearchResponse>(resp)) {
                        ++searchResponses;
                    }
                }
                doneCv.notify_one();
                co_return;
            },
            boost::asio::detached);
    }

    REQUIRE(repo->waitUntilEntered(kSearchCount, 5s));

    // Dispatch a status request while both searches are still blocked. Post-fix it must complete
    // promptly because search no longer occupies the RequestExecutor threads.
    auto statusDone = std::make_shared<std::promise<bool>>();
    auto statusFuture = statusDone->get_future();
    boost::asio::co_spawn(
        serviceManager.getCliExecutor(),
        [&dispatcher, statusDone]() -> boost::asio::awaitable<void> {
            auto resp = co_await dispatcher.dispatch(
                Request{std::in_place_type<StatusRequest>, StatusRequest{}});
            statusDone->set_value(std::holds_alternative<StatusResponse>(resp));
            co_return;
        },
        boost::asio::detached);

    REQUIRE(statusFuture.wait_for(2s) == std::future_status::ready);
    REQUIRE(statusFuture.get());

    // Release the searches and wait deterministically for all of them to complete.
    repo->release();
    {
        std::unique_lock<std::mutex> lk(doneMutex);
        REQUIRE(doneCv.wait_for(lk, 5s, [&] { return searchResponses == kSearchCount; }));
    }
    REQUIRE(serviceManager.getSearchLoadMetrics().active == 0);

    serviceManager.shutdown();
    SUCCEED();
}
