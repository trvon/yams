// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors
//
// Regression coverage for Slice 2: grep admission concurrency under Balanced profile and
// ResourceGovernor pressure throttling.
//
// Before the fix, TuneAdvisor::grepInflightLimit() returned 1 under Balanced, serializing all
// concurrent agent greps even when WorkCoordinator had plenty of worker threads. After the fix,
// grepInflightLimit() scales with workCoordinatorThreads() (at least 2 on Balanced) while
// ResourceGovernor::maxGrepConcurrency() throttles back to 1 under Emergency pressure.

#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store_builder.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <boost/asio.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>

using namespace std::chrono_literals;
using namespace yams;
using namespace yams::daemon;

namespace {

std::shared_ptr<api::IContentStore> makeTempContentStore(const std::filesystem::path& dir) {
    std::filesystem::create_directories(dir);
    auto storeRes = api::ContentStoreBuilder()
                        .withStoragePath(dir)
                        .withChunkSize(65536)
                        .withCompression(false)
                        .withDeduplication(true)
                        .build();
    REQUIRE(storeRes.has_value());
    return std::shared_ptr<api::IContentStore>(std::move(storeRes).value());
}

std::shared_ptr<metadata::ConnectionPool> grepAdmissionTestPool() {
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

// Blocks on findDocumentsByTags(), the first MetadataRepository call on the tagged grep path,
// so we can deterministically prove multiple GrepRequests execute concurrently.
class BlockingGrepMetadataRepository final : public metadata::MetadataRepository {
public:
    BlockingGrepMetadataRepository() : metadata::MetadataRepository(*grepAdmissionTestPool()) {}

    Result<std::vector<metadata::DocumentInfo>>
    findDocumentsByTags(const std::vector<std::string>& /*tags*/, bool /*matchAll*/) override {
        std::unique_lock<std::mutex> lk(mu_);
        const auto nowActive = ++active_;
        if (nowActive > peakActive_) {
            peakActive_ = nowActive;
        }
        cv_.notify_all();
        cv_.wait(lk, [&] { return releaseRequested_; });
        --active_;
        return std::vector<metadata::DocumentInfo>{};
    }

    bool waitUntilActive(std::size_t count, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, timeout, [&] { return active_ >= count; });
    }

    std::size_t peakActive() {
        std::lock_guard<std::mutex> lk(mu_);
        return peakActive_;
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
    std::size_t active_{0};
    std::size_t peakActive_{0};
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

class ProfileAndGovernorGuard {
public:
    explicit ProfileAndGovernorGuard(TuneAdvisor::Profile profile)
        : prevProfile_(TuneAdvisor::tuningProfile()), prevHw_(TuneAdvisor::hardwareConcurrency()) {
        TuneAdvisor::setTuningProfile(profile);
        TuneAdvisor::setHardwareConcurrencyForTests(8);
        ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                              std::chrono::steady_clock::now());
        ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Normal);
    }
    ~ProfileAndGovernorGuard() {
        TuneAdvisor::setHardwareConcurrencyForTests(prevHw_);
        TuneAdvisor::setTuningProfile(prevProfile_);
        ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                              std::chrono::steady_clock::now());
        ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Normal);
    }

private:
    TuneAdvisor::Profile prevProfile_;
    unsigned prevHw_;
};

} // namespace

TEST_CASE("Grep admission: Balanced profile runs concurrent greps in parallel",
          "[daemon][grep][admission][concurrency]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    ProfileAndGovernorGuard guard(TuneAdvisor::Profile::Balanced);

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    state.readiness.contentStoreReady.store(true, std::memory_order_release);
    state.readiness.metadataRepoReady.store(true, std::memory_order_release);

    auto tempDir = std::filesystem::temp_directory_path() /
                   ("yams_grep_adm_bal_" +
                    std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    auto store = makeTempContentStore(tempDir);

    auto repo = std::make_shared<BlockingGrepMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.__test_setContentStore(store);

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);

    constexpr std::size_t kGrepCount = 2;
    std::mutex doneMutex;
    std::condition_variable doneCv;
    std::size_t grepResponses{0};

    ScopeExit cleanup([&] {
        repo->release();
        serviceManager.shutdown();
        std::error_code ec;
        std::filesystem::remove_all(tempDir, ec);
    });

    for (std::size_t i = 0; i < kGrepCount; ++i) {
        boost::asio::co_spawn(
            serviceManager.getCliExecutor(),
            [&dispatcher, &doneMutex, &doneCv, &grepResponses,
             i]() -> boost::asio::awaitable<void> {
                GrepRequest req;
                req.pattern = "needle-" + std::to_string(i);
                req.filterTags = {"blockme"};
                req.matchAllTags = true;
                auto resp = co_await dispatcher.dispatch(
                    Request{std::in_place_type<GrepRequest>, std::move(req)});
                {
                    std::lock_guard<std::mutex> lk(doneMutex);
                    if (std::holds_alternative<GrepResponse>(resp)) {
                        ++grepResponses;
                    }
                }
                doneCv.notify_one();
                co_return;
            },
            boost::asio::detached);
    }

    // Both greps must enter simultaneously; with the old Balanced limit of 1, the second grep
    // would block in acquireBoundedAdmission until the first released.
    REQUIRE(repo->waitUntilActive(kGrepCount, 2s));
    CHECK(repo->peakActive() >= kGrepCount);

    repo->release();
    {
        std::unique_lock<std::mutex> lk(doneMutex);
        REQUIRE(doneCv.wait_for(lk, 5s, [&] { return grepResponses == kGrepCount; }));
    }
    CHECK(state.stats.grepRequestsActive.load(std::memory_order_acquire) == 0);

    serviceManager.shutdown();
    SUCCEED();
}

TEST_CASE("Grep admission: Emergency pressure throttles concurrent grep to 1",
          "[daemon][grep][admission][concurrency]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    ProfileAndGovernorGuard guard(TuneAdvisor::Profile::Balanced);

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    // Apply after ServiceManager construction because ServiceManager resets TuneAdvisor overrides
    // during config bootstrap.
    const auto prevWaitMs = TuneAdvisor::grepAdmissionWaitMs();
    TuneAdvisor::setGrepAdmissionWaitMs(50);
    ScopeExit restoreWait([prevWaitMs] { TuneAdvisor::setGrepAdmissionWaitMs(prevWaitMs); });

    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Emergency,
                                                          std::chrono::steady_clock::now());
    ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Emergency);

    state.readiness.contentStoreReady.store(true, std::memory_order_release);
    state.readiness.metadataRepoReady.store(true, std::memory_order_release);

    auto tempDir = std::filesystem::temp_directory_path() /
                   ("yams_grep_adm_emg_" +
                    std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    auto store = makeTempContentStore(tempDir);

    auto repo = std::make_shared<BlockingGrepMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.__test_setContentStore(store);

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);

    std::mutex doneMutex;
    std::condition_variable doneCv;
    bool firstDone{false};

    ScopeExit cleanup([&] {
        repo->release();
        serviceManager.shutdown();
        std::error_code ec;
        std::filesystem::remove_all(tempDir, ec);
    });

    boost::asio::co_spawn(
        serviceManager.getCliExecutor(),
        [&dispatcher, &doneMutex, &doneCv, &firstDone]() -> boost::asio::awaitable<void> {
            GrepRequest req;
            req.pattern = "emergency-first";
            req.filterTags = {"blockme"};
            req.matchAllTags = true;
            (void)co_await dispatcher.dispatch(
                Request{std::in_place_type<GrepRequest>, std::move(req)});
            {
                std::lock_guard<std::mutex> lk(doneMutex);
                firstDone = true;
            }
            doneCv.notify_one();
            co_return;
        },
        boost::asio::detached);

    REQUIRE(ResourceGovernor::instance().maxGrepConcurrency() == 1);
    REQUIRE(TuneAdvisor::grepAdmissionWaitMs() == 50);

    REQUIRE(repo->waitUntilActive(1, 2s));

    auto secondRespPromise = std::make_shared<std::promise<Response>>();
    auto secondRespFuture = secondRespPromise->get_future();
    boost::asio::co_spawn(
        serviceManager.getCliExecutor(),
        [&dispatcher, secondRespPromise]() -> boost::asio::awaitable<void> {
            GrepRequest req;
            req.pattern = "emergency-second";
            req.filterTags = {"blockme"};
            req.matchAllTags = true;
            auto resp = co_await dispatcher.dispatch(
                Request{std::in_place_type<GrepRequest>, std::move(req)});
            secondRespPromise->set_value(std::move(resp));
            co_return;
        },
        boost::asio::detached);

    REQUIRE(secondRespFuture.wait_for(2s) == std::future_status::ready);
    auto secondResp = secondRespFuture.get();
    REQUIRE(std::holds_alternative<ErrorResponse>(secondResp));
    CHECK(std::get<ErrorResponse>(secondResp).code == ErrorCode::ResourceExhausted);
    CHECK(repo->peakActive() == 1);

    repo->release();
    {
        std::unique_lock<std::mutex> lk(doneMutex);
        REQUIRE(doneCv.wait_for(lk, 5s, [&] { return firstDone; }));
    }

    serviceManager.shutdown();
    SUCCEED();
}
