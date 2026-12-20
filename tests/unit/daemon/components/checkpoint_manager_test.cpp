// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later
//
// Unit tests for CheckpointManager component (PBI-090)
//
// Catch2 migration from GTest (yams-3s4 / yams-zns)

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/CheckpointManager.h>

#include <boost/asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>

using namespace yams::daemon;
using namespace std::chrono_literals;

namespace {

struct WalCheckpointRecorder {
    yams::Result<void> checkpointWal() {
        ++passiveCalls;
        return {};
    }

    yams::Result<void> checkpointWalTruncate() {
        ++truncateCalls;
        return {};
    }

    int passiveCalls{0};
    int truncateCalls{0};
};

void bindWalCallbacks(CheckpointManager::Dependencies& deps,
                      const std::shared_ptr<WalCheckpointRecorder>& recorder) {
    deps.checkpointWal = [recorder]() { return recorder->checkpointWal(); };
    deps.checkpointWalTruncate = [recorder]() { return recorder->checkpointWalTruncate(); };
}

void createSparseFile(const std::filesystem::path& path, std::uint64_t sizeBytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    REQUIRE(out.good());
    out.seekp(static_cast<std::streamoff>(sizeBytes - 1));
    const char byte = '\0';
    out.write(&byte, 1);
    REQUIRE(out.good());
}

struct CheckpointManagerFixture {
    std::shared_ptr<boost::asio::io_context> io;
    std::unique_ptr<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>
        workGuard;
    std::thread ioThread;
    std::shared_ptr<std::atomic<bool>> stopRequested;
    std::filesystem::path tempDir;

    CheckpointManagerFixture() {
        io = std::make_shared<boost::asio::io_context>();
        workGuard = std::make_unique<
            boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>(
            io->get_executor());
        ioThread = std::thread([this]() { io->run(); });

        stopRequested = std::make_shared<std::atomic<bool>>(false);

        tempDir = std::filesystem::temp_directory_path() /
                  ("yams_checkpoint_test_" +
                   std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(tempDir);
    }

    ~CheckpointManagerFixture() {
        stopRequested->store(true);
        workGuard.reset();
        io->stop();
        if (ioThread.joinable()) {
            ioThread.join();
        }

        std::error_code ec;
        std::filesystem::remove_all(tempDir, ec);
    }

    CheckpointManager::Config makeConfig(std::chrono::seconds interval = 1s) {
        CheckpointManager::Config cfg;
        cfg.checkpoint_interval = interval;
        cfg.vector_index_insert_threshold = 100;
        cfg.data_dir = tempDir;
        return cfg;
    }

    CheckpointManager::Dependencies makeDeps() {
        CheckpointManager::Dependencies deps;
        deps.vectorSystemManager = nullptr;
        deps.executor = io->get_executor();
        deps.stopRequested = stopRequested;
        return deps;
    }
};

} // namespace

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager construction and state",
                 "[daemon][components][checkpoint][catch2]") {
    auto cfg = makeConfig();
    auto deps = makeDeps();
    CheckpointManager mgr(cfg, deps);

    SECTION("initial state is not running") {
        CHECK_FALSE(mgr.isRunning());
    }

    SECTION("initial counters are zero") {
        CHECK((mgr.vectorCheckpointCount() == 0));
        CHECK((mgr.checkpointErrorCount() == 0));
    }

    SECTION("stats are initially zero") {
        CHECK((mgr.lastVectorCheckpointEpoch() == 0));
    }
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager start/stop lifecycle",
                 "[daemon][components][checkpoint][catch2]") {
    auto cfg = makeConfig(60s);
    auto deps = makeDeps();
    CheckpointManager mgr(cfg, deps);

    SECTION("start and stop work correctly") {
        CHECK_FALSE(mgr.isRunning());

        mgr.start();
        std::this_thread::sleep_for(50ms);
        CHECK(mgr.isRunning());

        mgr.stop();
        std::this_thread::sleep_for(50ms);
        CHECK_FALSE(mgr.isRunning());
    }

    SECTION("start is idempotent") {
        mgr.start();
        mgr.start();
        mgr.start();

        std::this_thread::sleep_for(50ms);
        CHECK(mgr.isRunning());

        mgr.stop();
    }

    SECTION("stop is idempotent") {
        mgr.start();
        std::this_thread::sleep_for(50ms);

        mgr.stop();
        mgr.stop();
        mgr.stop();

        CHECK_FALSE(mgr.isRunning());
    }
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager manual checkpoint",
                 "[daemon][components][checkpoint][catch2]") {
    SECTION("checkpoint with no dependencies succeeds") {
        auto cfg = makeConfig();
        auto deps = makeDeps();
        CheckpointManager mgr(cfg, deps);

        bool result = mgr.checkpointNow();
        CHECK(result);
        CHECK((mgr.vectorCheckpointCount() == 0));
        CHECK((mgr.checkpointErrorCount() == 0));
    }

    SECTION("multiple manual checkpoints work") {
        auto cfg = makeConfig();
        auto deps = makeDeps();
        CheckpointManager mgr(cfg, deps);

        for (int i = 0; i < 5; ++i) {
            CHECK(mgr.checkpointNow());
        }
        CHECK((mgr.checkpointErrorCount() == 0));
    }
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager missing WAL callbacks are a no-op",
                 "[daemon][components][checkpoint][catch2]") {
    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);
    auto cfg = makeConfig();
    auto deps = makeDeps();
    CheckpointManager mgr(cfg, deps);

    CHECK(mgr.checkpointNow());
    CHECK((mgr.checkpointErrorCount() == 0));
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager routine checkpoint is passive",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    auto cfg = makeConfig();
    auto deps = makeDeps();
    bindWalCallbacks(deps, recorder);
    CheckpointManager mgr(cfg, deps);

    CHECK(mgr.checkpointNow());

    CHECK((recorder->passiveCalls == 1));
    CHECK((recorder->truncateCalls == 0));
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager watermark falls back to bound passive callback",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);
    auto cfg = makeConfig();
    auto deps = makeDeps();
    deps.checkpointWal = [recorder]() { return recorder->checkpointWal(); };
    CheckpointManager mgr(cfg, deps);

    CHECK(mgr.checkpointNow());

    CHECK((recorder->passiveCalls == 1));
    CHECK((recorder->truncateCalls == 0));
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager watermark checkpoint truncates WAL",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);
    auto cfg = makeConfig();
    auto deps = makeDeps();
    bindWalCallbacks(deps, recorder);
    CheckpointManager mgr(cfg, deps);

    CHECK(mgr.checkpointNow());

    CHECK((recorder->passiveCalls == 0));
    CHECK((recorder->truncateCalls == 1));
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager shutdown falls back to bound passive callback",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    auto cfg = makeConfig();
    auto deps = makeDeps();
    deps.checkpointWal = [recorder]() { return recorder->checkpointWal(); };
    CheckpointManager mgr(cfg, deps);
    mgr.start();
    std::this_thread::sleep_for(50ms);

    mgr.stop();

    CHECK((recorder->passiveCalls == 1));
    CHECK((recorder->truncateCalls == 0));
}

TEST_CASE_METHOD(CheckpointManagerFixture, "CheckpointManager shutdown truncates WAL",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    auto cfg = makeConfig();
    auto deps = makeDeps();
    bindWalCallbacks(deps, recorder);
    CheckpointManager mgr(cfg, deps);
    mgr.start();
    std::this_thread::sleep_for(50ms);

    mgr.stop();

    CHECK((recorder->passiveCalls == 0));
    CHECK((recorder->truncateCalls == 1));
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager resolves WAL callbacks dynamically after late init",
                 "[daemon][components][checkpoint][catch2]") {
    std::shared_ptr<WalCheckpointRecorder> repo;
    auto cfg = makeConfig();
    auto deps = makeDeps();
    deps.checkpointWal = [&repo]() -> yams::Result<void> {
        if (!repo) {
            return {};
        }
        return repo->checkpointWal();
    };
    deps.checkpointWalTruncate = [&repo]() -> yams::Result<void> {
        if (!repo) {
            return {};
        }
        return repo->checkpointWalTruncate();
    };

    CheckpointManager mgr(cfg, deps);

    // Before metadata repo initialization: checkpointNow() safely no-ops without errors.
    CHECK(mgr.checkpointNow());
    CHECK((mgr.checkpointErrorCount() == 0));

    // Once metadata repo is populated later (matching
    // ServiceManager::initializeMetadataDatabaseAt), passive, watermark-truncate, and shutdown
    // checkpoints all dispatch to the live repo.
    repo = std::make_shared<WalCheckpointRecorder>();

    CHECK(mgr.checkpointNow());
    CHECK((repo->passiveCalls == 1));
    CHECK((repo->truncateCalls == 0));

    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);
    CHECK(mgr.checkpointNow());
    CHECK((repo->passiveCalls == 1));
    CHECK((repo->truncateCalls == 1));

    mgr.start();
    std::this_thread::sleep_for(50ms);
    mgr.stop();
    CHECK((repo->passiveCalls == 1));
    CHECK((repo->truncateCalls == 2));
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager shutdown skips WAL checkpoint when disabled in config",
                 "[daemon][components][checkpoint][catch2]") {
    auto recorder = std::make_shared<WalCheckpointRecorder>();
    auto cfg = makeConfig(60s);
    cfg.checkpoint_wal_on_stop = false;
    auto deps = makeDeps();
    bindWalCallbacks(deps, recorder);
    CheckpointManager mgr(cfg, deps);
    mgr.start();
    REQUIRE(mgr.isRunning());

    mgr.stop();

    CHECK_FALSE(mgr.isRunning());
    CHECK(recorder->passiveCalls == 0);
    CHECK(recorder->truncateCalls == 0);
}

TEST_CASE("CheckpointManager config defaults", "[daemon][components][checkpoint][catch2]") {
    CheckpointManager::Config cfg;

    CHECK(cfg.checkpoint_interval.count() == 300);
    CHECK(cfg.vector_index_insert_threshold == 1000);
    CHECK(cfg.checkpoint_wal_on_stop);
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager stop interrupts watermark TRUNCATE retries",
                 "[daemon][components][checkpoint][catch2]") {
    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);

    SECTION("stop requested during attempt 1 aborts before retry backoff") {
        std::atomic<int> truncateAttempts{0};
        std::promise<void> attempt1Entered;
        auto attempt1EnteredFuture = attempt1Entered.get_future();
        std::promise<void> releaseAttempt1;
        auto releaseAttempt1Future = releaseAttempt1.get_future().share();

        auto cfg = makeConfig(60s);
        cfg.checkpoint_wal_on_stop = false;
        auto deps = makeDeps();
        deps.checkpointWalTruncate = [&]() -> yams::Result<void> {
            const int n = truncateAttempts.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (n == 1) {
                attempt1Entered.set_value();
                releaseAttempt1Future.wait();
            }
            return yams::Error{yams::ErrorCode::DatabaseError, "database is locked"};
        };

        CheckpointManager mgr(cfg, deps);
        mgr.start();

        bool released = false;
        std::thread checkpointWorker([&]() { (void)mgr.checkpointNow(); });
        struct WorkerGuard {
            CheckpointManager& mgr;
            std::promise<void>& release;
            bool& released;
            std::thread& worker;
            ~WorkerGuard() {
                mgr.stop();
                if (!released) {
                    released = true;
                    release.set_value();
                }
                if (worker.joinable()) {
                    worker.join();
                }
            }
        } guard{mgr, releaseAttempt1, released, checkpointWorker};

        REQUIRE(attempt1EnteredFuture.wait_for(2s) == std::future_status::ready);
        const auto stopStart = std::chrono::steady_clock::now();
        mgr.stop();
        released = true;
        releaseAttempt1.set_value();
        checkpointWorker.join();
        const auto elapsed = std::chrono::steady_clock::now() - stopStart;

        CHECK(elapsed < 450ms);
        CHECK(truncateAttempts.load(std::memory_order_acquire) == 1);
        CHECK(mgr.checkpointErrorCount() == 0);
    }

    SECTION("stop wakes retry backoff sleep without waiting full delay") {
        std::atomic<int> truncateAttempts{0};
        std::promise<void> attempt2Started;
        auto attempt2StartedFuture = attempt2Started.get_future();

        auto cfg = makeConfig(60s);
        cfg.checkpoint_wal_on_stop = false;
        auto deps = makeDeps();
        deps.checkpointWalTruncate = [&]() -> yams::Result<void> {
            const int n = truncateAttempts.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (n == 2) {
                attempt2Started.set_value();
            }
            return yams::Error{yams::ErrorCode::DatabaseError, "database is locked"};
        };

        CheckpointManager mgr(cfg, deps);
        mgr.start();

        std::thread checkpointWorker([&]() { (void)mgr.checkpointNow(); });
        struct WorkerGuard {
            CheckpointManager& mgr;
            std::thread& worker;
            ~WorkerGuard() {
                mgr.stop();
                if (worker.joinable()) {
                    worker.join();
                }
            }
        } guard{mgr, checkpointWorker};

        REQUIRE(attempt2StartedFuture.wait_for(2s) == std::future_status::ready);
        // Allow attempt 2 to return and enter the 500ms retry backoff wait.
        std::this_thread::sleep_for(20ms);

        const auto stopStart = std::chrono::steady_clock::now();
        mgr.stop();
        checkpointWorker.join();
        const auto elapsed = std::chrono::steady_clock::now() - stopStart;

        CHECK(elapsed < 400ms);
        CHECK(truncateAttempts.load(std::memory_order_acquire) == 2);
        CHECK(mgr.checkpointErrorCount() == 0);
    }
}

TEST_CASE_METHOD(CheckpointManagerFixture,
                 "CheckpointManager manual checkpointNow retries TRUNCATE when not started",
                 "[daemon][components][checkpoint][catch2]") {
    constexpr std::uint64_t kWatermarkBytes = 256ULL * 1024ULL * 1024ULL;
    createSparseFile(tempDir / "yams.db-wal", kWatermarkBytes + 1);

    SECTION("succeeds on third attempt without start()") {
        std::atomic<int> truncateAttempts{0};
        auto cfg = makeConfig();
        auto deps = makeDeps();
        deps.checkpointWalTruncate = [&]() -> yams::Result<void> {
            const int n = truncateAttempts.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (n < 3) {
                return yams::Error{yams::ErrorCode::DatabaseError, "database is locked"};
            }
            return {};
        };

        CheckpointManager mgr(cfg, deps);
        CHECK_FALSE(mgr.isRunning());
        CHECK(mgr.checkpointNow());
        CHECK((truncateAttempts.load(std::memory_order_acquire) == 3));
        CHECK((mgr.checkpointErrorCount() == 0));
    }

    SECTION("exhausts all three attempts and records error when all fail") {
        std::atomic<int> truncateAttempts{0};
        auto cfg = makeConfig();
        auto deps = makeDeps();
        deps.checkpointWalTruncate = [&]() -> yams::Result<void> {
            truncateAttempts.fetch_add(1, std::memory_order_acq_rel);
            return yams::Error{yams::ErrorCode::DatabaseError, "database is locked"};
        };

        CheckpointManager mgr(cfg, deps);
        CHECK_FALSE(mgr.isRunning());
        CHECK_FALSE(mgr.checkpointNow());
        CHECK((truncateAttempts.load(std::memory_order_acquire) == 3));
        CHECK((mgr.checkpointErrorCount() == 1));
    }
}
