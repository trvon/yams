// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/types.h>

#include <boost/asio/any_io_executor.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>

namespace yams::daemon {

class VectorSystemManager;
class VectorIndexCoordinator;
struct StateComponent;

} // namespace yams::daemon

namespace yams::daemon {

class CheckpointManager {
public:
    struct Config {
        std::chrono::seconds checkpoint_interval{300};
        size_t vector_index_insert_threshold{1000};
        std::filesystem::path data_dir;
        bool checkpoint_wal_on_stop{true};
    };

    struct Dependencies {
        VectorSystemManager* vectorSystemManager{nullptr};
        VectorIndexCoordinator* vectorIndexCoordinator{nullptr};
        StateComponent* state{nullptr};
        std::function<Result<void>()> checkpointWal;
        std::function<Result<void>()> checkpointWalTruncate;
        boost::asio::any_io_executor executor;
        std::shared_ptr<std::atomic<bool>> stopRequested;
    };

    struct Stats {
        std::atomic<uint64_t> vector_checkpoints{0};
        std::atomic<uint64_t> wal_checkpoints{0};
        std::atomic<uint64_t> checkpoint_errors{0};
        std::atomic<uint64_t> last_vector_checkpoint_epoch{0};
        std::atomic<size_t> last_vector_insert_count{0};
    };

    explicit CheckpointManager(Config config, Dependencies deps);
    ~CheckpointManager();

    CheckpointManager(const CheckpointManager&) = delete;
    CheckpointManager& operator=(const CheckpointManager&) = delete;
    CheckpointManager(CheckpointManager&&) = delete;
    CheckpointManager& operator=(CheckpointManager&&) = delete;

    void start();
    void stop();

    bool isRunning() const noexcept { return running_.load(std::memory_order_acquire); }

    bool checkpointNow();

    uint64_t vectorCheckpointCount() const {
        return stats_.vector_checkpoints.load(std::memory_order_relaxed);
    }
    uint64_t checkpointErrorCount() const {
        return stats_.checkpoint_errors.load(std::memory_order_relaxed);
    }
    uint64_t lastVectorCheckpointEpoch() const {
        return stats_.last_vector_checkpoint_epoch.load(std::memory_order_relaxed);
    }

private:
    bool isStopRequested() const noexcept;
    void launchCheckpointLoop();

    bool checkpointVectorIndex();
    bool checkpointWal();
    bool checkpointVectorWal();

    Config config_;
    Dependencies deps_;
    Stats stats_;
    std::atomic<bool> running_{false};
    std::atomic<bool> stopSignaled_{false};
    // Path 1b fix: run the periodic checkpoint on a dedicated thread rather
    // than on Dependencies::executor. Under heavy ingest the shared executor's
    // thread pool saturates and an asio timer completion never gets picked up;
    // the result is that no WAL checkpoint ever fires during bulk ingest.
    std::thread checkpointThread_;
    std::mutex cvMutex_;
    std::condition_variable cv_;
};

} // namespace yams::daemon
