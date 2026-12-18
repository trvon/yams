#pragma once

#include <yams/core/cpp23_features.hpp>

#include <atomic>
#include <memory>
#include <utility>

namespace yams::daemon {

// Zero-copy publication of immutable snapshots for read-mostly daemon hot paths.
template <typename Snapshot> class AtomicSnapshotRegistry {
public:
    using SnapshotType = Snapshot;

    static AtomicSnapshotRegistry& instance() {
        static AtomicSnapshotRegistry registry;
        return registry;
    }

    void set(std::shared_ptr<const Snapshot> snap) {
        snap_.store(std::move(snap), std::memory_order_release);
    }

    std::shared_ptr<const Snapshot> get() const { return snap_.load(std::memory_order_acquire); }

private:
    AtomicSnapshotRegistry() = default;

    yams::features::AtomicSharedPtr<const Snapshot> snap_;
};

} // namespace yams::daemon
