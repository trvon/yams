// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

#pragma once

#include <algorithm>
#include <chrono>
#include <concepts>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <boost/asio/awaitable.hpp>

namespace yams::daemon {

/// C++20/23 declarative operation registry for on-demand repair pipelines.
///
/// Replaces hardcoded operation enums, plan-builder functions, name switches,
/// and sync/async dispatch branches with dynamically registered entries ordered
/// by descending priority (tie-broken by insertion order).
template <typename ReqT, typename CtxT, typename ResultT>
requires std::move_constructible<ResultT>
class RepairOperationRegistry {
public:
    using MatchFn = std::function<bool(const ReqT&)>;
    using SyncRunFn = std::function<ResultT(CtxT&)>;
    using AsyncRunFn = std::function<boost::asio::awaitable<ResultT>(CtxT&)>;

    struct Entry {
        std::string name;
        int priority{0};
        bool enabled{true};
        MatchFn matches;
        SyncRunFn run;
        /// Optional coroutine runner used when `useAsync` is true (e.g. background RPC).
        /// Falls back to `run(ctx)` when unset.
        AsyncRunFn runAsync;
    };

    void upsert(Entry entry) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = std::find_if(entries_.begin(), entries_.end(),
                                     [&](const auto& e) { return e->name == entry.name; });
        auto ptr = std::make_shared<Entry>(std::move(entry));
        if (it != entries_.end()) {
            *it = std::move(ptr);
        } else {
            entries_.push_back(std::move(ptr));
        }
        std::stable_sort(entries_.begin(), entries_.end(),
                         [](const auto& a, const auto& b) { return a->priority > b->priority; });
    }

    bool setEnabled(std::string_view name, bool enabled) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = std::find_if(entries_.begin(), entries_.end(),
                                     [&](const auto& e) { return e->name == name; });
        if (it == entries_.end()) {
            return false;
        }
        auto copy = std::make_shared<Entry>(**it);
        copy->enabled = enabled;
        *it = std::move(copy);
        return true;
    }

    bool remove(std::string_view name) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto before = entries_.size();
        entries_.erase(std::remove_if(entries_.begin(), entries_.end(),
                                      [&](const auto& e) { return e->name == name; }),
                       entries_.end());
        return entries_.size() != before;
    }

    /// Returns a lock-free snapshot of enabled entries whose predicate matches `request`.
    [[nodiscard]] std::vector<std::shared_ptr<const Entry>> plan(const ReqT& request) const {
        std::vector<std::shared_ptr<const Entry>> snapshot;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            snapshot.reserve(entries_.size());
            for (const auto& entry : entries_) {
                if (entry->enabled) {
                    snapshot.push_back(entry);
                }
            }
        }
        std::vector<std::shared_ptr<const Entry>> matched;
        matched.reserve(snapshot.size());
        for (auto& entry : snapshot) {
            if (entry->matches && entry->matches(request)) {
                matched.push_back(std::move(entry));
            }
        }
        return matched;
    }

    [[nodiscard]] std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return entries_.size();
    }

private:
    mutable std::mutex mutex_;
    std::vector<std::shared_ptr<Entry>> entries_;
};

/// Declarative scheduler for periodic / one-shot background maintenance tasks.
///
/// Each task supplies an admission predicate and a `run` callback that returns
/// the next wait duration (or `std::nullopt` to retire a completed one-shot task).
/// Tasks marked `usesScanSlot` share a single-task-per-tick budget so heavy DB
/// maintenance passes never stack up in one loop iteration.
class PeriodicMaintenanceScheduler {
public:
    using Clock = std::chrono::steady_clock;
    using Duration = Clock::duration;
    using TimePoint = Clock::time_point;

    struct Task {
        std::string name;
        bool usesScanSlot{false};
        TimePoint nextDue{Clock::now()};
        std::function<bool()> enabled;
        /// Returns next delay, or std::nullopt when the task is permanently done.
        std::function<std::optional<Duration>()> run;
        bool retired{false};
    };

    void add(Task task) { tasks_.push_back(std::move(task)); }

    /// Runs all due, enabled tasks. Returns true if any `usesScanSlot` task ran.
    bool runDue(TimePoint now) {
        bool scanSlotUsed = false;
        for (auto& task : tasks_) {
            if (task.retired) {
                continue;
            }
            if (task.usesScanSlot && scanSlotUsed) {
                continue;
            }
            if (now < task.nextDue) {
                continue;
            }
            if (task.enabled && !task.enabled()) {
                continue;
            }
            auto nextDelay = task.run ? task.run() : std::optional<Duration>{std::nullopt};
            if (!nextDelay.has_value()) {
                task.retired = true;
            } else {
                task.nextDue = Clock::now() + *nextDelay;
            }
            if (task.usesScanSlot) {
                scanSlotUsed = true;
            }
        }
        return scanSlotUsed;
    }

private:
    std::vector<Task> tasks_;
};

} // namespace yams::daemon
