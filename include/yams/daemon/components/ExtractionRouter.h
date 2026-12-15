// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::daemon {

/// Phase in which an extraction/enrichment route participates.
/// - Extract: first-match routing (highest-priority matching enabled route claims each doc).
/// - Enrich:  fanout routing (every matching enabled route receives its matched batch slice).
enum class ExtractionRoutePhase : std::uint8_t {
    Extract = 0,
    Enrich = 1,
};

/// Snapshot-consistent, runtime-modifiable dynamic router for ingestion extraction and enrichment.
///
/// Concurrency & safety contract (modeled in formal/tla/PostIngestPipeline.tla):
/// - Writers (upsert / remove / setEnabled / clear) take a unique lock, copy-on-write the route
///   table, sort deterministically by (priority desc, name asc), and swap the immutable snapshot.
/// - Readers (dispatchBatch / planBatch) take a brief shared lock only to copy the
///   std::shared_ptr<const Table> snapshot, then release the lock before invoking any predicate
///   or handler. Zero callbacks run under lock and a dispatch never observes a torn route table.
template <typename DocT, typename BatchCtxT> class ExtractionRouter {
public:
    using MatchFn = std::function<bool(const DocT&)>;
    using RunFn = std::function<void(std::span<DocT* const>, BatchCtxT&)>;

    struct Route {
        std::string name;
        ExtractionRoutePhase phase{ExtractionRoutePhase::Enrich};
        int priority{0};
        bool enabled{true};
        MatchFn match{};
        RunFn run{};
    };

    using Table = std::vector<Route>;
    using TablePtr = std::shared_ptr<const Table>;

    struct PlannedRoute {
        const Route* route{nullptr};
        std::vector<DocT*> matched;
    };

    struct DispatchPlan {
        TablePtr snapshot;
        std::vector<PlannedRoute> routes;

        [[nodiscard]] bool matchesRoute(std::string_view name, const DocT* doc) const {
            for (const auto& entry : routes) {
                if (entry.route && entry.route->name == name) {
                    return std::find(entry.matched.begin(), entry.matched.end(), doc) !=
                           entry.matched.end();
                }
            }
            return false;
        }
    };

    using BeforeRunHook = std::function<void(const DispatchPlan&, BatchCtxT&)>;

    ExtractionRouter() = default;

    /// Register a new route or atomically replace an existing route with the same name.
    void upsert(Route route) {
        std::unique_lock lock(mutex_);
        auto next = std::make_shared<Table>(*table_);
        auto it = std::find_if(next->begin(), next->end(),
                               [&](const Route& r) { return r.name == route.name; });
        if (it != next->end()) {
            *it = std::move(route);
        } else {
            next->push_back(std::move(route));
        }
        sortTable(*next);
        table_ = std::move(next);
    }

    /// Remove a route by name. Returns true if a route was removed.
    bool remove(std::string_view name) {
        std::unique_lock lock(mutex_);
        auto next = std::make_shared<Table>(*table_);
        const auto prevSize = next->size();
        next->erase(std::remove_if(next->begin(), next->end(),
                                   [&](const Route& r) { return r.name == name; }),
                    next->end());
        if (next->size() == prevSize) {
            return false;
        }
        table_ = std::move(next);
        return true;
    }

    /// Enable or disable an existing route without removing it.
    bool setEnabled(std::string_view name, bool enabled) {
        std::unique_lock lock(mutex_);
        auto next = std::make_shared<Table>(*table_);
        auto it = std::find_if(next->begin(), next->end(),
                               [&](const Route& r) { return r.name == name; });
        if (it == next->end()) {
            return false;
        }
        if (it->enabled == enabled) {
            return true;
        }
        it->enabled = enabled;
        table_ = std::move(next);
        return true;
    }

    void clear() {
        std::unique_lock lock(mutex_);
        table_ = std::make_shared<Table>();
    }

    [[nodiscard]] TablePtr snapshot() const {
        std::shared_lock lock(mutex_);
        return table_;
    }

    [[nodiscard]] bool hasRoute(std::string_view name) const {
        auto snap = snapshot();
        return std::any_of(snap->begin(), snap->end(),
                           [&](const Route& r) { return r.name == name; });
    }

    [[nodiscard]] bool isEnabled(std::string_view name) const {
        auto snap = snapshot();
        auto it = std::find_if(snap->begin(), snap->end(),
                               [&](const Route& r) { return r.name == name; });
        return it != snap->end() && it->enabled;
    }

    [[nodiscard]] std::size_t size() const { return snapshot()->size(); }

    [[nodiscard]] std::vector<std::string>
    routeNames(std::optional<ExtractionRoutePhase> phase = std::nullopt) const {
        auto snap = snapshot();
        std::vector<std::string> names;
        names.reserve(snap->size());
        for (const auto& r : *snap) {
            if (!phase || r.phase == *phase) {
                names.push_back(r.name);
            }
        }
        return names;
    }

    /// Compute a snapshot-consistent routing plan for `batch` under `phase`.
    /// No locks are held while predicates execute.
    [[nodiscard]] DispatchPlan planBatch(ExtractionRoutePhase phase, std::span<DocT> batch) const {
        DispatchPlan plan;
        plan.snapshot = snapshot();
        if (batch.empty() || plan.snapshot->empty()) {
            return plan;
        }

        if (phase == ExtractionRoutePhase::Extract) {
            // First-match: each document is claimed by the highest-priority matching route.
            std::unordered_map<std::size_t, std::size_t> routeIdxToPlanIdx;
            for (auto& doc : batch) {
                for (std::size_t idx = 0; idx < plan.snapshot->size(); ++idx) {
                    const auto& route = (*plan.snapshot)[idx];
                    if (!route.enabled || route.phase != phase || !route.run) {
                        continue;
                    }
                    if (!route.match || route.match(doc)) {
                        auto [it, inserted] = routeIdxToPlanIdx.emplace(idx, plan.routes.size());
                        if (inserted) {
                            plan.routes.push_back(PlannedRoute{&route, {}});
                        }
                        plan.routes[it->second].matched.push_back(&doc);
                        break;
                    }
                }
            }
            // Preserve priority ordering of planned routes.
            std::sort(plan.routes.begin(), plan.routes.end(),
                      [](const PlannedRoute& a, const PlannedRoute& b) {
                          if (a.route->priority != b.route->priority) {
                              return a.route->priority > b.route->priority;
                          }
                          return a.route->name < b.route->name;
                      });
            return plan;
        }

        // Fanout (Enrich): each enabled route receives all matching documents in batch order.
        for (const auto& route : *plan.snapshot) {
            if (!route.enabled || route.phase != phase || !route.run) {
                continue;
            }
            std::vector<DocT*> matched;
            matched.reserve(batch.size());
            for (auto& doc : batch) {
                if (!route.match || route.match(doc)) {
                    matched.push_back(&doc);
                }
            }
            if (!matched.empty()) {
                plan.routes.push_back(PlannedRoute{&route, std::move(matched)});
            }
        }
        return plan;
    }

    /// Plan and execute all matched routes for `batch` using a single immutable table snapshot.
    /// Returns total number of route handler invocations executed.
    std::size_t dispatchBatch(ExtractionRoutePhase phase, std::span<DocT> batch, BatchCtxT& ctx,
                              const BeforeRunHook& beforeRun = {}) const {
        auto plan = planBatch(phase, batch);
        if (beforeRun) {
            beforeRun(plan, ctx);
        }
        std::size_t invoked = 0;
        for (const auto& planned : plan.routes) {
            if (planned.route && planned.route->run && !planned.matched.empty()) {
                planned.route->run(std::span<DocT* const>(planned.matched), ctx);
                ++invoked;
            }
        }
        return invoked;
    }

private:
    static void sortTable(Table& table) {
        std::sort(table.begin(), table.end(), [](const Route& a, const Route& b) {
            if (a.priority != b.priority) {
                return a.priority > b.priority;
            }
            return a.name < b.name;
        });
    }

    mutable std::shared_mutex mutex_;
    TablePtr table_{std::make_shared<Table>()};
};

} // namespace yams::daemon
