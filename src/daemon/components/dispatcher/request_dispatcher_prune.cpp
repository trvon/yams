// PBI-062: Prune request handler
#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>
#include <limits>
#include <system_error>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/system_error.hpp>
#include <yams/app/services/prune_planner.h>
#include <yams/app/services/services.hpp>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/daemon_lifecycle.h>

namespace yams::daemon {

boost::asio::awaitable<Response> RequestDispatcher::handlePruneRequest(const PruneRequest& req) {
    spdlog::info("Prune request: categories={} extensions={} dry_run={}", req.categories.size(),
                 req.extensions.size(), req.dryRun);

    // Get metadata repository for querying candidates
    auto metaRepo = serviceManager_ ? serviceManager_->getMetadataRepo() : nullptr;
    if (!metaRepo) {
        co_return dispatch::makeErrorResponse(ErrorCode::InternalError,
                                              "Metadata repository unavailable");
    }

    // Build config from request
    app::services::PruneConfig config;
    config.categories = req.categories;
    config.extensions = req.extensions;

    // Parse age filter (e.g., "30d", "2w")
    if (!req.olderThan.empty()) {
        const auto& ageStr = req.olderThan;
        try {
            long long value = 0;
            char unit = 'd';
            if (std::sscanf(ageStr.c_str(), "%lld%c", &value, &unit) >= 1) {
                const auto setMinimumAge = [&](long long hoursPerUnit) {
                    if (value < 0 || value > std::numeric_limits<long long>::max() / hoursPerUnit) {
                        spdlog::warn("Invalid older_than '{}', ignoring", ageStr);
                        return;
                    }
                    config.minAge = std::chrono::hours(value * hoursPerUnit);
                };
                switch (unit) {
                    case 'd':
                        setMinimumAge(24);
                        break;
                    case 'w':
                        setMinimumAge(24LL * 7);
                        break;
                    case 'm':
                        setMinimumAge(24LL * 30);
                        break;
                    case 'y':
                        setMinimumAge(24LL * 365);
                        break;
                    default:
                        spdlog::warn("Unknown age unit '{}', ignoring", unit);
                }
            }
        } catch (...) {
            spdlog::warn("Failed to parse older_than '{}', ignoring", ageStr);
        }
    }

    // Parse size filters (e.g., "10MB", "1GB")
    auto parseSize = [](const std::string& sizeStr) -> int64_t {
        if (sizeStr.empty())
            return 0;
        try {
            long long value = 0;
            char unit[8] = {0};
            if (std::sscanf(sizeStr.c_str(), "%lld%7s", &value, unit) >= 1) {
                std::string unitStr(unit);
                std::transform(unitStr.begin(), unitStr.end(), unitStr.begin(), ::toupper);

                if (unitStr == "KB")
                    return value * 1024;
                if (unitStr == "MB")
                    return value * 1024 * 1024;
                if (unitStr == "GB")
                    return value * 1024 * 1024 * 1024;
                return value;
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        return 0;
    };

    if (!req.largerThan.empty()) {
        config.minSize = parseSize(req.largerThan);
    }

    if (!req.smallerThan.empty()) {
        config.maxSize = parseSize(req.smallerThan);
    }

    // Query metadata DB for matching candidates (synchronous preview)
    PruneResponse response;
    response.filesDeleted = 0;
    response.filesFailed = 0;
    response.totalBytesFreed = 0;

    try {
        // The candidate scan walks the whole metadata table on a large corpus; run it on the
        // worker pool so the dispatcher's strand stays free for other requests.
        auto candidatesResult = co_await dispatch::offload_to_worker(
            serviceManager_, "prune.query_candidates",
            [metaRepo, config, contentStore = serviceManager_->getContentStore()]() {
                return app::services::queryPruneCandidates(*metaRepo, config, contentStore);
            });
        if (!candidatesResult) {
            spdlog::error("Prune query failed: {}", candidatesResult.error().message);
            co_return dispatch::makeErrorResponse(candidatesResult);
        }
        auto candidates = std::move(candidatesResult).value();

        // Aggregate by category for preview
        for (const auto& candidate : candidates) {
            response.categoryCounts[candidate.category]++;
            response.categorySizes[candidate.category] += candidate.fileSize;
            response.totalBytesFreed += candidate.fileSize;
        }

        spdlog::info("Prune preview: {} candidates, {} bytes total", candidates.size(),
                     response.totalBytesFreed);

        // Applying a large prune can require many storage and metadata transactions. Return after
        // accepting it so the client connection is not held open until every candidate completes.
        if (!req.dryRun && !candidates.empty()) {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            auto* lifecycle = lifecycle_;
            auto* workCoordinator = serviceManager_->getWorkCoordinator();
            if (!workCoordinator) {
                co_return dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                      "Work coordinator unavailable");
            }
            const auto candidateCount = candidates.size();
            workCoordinator->spawnDetached(
                getWorkerExecutor(),
                [documentService = std::move(documentService), lifecycle,
                 candidates = std::move(candidates)]() -> boost::asio::awaitable<void> {
                    uint64_t deleted = 0;
                    uint64_t failed = 0;
                    uint64_t bytesFreed = 0;

                    // Every delete below is synchronous. Reading cancellation_state never
                    // suspends, so without a real suspension this strand would pin its worker and
                    // WorkCoordinator::stop() could not deliver the cancellation (lt-safety A2.1).
                    // Yield to the strand every few candidates; after a cancellation the yield
                    // itself throws operation_aborted.
                    constexpr std::size_t kYieldEveryCandidates = 8;
                    const auto executor = co_await boost::asio::this_coro::executor;
                    std::size_t processed = 0;

                    // A prune the user asked for must finish, but its storage and metadata writes
                    // should not compete with the daemon while it is over its memory or CPU
                    // budget. Between batches, wait on a timer while the governor refuses new
                    // work; the wait is cancellable, so WorkCoordinator::stop() still ends it.
                    constexpr auto kPressureBackoff = std::chrono::milliseconds(250);
                    boost::asio::steady_timer backoffTimer(executor);
                    bool loggedPressureWait = false;

                    for (const auto& candidate : candidates) {
                        if (processed++ % kYieldEveryCandidates == 0) {
                            try {
                                co_await boost::asio::post(executor, boost::asio::use_awaitable);
                                while (!ResourceGovernor::instance().canAdmitWork()) {
                                    if (!loggedPressureWait) {
                                        spdlog::info("Prune waiting for resource pressure to ease "
                                                     "after deleted={} failed={}",
                                                     deleted, failed);
                                        loggedPressureWait = true;
                                    }
                                    backoffTimer.expires_after(kPressureBackoff);
                                    co_await backoffTimer.async_wait(boost::asio::use_awaitable);
                                }
                            } catch (const boost::system::system_error&) {
                                spdlog::info("Prune cancelled after deleted={} failed={}", deleted,
                                             failed);
                                co_return;
                            }
                        }
                        const auto cancellationState =
                            co_await boost::asio::this_coro::cancellation_state;
                        if (cancellationState.cancelled() != boost::asio::cancellation_type::none) {
                            spdlog::info("Prune cancelled after deleted={} failed={}", deleted,
                                         failed);
                            co_return;
                        }
                        try {
                            // Delete by exact path when available so multi-path documents sharing a
                            // CAS hash retire only the pruned path rather than wiping sibling paths
                            // via hash-wide deletion. Fall back to hash only when path is empty.
                            app::services::DeleteByNameRequest deleteReq;
                            if (!candidate.path.empty()) {
                                deleteReq.name = candidate.path;
                                deleteReq.exactPathOnly = true;
                            } else {
                                deleteReq.hash = candidate.hash;
                            }
                            deleteReq.force = true;
                            auto deleteResult = documentService->deleteByName(deleteReq);
                            if (!deleteResult) {
                                if (deleteResult.error().code == ErrorCode::NotFound) {
                                    ++deleted;
                                    continue;
                                }
                                spdlog::warn("Failed to prune {}: {}", candidate.path,
                                             deleteResult.error().message);
                                ++failed;
                                continue;
                            }

                            const auto& deleteResp = deleteResult.value();
                            if (!deleteResp.errors.empty()) {
                                const bool allNotFound =
                                    deleteResp.deleted.empty() &&
                                    std::all_of(deleteResp.errors.begin(), deleteResp.errors.end(),
                                                [](const auto& err) {
                                                    return err.errorCode == ErrorCode::NotFound;
                                                });
                                if (allNotFound) {
                                    ++deleted;
                                    continue;
                                }
                                spdlog::warn(
                                    "Failed to prune {}: {}", candidate.path,
                                    deleteResp.errors.front().error.value_or("delete failed"));
                                ++failed;
                                continue;
                            }

                            bool removed = false;
                            bool contentRemoved = false;
                            for (const auto& doc : deleteResp.deleted) {
                                if (doc.deleted) {
                                    removed = true;
                                    contentRemoved = contentRemoved || doc.contentRemoved;
                                    if (!doc.pathOnly && lifecycle && !doc.hash.empty()) {
                                        lifecycle->onDocumentRemoved(doc.hash);
                                    }
                                }
                            }
                            if (removed || deleteResp.deleted.empty()) {
                                ++deleted;
                                if (contentRemoved) {
                                    bytesFreed += candidate.fileSize;
                                }
                            } else {
                                ++failed;
                            }
                        } catch (const std::exception& e) {
                            spdlog::error("Exception while pruning {}: {}", candidate.path,
                                          e.what());
                            ++failed;
                        }
                    }

                    spdlog::info("Prune complete: deleted={} failed={} bytes_freed={}", deleted,
                                 failed, bytesFreed);
                    co_return;
                });
            response.statusMessage =
                fmt::format("Prune accepted: {} candidates are being removed in the background.",
                            candidateCount);
        }

    } catch (const std::exception& e) {
        spdlog::error("Prune query failed: {}", e.what());
        response.errorMessage = fmt::format("Failed to query candidates: {}", e.what());
    }

    co_return response;
}

} // namespace yams::daemon
