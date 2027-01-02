#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ServiceManager.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/common/gitignore.h>
#include <yams/common/log_rate_limiter.h>
#include <yams/compat/thread_stop_compat.h>
#include <yams/core/types.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/ipc/retrieval_session.h>

namespace yams::daemon {

bool ServiceManager::shouldStartSessionWatcher(std::string_view disableValue) {
    const std::string value(disableValue);
    return !ConfigResolver::envTruthy(value.c_str());
}

std::chrono::milliseconds ServiceManager::sessionWatcherDelay(bool watchEnabled,
                                                              std::uint32_t intervalMs) {
    return SessionWatcher::delay(watchEnabled, intervalMs);
}

app::services::AddDirectoryRequest
ServiceManager::makeSessionWatchRequest(std::string_view session,
                                        const std::filesystem::path& directory,
                                        std::vector<std::string> changed) {
    return SessionWatcher::makeRequest(session, directory, std::move(changed));
}

void ServiceManager::configureSessionWatcher(bool forDaemonLoop) {
    auto options = sessionWatcher_.options();
    if (!options.stopRequested) {
        options.stopRequested = [this] {
            return sessionWatcherStopRequested_.load(std::memory_order_acquire);
        };
    }
    if (forDaemonLoop && !sessionWatcherConfigured_) {
        // The snapshot describes what this store has indexed, so it lives in the data dir.
        if (const auto dataDir = getResolvedDataDir(); !dataDir.empty()) {
            options.stateDir = dataDir / "watch";
            sessionWatcherConfigured_ = true;
        }
        // The walk and the indexing it queues are background work: they wait while this
        // daemon is under memory or CPU pressure, and while the rest of the host is busy.
        options.admit = [] {
            auto& governor = ResourceGovernor::instance();
            return governor.canAdmitWork() &&
                   governor.admitDeferrable(DeferrableWork::SessionWatch);
        };
    }
    sessionWatcher_.setOptions(std::move(options));
}

bool ServiceManager::scanSessionWatchDirectory(app::services::IIndexingService& indexingService,
                                               app::services::IDocumentService* documentService,
                                               std::string_view session,
                                               const std::filesystem::path& directory) {
    configureSessionWatcher(false);
    SessionWatcher::Target target;
    target.session = std::string(session);
    target.directory = directory;
    return sessionWatcher_.scan(indexingService, documentService, target,
                                SessionWatcher::WallClock::now()) ==
           SessionWatcher::ScanOutcome::Clean;
}

std::chrono::milliseconds ServiceManager::runSessionWatcherIteration() {
    configureSessionWatcher(true);
    yams::app::services::AppContext appCtx = getAppContext();
    auto sessionService = yams::app::services::makeSessionService(&appCtx);
    auto indexingService = yams::app::services::makeIndexingService(appCtx);
    if (!sessionService || !indexingService) {
        return SessionWatcher::delay(false, 0);
    }
    auto documentService = yams::app::services::makeDocumentService(appCtx);
    return sessionWatcher_.runPass(*sessionService, *indexingService, documentService.get(),
                                   SessionWatcher::WallClock::now());
}

boost::asio::awaitable<void>
ServiceManager::co_runSessionWatcher(const yams::compat::stop_token& token) {
    auto executor = co_await boost::asio::this_coro::executor;
    // Shared with stopSessionWatcherForShutdown(), which cancels it: a wait can be minutes
    // long, and shutdown must not leave this coroutine asleep and holding `this`.
    const auto timer = std::make_shared<boost::asio::steady_timer>(executor);
    {
        std::lock_guard lock(sessionWatcherTimerMutex_);
        sessionWatcherTimer_ = timer;
    }
    // The stop token's fallback never reports a stop, so the flag decides.
    const auto stopping = [&] {
        return token.stop_requested() ||
               sessionWatcherStopRequested_.load(std::memory_order_acquire);
    };

    while (!stopping()) {
        auto waitDuration = sessionWatcherDelay(false, 0);
        try {
            waitDuration = runSessionWatcherIteration();
        } catch (const std::exception& e) {
            spdlog::debug("[ServiceManager] session watcher iteration failed: {}", e.what());
        } catch (...) {
            spdlog::debug(
                "[ServiceManager] session watcher iteration failed with unknown exception");
        }

        try {
            if (retrievalSessions_) {
                retrievalSessions_->cleanupExpired(std::chrono::seconds(60));
            }
        } catch (const std::exception& e) {
            spdlog::debug("[ServiceManager] retrieval-session cleanup failed: {}", e.what());
        } catch (...) {
            spdlog::debug(
                "[ServiceManager] retrieval-session cleanup failed with unknown exception");
        }

        if (stopping()) {
            break; // requested during the pass, before the timer was armed
        }
        boost::system::error_code error;
        timer->expires_after(waitDuration);
        sessionWatcherWaiting_.store(true, std::memory_order_release);
        co_await timer->async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, error));
        sessionWatcherWaiting_.store(false, std::memory_order_release);
        if (stopping() || error == boost::asio::error::operation_aborted) {
            break;
        }
    }

    {
        std::lock_guard lock(sessionWatcherTimerMutex_);
        sessionWatcherTimer_.reset();
    }
    co_return;
}

RepairServiceContext makeRepairServiceContext(ServiceManager* services) {
    RepairServiceContext ctx;
    if (!services)
        return ctx;
    ctx.getMetadataRepo = [services] { return services->getMetadataRepo(); };
    ctx.getContentStore = [services] { return services->getContentStore(); };
    ctx.getVectorDatabase = [services] { return services->getVectorDatabase(); };
    ctx.getKgStore = [services] { return services->getKgStore(); };
    ctx.getGraphComponent = [services] { return services->getGraphComponent(); };
    ctx.getPostIngestQueue = [services] { return services->getPostIngestQueue(); };
    ctx.getModelProvider = [services] { return services->getModelProvider(); };
    ctx.getEmbeddingQueuedJobs = [services] { return services->getEmbeddingQueuedJobs(); };
    ctx.getEmbeddingInFlightJobs = [services] { return services->getEmbeddingInFlightJobs(); };
    ctx.getContentExtractors = [services] { return services->getContentExtractors(); };
    ctx.resolvePreferredModel = [services] { return services->resolvePreferredModel(); };
    ctx.getEmbeddingModelName = [services] { return services->getEmbeddingModelName(); };
    ctx.rebuildTopologyArtifacts = [services](const std::string& reason, bool dryRun,
                                              const std::vector<std::string>& hashes) {
        return services->rebuildTopologyArtifacts(reason, dryRun, hashes);
    };
    ctx.rebuildSemanticNeighborGraph = [services](const std::string& reason,
                                                  const std::string& modelName) {
        return services->rebuildSemanticNeighborGraph(reason, modelName);
    };
    ctx.repairP2pWatermark = [services](bool dryRun, bool force) {
        return services->repairDirectP2pWatermark(dryRun, force);
    };
    ctx.vectorIndexCoordinator = services->getVectorIndexCoordinator().get();
    ctx.getWriteCoordinator = [services] { return services->getWriteCoordinator(); };
    return ctx;
}

} // namespace yams::daemon
