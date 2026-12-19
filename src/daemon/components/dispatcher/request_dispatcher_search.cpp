// Split from RequestDispatcher.cpp: search handler
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <string_view>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <fmt/ranges.h>
#include <yams/app/services/services.hpp>
#include <yams/config/config_helpers.h>
#include <yams/core/uuid.h>
#include <yams/daemon/components/admission_control.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/search_request_mapper.hpp>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/profiling.h>

namespace yams::daemon {

boost::asio::awaitable<Response> RequestDispatcher::handleSearchRequest(const SearchRequest& req) {
    try {
        const auto requestStart = std::chrono::steady_clock::now();
        const std::string traceId = yams::core::generateUUID();
        if (serviceManager_ == nullptr) {
            co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                                                "Service manager not available");
        }
        const uint32_t searchCap = effectiveSearchConcurrencyLimit();
        auto searchGuard = co_await acquireSearchAdmission(searchCap);
        if (!searchGuard) {
            recordSearchLatencySample(
                static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                          std::chrono::steady_clock::now() - requestStart)
                                          .count()),
                searchCap, /*contention=*/true);
            co_return admission::makeBusyError("Search concurrency limit reached",
                                               admission::captureSnapshot(serviceManager_, state_));
        }

        const auto admittedAt = std::chrono::steady_clock::now();
        const uint32_t observedInFlight =
            std::max<uint32_t>(1u, serviceManager_->getSearchLoadMetrics().active);
        struct SearchLatencyScope {
            RequestDispatcher* self;
            std::chrono::steady_clock::time_point start;
            uint32_t inFlight;
            ~SearchLatencyScope() {
                const auto us = static_cast<uint64_t>(
                    std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(
                                             std::chrono::steady_clock::now() - start)
                                             .count()));
                self->recordSearchLatencySample(us, inFlight, false);
            }
        } searchLatencyScope{this, admittedAt, observedInFlight};

        spdlog::debug("[RequestDispatcher] Received SearchRequest with {} pathPatterns: {}",
                      req.pathPatterns.size(), req.pathPatterns.size());

        auto appContext = serviceManager_->getAppContext();
        appContext.workerExecutor = getWorkerExecutor();
        auto searchService = app::services::makeSearchService(appContext);

        app::services::SearchRequest serviceReq;
        serviceReq.query = req.query;
        serviceReq.limit = req.limit;
        serviceReq.fuzzy = req.fuzzy;
        serviceReq.similarity = static_cast<float>(req.similarity);
        serviceReq.hash = req.hashQuery;
        serviceReq.type = req.searchType.empty() ? "keyword" : req.searchType;
        serviceReq.verbose = req.verbose;
        serviceReq.literalText = req.literalText;
        serviceReq.showHash = req.showHash;
        serviceReq.pathsOnly = req.pathsOnly;
        serviceReq.jsonOutput = req.jsonOutput;
        serviceReq.showLineNumbers = req.showLineNumbers;
        serviceReq.beforeContext = req.beforeContext;
        serviceReq.afterContext = req.afterContext;
        serviceReq.context = req.context;
        serviceReq.pathPattern = req.pathPattern;
        serviceReq.pathPatterns = req.pathPatterns;
        serviceReq.scopePathPrefix = req.scopePathPrefix;
        serviceReq.tags = req.tags;
        serviceReq.matchAllTags = req.matchAllTags;
        serviceReq.extension = req.extension;
        serviceReq.mimeType = req.mimeType;
        serviceReq.fileType = req.fileType;
        serviceReq.textOnly = req.textOnly;
        serviceReq.binaryOnly = req.binaryOnly;
        serviceReq.createdAfter = req.createdAfter;
        serviceReq.createdBefore = req.createdBefore;
        serviceReq.modifiedAfter = req.modifiedAfter;
        serviceReq.modifiedBefore = req.modifiedBefore;
        serviceReq.indexedAfter = req.indexedAfter;
        serviceReq.indexedBefore = req.indexedBefore;
        serviceReq.useSession = req.useSession;
        serviceReq.sessionName = req.sessionName;
        serviceReq.globalSearch = req.globalSearch;
        serviceReq.cancellationSignal = req.cancellationSignal;
        dispatch::mapSearchServiceOptions(req, serviceReq);
        if (!req.collection.empty()) {
            serviceReq.metadataFilters.emplace_back("collection", req.collection);
        }

        if (!yams::config::resolve_vector_environment().enabled) {
            serviceReq.type = "metadata";
            spdlog::debug("Vector environment policy disabled scoring; forcing metadata-only "
                          "search.");
        }
        if (!state_->readiness.searchEngineReady.load()) {
            serviceReq.type = "metadata";
            spdlog::debug("Hybrid search engine not ready, falling back to metadata search.");
        }

        const auto serviceStart = std::chrono::steady_clock::now();
        // Hop the entire search coroutine off the RequestExecutor threads onto the dedicated
        // search runtime pool. hybridSearch()/metadataSearch() (plus hash/path lookup, snippet
        // hydration, extract-scope, relation enrichment, and recordQuery) run synchronously on
        // the calling thread, so leaving them on RequestExecutor would let searchConcurrencyLimit
        // searches pin every IPC request thread and starve status/list/get/cat/graph.
        const auto searchExecutor = getSearchExecutor();
        auto result = co_await boost::asio::co_spawn(
            searchExecutor,
            [searchService = std::move(searchService), serviceReq = std::move(serviceReq)]() mutable
                -> boost::asio::awaitable<Result<app::services::SearchResponse>> {
                co_return co_await searchService->search(serviceReq);
            },
            boost::asio::use_awaitable);
        const auto serviceMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - serviceStart)
                                   .count();
        const auto serviceUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - serviceStart)
                                   .count();
        if (!result) {
            co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                result.error().message);
        }
        const auto& serviceResp = result.value();

        const auto mapSortStart = std::chrono::steady_clock::now();
        const size_t limit =
            req.limit > 0 ? req.limit
                          : (req.pathsOnly ? serviceResp.paths.size() : serviceResp.results.size());
        auto results = req.pathsOnly
                           ? yams::daemon::dispatch::SearchResultMapper::mapPathsToSearchResults(
                                 serviceResp.paths, limit)
                           : yams::daemon::dispatch::SearchResultMapper::mapToSearchResults(
                                 serviceResp.results, limit);

        std::stable_sort(
            results.begin(), results.end(),
            [](const SearchResult& a, const SearchResult& b) { return a.score > b.score; });
        const auto mapSortMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - mapSortStart)
                                   .count();
        const auto mapSortUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - mapSortStart)
                                   .count();

        // Search is a read path. Do not append retrieval_served telemetry here:
        // it makes idle-ish retrieval mutate yams.db and grow the WAL for data
        // that is not needed to serve results or status diagnostics. Explicit
        // feedback APIs (MCP/tune) still write feedback_events when callers opt in.
        constexpr int64_t feedbackMs = 0;
        constexpr int64_t feedbackUs = 0;

        const auto responseStart = std::chrono::steady_clock::now();
        auto response = yams::daemon::dispatch::makeSearchResponse(
            serviceResp.total, std::chrono::milliseconds(serviceResp.executionTimeMs),
            std::move(results), traceId);

        const auto responseMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - responseStart)
                                    .count();
        const auto responseUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - responseStart)
                                    .count();
        const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();
        const auto totalUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();

        response.queryInfo = serviceResp.queryInfo;
        response.searchStats.insert(serviceResp.searchStats.begin(), serviceResp.searchStats.end());
        for (const auto& [name, micros] : serviceResp.componentTimingMicros) {
            response.searchStats[std::string("timing_") + name + "_us"] = std::to_string(micros);
        }
        response.searchStats["phase_dispatch_service_ms"] = std::to_string(serviceMs);
        response.searchStats["phase_dispatch_service_us"] = std::to_string(serviceUs);
        response.searchStats["phase_dispatch_map_sort_ms"] = std::to_string(mapSortMs);
        response.searchStats["phase_dispatch_map_sort_us"] = std::to_string(mapSortUs);
        response.searchStats["phase_dispatch_feedback_ms"] = std::to_string(feedbackMs);
        response.searchStats["phase_dispatch_feedback_us"] = std::to_string(feedbackUs);
        response.searchStats["phase_dispatch_response_ms"] = std::to_string(responseMs);
        response.searchStats["phase_dispatch_response_us"] = std::to_string(responseUs);
        response.searchStats["phase_dispatch_total_ms"] = std::to_string(totalMs);
        response.searchStats["phase_dispatch_total_us"] = std::to_string(totalUs);
        co_return response;
    } catch (const std::exception& e) {
        co_return yams::daemon::dispatch::makeErrorResponse(
            ErrorCode::InternalError, std::string("Search failed: ") + e.what());
    }
}

} // namespace yams::daemon
