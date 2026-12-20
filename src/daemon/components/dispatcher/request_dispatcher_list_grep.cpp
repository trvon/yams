// SPDX-License-Identifier: GPL-3.0-or-later
// Split from request_dispatcher_documents.cpp: list & grep read-query handlers
#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
// pi-lens-ignore: fatal error
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <boost/asio/use_awaitable.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/daemon/components/admission_control.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/grep_result_window.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL

namespace yams::daemon {

namespace {

std::atomic<uint64_t> g_testListInflightOverride{0};
std::atomic<bool> g_forceListUnknownExceptionOnce{false};
std::string g_forceListExceptionMessage;
std::mutex g_forceListExceptionMutex;

} // namespace

void RequestDispatcher::__test_setListInflightRequests(uint32_t value) {
    g_testListInflightOverride.store(value, std::memory_order_release);
}

void RequestDispatcher::__test_forceListExceptionOnce(const std::string& message) {
    std::lock_guard<std::mutex> lock(g_forceListExceptionMutex);
    g_forceListExceptionMessage = message;
}

void RequestDispatcher::__test_forceListUnknownExceptionOnce() {
    g_forceListUnknownExceptionOnce.store(true, std::memory_order_release);
}

boost::asio::awaitable<Response> RequestDispatcher::handleListRequest(const ListRequest& req) {
    spdlog::debug("[handleListRequest] START limit={}", req.limit);
    try {
        {
            std::lock_guard<std::mutex> lock(g_forceListExceptionMutex);
            if (!g_forceListExceptionMessage.empty()) {
                auto message = std::move(g_forceListExceptionMessage);
                g_forceListExceptionMessage.clear();
                throw std::runtime_error(message);
            }
        }
        if (g_forceListUnknownExceptionOnce.exchange(false, std::memory_order_acq_rel)) {
            throw 42;
        }
        // Capture change sequence & query-scoped ETag before running the query so any concurrent
        // mutation during the scan cannot be skipped by a subsequent --if-none-match request.
        // If a TTL document just crossed expiry, offload the MIN(expires_at) refresh to a worker
        // so the ASIO reactor thread never blocks on SQLite.
        uint64_t seqBefore = 0;
        bool hasSeq = false;
        std::string etagBefore;
        const bool allowEtag = !listRequestHasRelativeTimeFilter(req);
        std::shared_ptr<metadata::IMetadataRepository> metaRepo;
        if (serviceManager_) {
            metaRepo = serviceManager_->getMetadataRepo();
        }
        auto readCurrentSeq = [&]() -> boost::asio::awaitable<bool> {
            seqBefore = 0;
            if (!metaRepo) {
                co_return false;
            }
            if (auto fastSeq = metaRepo->tryGetChangeSequence(); fastSeq.has_value()) {
                seqBefore = *fastSeq;
                co_return true;
            }
            auto seqRes = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.list.seq",
                [metaRepo]() -> Result<uint64_t> { return metaRepo->getChangeSequence(); });
            if (seqRes) {
                seqBefore = seqRes.value();
                co_return true;
            }
            co_return false;
        };
        if (metaRepo) {
            hasSeq = co_await readCurrentSeq();
            if (allowEtag && hasSeq) {
                etagBefore = formatListEtag(seqBefore, req);
            }
        }
        // When both afterSeq and ifNoneMatch are supplied, require the ETag to match as well so a
        // daemon restart (epoch reset) or filter change cannot spuriously treat an old cursor as
        // unchanged or park waiting for a stale high sequence number.
        const bool etagMatches = allowEtag && !etagBefore.empty() && !req.ifNoneMatch.empty() &&
                                 req.ifNoneMatch == etagBefore;
        const bool afterSeqMatches = req.afterSeq > 0 && hasSeq && seqBefore <= req.afterSeq &&
                                     (req.ifNoneMatch.empty() || etagMatches);

        if (req.waitTimeoutMs > 0 && hasSeq && metaRepo) {
            uint64_t waitBaselineSeq = seqBefore;
            bool shouldWait = false;
            if (req.afterSeq > 0) {
                waitBaselineSeq = req.afterSeq;
                shouldWait = afterSeqMatches;
            } else if (!req.ifNoneMatch.empty()) {
                waitBaselineSeq = seqBefore;
                shouldWait = etagMatches;
            } else {
                waitBaselineSeq = seqBefore;
                shouldWait = true;
            }
            if (shouldWait) {
                const auto outcome = co_await waitForListChange(
                    metaRepo, waitBaselineSeq, req.waitTimeoutMs, req.requestContext);
                if (outcome == ListWaitOutcome::Busy) {
                    co_return admission::makeBusyError(
                        "List wait concurrency limit reached",
                        admission::captureSnapshot(serviceManager_, state_));
                }
                if (outcome == ListWaitOutcome::ShuttingDown) {
                    co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidState,
                                                                        "Daemon is shutting down");
                }
                if (outcome == ListWaitOutcome::Canceled) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::OperationCancelled, "List wait canceled");
                }
                hasSeq = co_await readCurrentSeq();
                etagBefore = (allowEtag && hasSeq) ? formatListEtag(seqBefore, req) : std::string{};
                if (outcome == ListWaitOutcome::TimedOut &&
                    (!hasSeq || seqBefore <= waitBaselineSeq)) {
                    ListResponse timedOutResp;
                    timedOutResp.totalCount = 0;
                    timedOutResp.queryInfo = "timed_out";
                    timedOutResp.changeSeq = seqBefore;
                    timedOutResp.etag = etagBefore;
                    timedOutResp.unchanged = true;
                    timedOutResp.timedOut = true;
                    timedOutResp.listStats["wait_timed_out"] = "1";
                    co_return timedOutResp;
                }
            }
        } else if (afterSeqMatches) {
            ListResponse unchangedResp;
            unchangedResp.totalCount = 0;
            unchangedResp.queryInfo = "unchanged";
            unchangedResp.changeSeq = seqBefore;
            unchangedResp.etag = etagBefore;
            unchangedResp.unchanged = true;
            unchangedResp.listStats["after_seq_short_circuit"] = "1";
            co_return unchangedResp;
        } else if (req.afterSeq == 0 && etagMatches) {
            ListResponse unchangedResp;
            unchangedResp.totalCount = 0;
            unchangedResp.queryInfo = "unchanged";
            unchangedResp.changeSeq = seqBefore;
            unchangedResp.etag = etagBefore;
            unchangedResp.unchanged = true;
            unchangedResp.listStats["etag_short_circuit"] = "1";
            co_return unchangedResp;
        }
        const auto listAttemptStart = std::chrono::steady_clock::now();
        const uint32_t listInflightLimit = effectiveListConcurrencyLimit();
        const uint32_t listAdmissionWaitMs = TuneAdvisor::listAdmissionWaitMs();
        auto inflightGuard = co_await acquireBoundedAdmission(
            state_->stats.listRequestsActive, state_->stats.listRequestsRejected, listInflightLimit,
            listAdmissionWaitMs, &g_testListInflightOverride, listWaitQueue_);
        if (listInflightLimit > 0 && !inflightGuard) {
            recordListLatencySample(
                static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                          std::chrono::steady_clock::now() - listAttemptStart)
                                          .count()),
                listInflightLimit, /*contention=*/true);
            co_return admission::makeBusyError("List concurrency limit reached",
                                               admission::captureSnapshot(serviceManager_, state_));
        }

        const auto requestStart = std::chrono::steady_clock::now();
        const uint32_t observedListInFlight = static_cast<uint32_t>(std::max<uint64_t>(
            1u, state_->stats.listRequestsActive.load(std::memory_order_relaxed)));
        struct ListLatencyScope {
            RequestDispatcher* self;
            std::chrono::steady_clock::time_point start;
            uint32_t inFlight;
            ~ListLatencyScope() {
                const auto us = static_cast<uint64_t>(
                    std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(
                                             std::chrono::steady_clock::now() - start)
                                             .count()));
                self->recordListLatencySample(us, inFlight, false);
            }
        } listLatencyScope{this, requestStart, observedListInFlight};
        auto appContext = serviceManager_->getAppContext();
        auto docService = app::services::makeDocumentService(appContext);

        app::services::ListDocumentsRequest serviceReq;

        serviceReq.limit = static_cast<int>(req.limit);
        serviceReq.offset = static_cast<int>(req.offset);
        if (req.recentCount > 0) {
            serviceReq.recent = static_cast<int>(req.recentCount);
        } else if (req.recent) {
            serviceReq.recent = static_cast<int>(req.limit);
        }

        serviceReq.format = req.format;
        serviceReq.sortBy = req.sortBy;
        if (req.sortBy == "name" || req.sortBy == "hash") {
            serviceReq.sortOrder = "asc";
        }
        serviceReq.reverse = req.reverse;
        serviceReq.verbose = req.verbose;
        serviceReq.showSnippets = req.showSnippets && !req.noSnippets;
        serviceReq.snippetLength = req.snippetLength;
        serviceReq.showMetadata = req.showMetadata;
        serviceReq.showTags = req.showTags;
        serviceReq.groupBySession = req.groupBySession;
        serviceReq.pathsOnly = req.pathsOnly;
        if (req.pathsOnly) {
            serviceReq.showSnippets = false;
            serviceReq.showMetadata = false;
            serviceReq.showTags = false;
        }

        serviceReq.type = req.fileType;
        serviceReq.mime = req.mimeType;
        serviceReq.extension = req.extensions;
        serviceReq.binary = req.binaryOnly;
        serviceReq.text = req.textOnly;

        serviceReq.createdAfter = req.createdAfter;
        serviceReq.createdBefore = req.createdBefore;
        serviceReq.modifiedAfter = req.modifiedAfter;
        serviceReq.modifiedBefore = req.modifiedBefore;
        serviceReq.indexedAfter = req.indexedAfter;
        serviceReq.indexedBefore = req.indexedBefore;

        serviceReq.changes = req.showChanges;
        serviceReq.since = req.sinceTime;
        serviceReq.diffTags = req.showDiffTags;
        serviceReq.showDeleted = req.showDeleted;
        serviceReq.changeWindow = req.changeWindow;

        serviceReq.tags = req.tags;
        if (!req.filterTags.empty()) {
            std::istringstream ss(req.filterTags);
            std::string tag;
            while (std::getline(ss, tag, ',')) {
                tag.erase(0, tag.find_first_not_of(" \t"));
                tag.erase(tag.find_last_not_of(" \t") + 1);
                if (!tag.empty()) {
                    serviceReq.tags.push_back(tag);
                }
            }
        }
        serviceReq.matchAllTags = req.matchAllTags;

        // Map metadata key-value filters
        serviceReq.metadataFilters = req.metadataFilters;
        serviceReq.matchAllMetadata = req.matchAllMetadata;
        serviceReq.latestPerName = req.latestPerName;

        // Session filtering
        if (!req.sessionId.empty()) {
            serviceReq.sessionId = req.sessionId;
        }

        // Collection filtering (always ANDed)
        if (!req.collection.empty()) {
            serviceReq.collection = req.collection;
        }

        if (!req.namePattern.empty()) {
            serviceReq.pattern = req.namePattern;
        }

        // Offload the list operation to a worker thread. On large corpora (48k+ docs),
        // a full list scan can block for 1s+. Running this on the ASIO reactor thread
        // paralyzes the IPC event loop, preventing other clients from being served.
        const auto serviceStart = std::chrono::steady_clock::now();
        auto result = co_await yams::daemon::dispatch::offload_to_worker(
            serviceManager_, "documents.list",
            [docService, serviceReq]() { return docService->list(serviceReq); });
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

        const auto mapStart = std::chrono::steady_clock::now();
        ListResponse response = yams::daemon::dispatch::makeListResponse(
            serviceResp.totalFound,
            yams::daemon::dispatch::ListEntryMapper::mapToListEntries(serviceResp.documents));

        const auto mapMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - mapStart)
                               .count();
        const auto mapUs = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - mapStart)
                               .count();
        const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();
        const auto totalUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();

        response.queryInfo = serviceResp.queryInfo;
        response.changeSeq = seqBefore;
        response.etag = etagBefore;
        response.unchanged = false;
        response.listStats["service_execution_time_ms"] =
            std::to_string(serviceResp.executionTimeMs);
        response.listStats["phase_dispatch_service_ms"] = std::to_string(serviceMs);
        response.listStats["phase_dispatch_service_us"] = std::to_string(serviceUs);
        response.listStats["phase_dispatch_map_ms"] = std::to_string(mapMs);
        response.listStats["phase_dispatch_map_us"] = std::to_string(mapUs);
        response.listStats["phase_dispatch_total_ms"] = std::to_string(totalMs);
        response.listStats["phase_dispatch_total_us"] = std::to_string(totalUs);
        co_return response;
    } catch (const std::exception& e) {
        spdlog::error("[handleListRequest] Exception: {}", e.what());
        co_return yams::daemon::dispatch::makeErrorResponse(
            ErrorCode::InternalError, std::string("List failed: ") + e.what());
    } catch (...) {
        spdlog::error("[handleListRequest] Unknown exception");
        co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                            "List failed: unknown error");
    }
}

boost::asio::awaitable<Response> RequestDispatcher::handleGrepRequest(const GrepRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "grep", [this, req]() -> boost::asio::awaitable<Response> {
            const auto grepAttemptStart = std::chrono::steady_clock::now();
            const uint32_t grepInflightLimit = effectiveGrepConcurrencyLimit();
            const uint32_t grepAdmissionWaitMs = TuneAdvisor::grepAdmissionWaitMs();
            auto grepInflightGuard = co_await acquireBoundedAdmission(
                state_->stats.grepRequestsActive, state_->stats.grepRequestsRejected,
                grepInflightLimit, grepAdmissionWaitMs, nullptr, grepWaitQueue_);
            if (grepInflightLimit > 0 && !grepInflightGuard) {
                recordGrepLatencySample(
                    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                              std::chrono::steady_clock::now() - grepAttemptStart)
                                              .count()),
                    grepInflightLimit, /*contention=*/true);
                co_return admission::makeBusyError(
                    "Grep concurrency limit reached",
                    admission::captureSnapshot(serviceManager_, state_));
            }

            const auto grepAdmittedAt = std::chrono::steady_clock::now();
            const uint32_t observedGrepInFlight = static_cast<uint32_t>(std::max<uint64_t>(
                1u, state_->stats.grepRequestsActive.load(std::memory_order_relaxed)));
            struct GrepLatencyScope {
                RequestDispatcher* self;
                std::chrono::steady_clock::time_point start;
                uint32_t inFlight;
                ~GrepLatencyScope() {
                    const auto us = static_cast<uint64_t>(
                        std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(
                                                 std::chrono::steady_clock::now() - start)
                                                 .count()));
                    self->recordGrepLatencySample(us, inFlight, false);
                }
            } grepLatencyScope{this, grepAdmittedAt, observedGrepInFlight};

            auto appContext = serviceManager_->getAppContext();
            auto grepService = app::services::makeGrepService(appContext);
            app::services::GrepRequest serviceReq;
            serviceReq.pattern = req.pattern;
            serviceReq.scopePathPrefix = req.scopePathPrefix;
            if (!req.paths.empty()) {
                serviceReq.paths = req.paths;
            } else if (!req.path.empty()) {
                serviceReq.paths.push_back(req.path);
            }
            serviceReq.includePatterns = req.includePatterns;
            serviceReq.recursive = req.recursive;
            if (req.contextLines > 0) {
                serviceReq.context = serviceReq.beforeContext = serviceReq.afterContext =
                    req.contextLines;
            } else {
                serviceReq.beforeContext = req.beforeContext;
                serviceReq.afterContext = req.afterContext;
                serviceReq.context = 0;
            }
            serviceReq.ignoreCase = req.caseInsensitive;
            serviceReq.word = req.wholeWord;
            serviceReq.invert = req.invertMatch;
            serviceReq.literalText = req.literalText;
            serviceReq.lineNumbers = req.showLineNumbers;
            serviceReq.withFilename = req.showFilename && !req.noFilename;
            serviceReq.count = req.countOnly;
            serviceReq.filesWithMatches = req.filesOnly;
            serviceReq.filesWithoutMatch = req.filesWithoutMatch;
            serviceReq.pathsOnly = req.pathsOnly;
            serviceReq.colorMode = req.colorMode;
            serviceReq.regexOnly = req.regexOnly;
            serviceReq.semanticLimit = static_cast<int>(req.semanticLimit);
            serviceReq.tags = req.filterTags;
            serviceReq.matchAllTags = req.matchAllTags;
            serviceReq.maxCount = static_cast<int>(req.maxMatches);
            serviceReq.useSession = req.useSession;
            serviceReq.sessionName = req.sessionName;
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.grep",
                [grepService, serviceReq = std::move(serviceReq)]() mutable {
                    return grepService->grep(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& serviceResp = result.value();
            // Special handling: when pathsOnly is requested, the app-level GrepService
            // intentionally omits per-file match details and instead populates the shared
            // pathsOnly projection. Map those paths into lightweight GrepMatch entries so daemon
            // clients (and tests) can observe results via the standard matches field.
            if (req.pathsOnly) {
                GrepResponse response;
                response.filesSearched = serviceResp.filesSearched;
                response.regexMatches = static_cast<uint64_t>(serviceResp.regexMatches);
                response.semanticMatches = static_cast<uint64_t>(serviceResp.semanticMatches);
                response.executionTimeMs = serviceResp.executionTimeMs;
                response.queryInfo = serviceResp.queryInfo;
                response.searchStats.insert(serviceResp.searchStats.begin(),
                                            serviceResp.searchStats.end());
                response.filesWith = std::move(serviceResp.filesWith);
                if (req.filesWithoutMatch) {
                    response.filesWithout = std::move(serviceResp.filesWithout);
                }
                response.pathsOnly = std::move(serviceResp.pathsOnly);
                for (const auto& path : serviceResp.pathsOnly) {
                    GrepMatch dm;
                    dm.file = path;
                    dm.lineNumber = 0;
                    dm.line = std::string();
                    dm.contextBefore = {};
                    dm.contextAfter = {};
                    dm.matchType = "path"; // indicate path-only emission
                    dm.confidence = 1.0;
                    response.matches.push_back(std::move(dm));
                }
                response.totalMatches = response.matches.size();
                co_return response;
            }
            constexpr std::size_t kDefaultResultWindow = 20;
            const bool applyDefaultWindow =
                !(req.countOnly || req.filesOnly || req.filesWithoutMatch || req.pathsOnly);
            const std::size_t window =
                applyDefaultWindow ? req.resultLimit.value_or(kDefaultResultWindow) : 0;
            auto selection = grep_result_window::select(serviceResp.results, window);
            GrepResponse response;
            response.filesSearched = serviceResp.filesSearched;
            response.matches = std::move(selection.matches);
            if (req.filesOnly || req.countOnly) {
                // These modes carry no line records; without this a client reading
                // `matches` sees an empty answer.
                response.matches = grep_result_window::summarize(
                    serviceResp.results, serviceResp.filesWith, req.filesOnly);
            } else if (req.filesWithoutMatch) {
                response.matches.clear();
                response.matches.reserve(serviceResp.filesWithout.size());
                for (const auto& filePath : serviceResp.filesWithout) {
                    GrepMatch m;
                    m.file = filePath;
                    m.lineNumber = 0;
                    m.matchType = "file_without_match";
                    response.matches.push_back(std::move(m));
                }
            }
            response.totalMatches = serviceResp.totalMatches;
            response.regexMatches = static_cast<uint64_t>(serviceResp.regexMatches);
            response.semanticMatches = static_cast<uint64_t>(serviceResp.semanticMatches);
            response.executionTimeMs = serviceResp.executionTimeMs;
            response.queryInfo = serviceResp.queryInfo;
            response.searchStats.insert(serviceResp.searchStats.begin(),
                                        serviceResp.searchStats.end());
            response.searchStats["result_window_input_matches"] =
                std::to_string(selection.stats.inputMatches);
            response.searchStats["result_window_unique_matches"] =
                std::to_string(selection.stats.uniqueMatches);
            response.searchStats["result_window_emitted_matches"] =
                std::to_string(selection.stats.emittedMatches);
            response.searchStats["result_window_duplicates_removed"] =
                std::to_string(selection.stats.inputMatches - selection.stats.uniqueMatches);
            response.searchStats["result_window_truncated"] =
                std::to_string(selection.stats.uniqueMatches - selection.stats.emittedMatches);
            response.searchStats["result_window_limit"] = std::to_string(window);
            response.filesWith = std::move(serviceResp.filesWith);
            if (req.filesWithoutMatch) {
                response.filesWithout = std::move(serviceResp.filesWithout);
            }
            response.pathsOnly = std::move(serviceResp.pathsOnly);
            co_return response;
        });
}

} // namespace yams::daemon
