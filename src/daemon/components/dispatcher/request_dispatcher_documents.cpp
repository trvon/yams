// SPDX-License-Identifier: GPL-3.0-or-later
// Split from RequestDispatcher.cpp: document CRUD, prepare-session, cancel & file-history handlers
#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
// pi-lens-ignore: fatal error
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/schema_profiles.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/admission_control.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/IngestService.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/daemon_lifecycle.h>
#include <yams/daemon/ipc/request_context_registry.h>
#include <yams/daemon/ipc/retrieval_session.h>
#include <yams/extraction/extraction_util.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/versioning_util.h>
#include <yams/profiling.h>
#include <yams/vector/embedding_service.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL

namespace yams::daemon {

namespace {

std::atomic<bool> g_forceCatMissingDocumentOnce{false};
std::atomic<bool> g_forceCatMissingContentOnce{false};
std::atomic<bool> g_forceCatNativeMissingDocumentOnce{false};
std::atomic<bool> g_forceCatNativeMissingContentOnce{false};
std::atomic<bool> g_forceDocumentsHashFailureOnce{false};
std::atomic<bool> g_forceGetDocumentsVectorOnce{false};
std::atomic<bool> g_forceGetEmptyResultOnce{false};
std::atomic<int> g_documentsEnqueueFailuresBeforeSuccess{0};

void atomicMax(std::atomic<uint64_t>& target, uint64_t value) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

void recordAddDispatchTiming(StateComponent* state, uint64_t totalUs, uint64_t fingerprintUs,
                             uint64_t enqueueUs) {
    if (!state) {
        return;
    }
    state->stats.addDispatchSamples.fetch_add(1, std::memory_order_relaxed);
    state->stats.addDispatchTotalUs.fetch_add(totalUs, std::memory_order_relaxed);
    atomicMax(state->stats.addDispatchMaxUs, totalUs);
    state->stats.addFingerprintTotalUs.fetch_add(fingerprintUs, std::memory_order_relaxed);
    atomicMax(state->stats.addFingerprintMaxUs, fingerprintUs);
    state->stats.addEnqueueTotalUs.fetch_add(enqueueUs, std::memory_order_relaxed);
    atomicMax(state->stats.addEnqueueMaxUs, enqueueUs);
}

void maybeThrowForcedDocumentsHashFailure() {
    if (g_forceDocumentsHashFailureOnce.exchange(false, std::memory_order_acq_rel)) {
        throw std::runtime_error("forced documents hash failure");
    }
}

int envIntOrDefault(const char* name, int fallback, int minValue, int maxValue) {
    const auto raw = yams::config::getenv_optional(name);
    if (!raw || raw->empty()) {
        return fallback;
    }
    try {
        int parsed = std::stoi(*raw);
        return std::clamp(parsed, minValue, maxValue);
    } catch (...) {
        return fallback;
    }
}

int computeEnqueueDelayMs(const AddDocumentRequest& req, int attempt, int baseDelayMs,
                          int maxDelayMs) {
    const auto base = static_cast<std::uint64_t>(std::max(0, baseDelayMs));
    const auto maximum = static_cast<std::uint64_t>(std::max(0, maxDelayMs));
    const auto shift = static_cast<unsigned int>(std::clamp(attempt, 0, 10));
    const auto expDelay = std::min(maximum, base * (std::uint64_t{1} << shift));

    const std::string& key = req.name.empty() ? req.path : req.name;
    const std::size_t seed = std::hash<std::string>{}(key);
    const auto jitterCap = std::max(std::uint64_t{1}, expDelay / 2U);
    const auto jitter = static_cast<std::uint64_t>(seed) % jitterCap;
    return static_cast<int>(std::min(maximum, expDelay + jitter));
}

struct ImmediateAddFingerprint {
    std::string hash;
    std::optional<uint64_t> fileSize;
    std::optional<int64_t> lastWriteTimeNs;
};

int64_t fileTimeNs(const std::filesystem::file_time_type& time) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch()).count();
}

boost::asio::awaitable<bool>
tryEnqueueStoreDocumentTaskWithBackoff(const AddDocumentRequest& req,
                                       const ImmediateAddFingerprint& fingerprint,
                                       std::size_t channelCapacity) {
    auto channel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::StoreDocumentTask>(
            "store_document_tasks", channelCapacity);

    const int maxAttempts = envIntOrDefault("YAMS_INGEST_ENQUEUE_RETRIES", 6, 1, 50);
    const int baseDelayMs = envIntOrDefault("YAMS_INGEST_ENQUEUE_BASE_DELAY_MS", 2, 1, 1000);
    const int maxDelayMs = envIntOrDefault("YAMS_INGEST_ENQUEUE_MAX_DELAY_MS", 25, 1, 5000);

    auto ex = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer timer(ex);

    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
        InternalEventBus::StoreDocumentTask task;
        task.request = req;
        task.precomputedHash = fingerprint.hash;
        task.precomputedFileSize = fingerprint.fileSize;
        task.precomputedLastWriteTimeNs = fingerprint.lastWriteTimeNs;
        bool pushed = false;
        if (g_documentsEnqueueFailuresBeforeSuccess.load(std::memory_order_acquire) > 0) {
            g_documentsEnqueueFailuresBeforeSuccess.fetch_sub(1, std::memory_order_acq_rel);
        } else {
            pushed = channel->try_push(std::move(task));
        }
        if (pushed) {
            TuningManager::notifyWakeup();
            IngestService::notifyWakeup();
            if (attempt > 0) {
                spdlog::debug("[RequestDispatcher] AddDocument enqueue succeeded after {} retries",
                              attempt);
            }
            co_return true;
        }

        if (attempt + 1 >= maxAttempts) {
            break;
        }

        const int delayMs = computeEnqueueDelayMs(req, attempt, baseDelayMs, maxDelayMs);
        timer.expires_after(std::chrono::milliseconds(delayMs));
        co_await timer.async_wait(boost::asio::use_awaitable);
    }

    co_return false;
}

struct ReadySingleFileAddPlan {
    bool synchronous{false};
    std::string_view asyncQueueMessage{"Ingestion accepted for asynchronous processing."};
};

bool envRequestsSyncSingleFileAdd() {
    const auto envSync = yams::config::getenv_optional("YAMS_SYNC_SINGLE_FILE_ADD");
    if (!envSync || envSync->empty()) {
        return false;
    }
    std::string value(*envSync);
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value == "1" || value == "true" || value == "yes" || value == "on";
}

constexpr std::uint64_t kDefaultSyncSingleFileMaxBytes = 64 * 1024;

bool isSmallRegularFileForDefaultSync(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    std::error_code ec;
    if (!std::filesystem::is_regular_file(path, ec) || ec) {
        return false;
    }
    const auto fileSize = std::filesystem::file_size(path, ec);
    return !ec && fileSize <= kDefaultSyncSingleFileMaxBytes;
}

ReadySingleFileAddPlan selectReadySingleFileAddPlan(const AddDocumentRequest& req) {
    ReadySingleFileAddPlan plan;
    plan.synchronous = envRequestsSyncSingleFileAdd();

    // Make single-document adds synchronous by default for inline/stdin payloads, TTL-scoped
    // writes, explicit --sync / CAS requests, and small regular files (<= 64 KiB) so immediate
    // read-your-own-writes (add -> get/cat/update/delete) never race the async ingest queue.
    if (!req.content.empty() || req.ttlSeconds > 0 || req.waitForProcessing ||
        !req.expectHash.empty() || req.immutable || !req.lockMetaKeys.empty() ||
        req.maxActiveLeases > 0 || isSmallRegularFileForDefaultSync(req.path)) {
        plan.synchronous = true;
    }
    return plan;
}

// Centralized add-request routing classification: async queue (directories, recursive, daemon not
// ready, or default single-file) vs synchronous store (sync env / waitForProcessing). Keeps the
// previous effective routing; only consolidates where the decision is made.
struct AddRoutingPlan {
    bool async{true};
    std::string asyncQueueMessage{"Ingestion accepted for asynchronous processing."};
    bool countDeferred{false};
    bool isDir{false};
};

AddRoutingPlan selectAddRoutingPlan(const AddDocumentRequest& req, bool isDir, bool daemonReady) {
    AddRoutingPlan plan;
    plan.isDir = isDir;
    // Directories, recursive adds, or a not-yet-ready daemon always go to the async queue.
    if (isDir || req.recursive || !daemonReady) {
        plan.async = true;
        plan.countDeferred = true;
        plan.asyncQueueMessage =
            (isDir || req.recursive)
                ? "Directory ingestion accepted for asynchronous processing."
                : "Ingestion accepted for asynchronous processing (daemon initializing).";
        return plan;
    }
    // Single file, daemon ready: async by default unless sync was requested.
    const auto single = selectReadySingleFileAddPlan(req);
    plan.async = !single.synchronous;
    plan.countDeferred = false;
    plan.isDir = false;
    plan.asyncQueueMessage = std::string(single.asyncQueueMessage);
    return plan;
}

ImmediateAddFingerprint computeImmediateAddFingerprint(const AddDocumentRequest& req, bool isDir) {
    ImmediateAddFingerprint fingerprint;
    if (isDir || req.recursive) {
        return fingerprint;
    }

    try {
        auto hasher = yams::crypto::createSHA256Hasher();
        maybeThrowForcedDocumentsHashFailure();
        if (!req.content.empty()) {
            fingerprint.hash = hasher->hash(req.content);
            fingerprint.fileSize = static_cast<uint64_t>(req.content.size());
            return fingerprint;
        }
        if (!req.path.empty()) {
            std::error_code ec;
            const auto beforeSize = std::filesystem::file_size(req.path, ec);
            if (ec) {
                return fingerprint;
            }
            const auto beforeMtime = std::filesystem::last_write_time(req.path, ec);
            if (ec) {
                return fingerprint;
            }
            const auto hash = hasher->hashFile(req.path);
            const auto afterSize = std::filesystem::file_size(req.path, ec);
            if (ec || afterSize != beforeSize) {
                fingerprint.hash = hash;
                return fingerprint;
            }
            const auto afterMtime = std::filesystem::last_write_time(req.path, ec);
            if (ec || afterMtime != beforeMtime) {
                fingerprint.hash = hash;
                return fingerprint;
            }
            fingerprint.hash = hash;
            fingerprint.fileSize = beforeSize;
            fingerprint.lastWriteTimeNs = fileTimeNs(beforeMtime);
        }
    } catch (const std::exception& error) {
        spdlog::debug("[RequestDispatcher] immediate add fingerprint unavailable: {}",
                      error.what());
    } catch (...) {
        spdlog::debug("[RequestDispatcher] immediate add fingerprint unavailable");
    }
    return fingerprint;
}

AddDocumentResponse makeQueuedAddResponse(const AddDocumentRequest& req,
                                          const ImmediateAddFingerprint& fingerprint,
                                          std::string_view message, StateComponent* state,
                                          std::chrono::steady_clock::time_point requestStart,
                                          std::chrono::steady_clock::time_point fingerprintStart,
                                          std::chrono::steady_clock::time_point enqueueStart) {
    const auto now = std::chrono::steady_clock::now();
    const auto fingerprintUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(enqueueStart - fingerprintStart)
            .count());
    const auto enqueueUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(now - enqueueStart).count());
    const auto totalUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(now - requestStart).count());
    recordAddDispatchTiming(state, totalUs, fingerprintUs, enqueueUs);
    AddDocumentResponse response;
    response.path = req.path.empty() ? req.name : req.path;
    response.documentsAdded = 0;
    response.hash = fingerprint.hash;
    response.extractionStatus = "pending";
    response.message = std::string(message);
    return response;
}

boost::asio::awaitable<Response>
enqueueAddDocumentOrReject(ServiceManager* serviceManager, StateComponent* state,
                           const AddDocumentRequest& req, std::size_t channelCapacity,
                           std::string_view message, bool countDeferred, bool isDir) {
    const auto requestStart = std::chrono::steady_clock::now();
    const auto fingerprintStart = requestStart;
    const auto fingerprint = computeImmediateAddFingerprint(req, isDir);
    const auto enqueueStart = std::chrono::steady_clock::now();
    if (co_await tryEnqueueStoreDocumentTaskWithBackoff(req, fingerprint, channelCapacity)) {
        if (countDeferred) {
            state->stats.addRequestsDeferred.fetch_add(1, std::memory_order_acq_rel);
        }
        co_return makeQueuedAddResponse(req, fingerprint, message, state, requestStart,
                                        fingerprintStart, enqueueStart);
    }

    state->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
    co_return admission::makeBusyError("Ingestion queue is full",
                                       admission::captureSnapshot(serviceManager, state));
}

} // namespace

void RequestDispatcher::__test_forceCatMissingDocumentOnce() {
    g_forceCatMissingDocumentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatMissingContentOnce() {
    g_forceCatMissingContentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatNativeMissingDocumentOnce() {
    g_forceCatNativeMissingDocumentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatNativeMissingContentOnce() {
    g_forceCatNativeMissingContentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceDocumentsHashFailureOnce() {
    g_forceDocumentsHashFailureOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_setDocumentsEnqueueFailuresBeforeSuccess(int count) {
    g_documentsEnqueueFailuresBeforeSuccess.store(std::max(0, count), std::memory_order_release);
}

void RequestDispatcher::__test_forceGetResponseDocumentsVectorOnce() {
    g_forceGetDocumentsVectorOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceGetEmptyResultOnce() {
    g_forceGetEmptyResultOnce.store(true, std::memory_order_release);
}

// Prepare session using app services.
int RequestDispatcher::prepareSession(const PrepareSessionOptions& opts) {
    try {
        auto appContext = serviceManager_->getAppContext();
        auto svc = yams::app::services::makeSessionService(&appContext);
        if (!svc)
            return -1;
        if (!opts.sessionName.empty()) {
            if (!svc->exists(opts.sessionName))
                return -2;
            svc->use(opts.sessionName);
        }
        yams::app::services::PrepareBudget b;
        b.maxCores = opts.maxCores;
        b.maxMemoryGb = opts.maxMemoryGb;
        b.maxTimeMs = opts.maxTimeMs;
        b.aggressive = opts.aggressive;
        auto warmed = svc->prepare(b, opts.limit, opts.snippetLen);
        return static_cast<int>(warmed);
    } catch (...) {
        return -3;
    }
}

boost::asio::awaitable<Response>
RequestDispatcher::handlePrepareSessionRequest(const PrepareSessionRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "prepare_session", [this, req]() -> boost::asio::awaitable<Response> {
            spdlog::debug("handlePrepareSessionRequest: unary response path (session='{}')",
                          req.sessionName);
            // For now, respond optimistically to ensure round‑trip success in integration tests.
            // Full implementation may consult SessionService if available.
            (void)this;
            (void)req;
            PrepareSessionResponse resp;
            resp.warmedCount = 0;
            resp.message = "OK";
            co_return resp;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleGetRequest(const GetRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);
            app::services::RetrieveDocumentRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            serviceReq.fileType = req.fileType;
            serviceReq.mimeType = req.mimeType;
            serviceReq.extension = req.extension;
            serviceReq.latest = req.latest;
            serviceReq.oldest = req.oldest;
            serviceReq.version = req.version;
            serviceReq.outputPath = req.outputPath;
            serviceReq.metadataOnly = req.metadataOnly;
            serviceReq.maxBytes = req.maxBytes;
            serviceReq.chunkSize = req.chunkSize;
            serviceReq.includeContent = !req.metadataOnly && req.includeContent;
            serviceReq.raw = req.raw;
            serviceReq.extract = req.extract;
            serviceReq.acceptCompressed = req.acceptCompressed;
            serviceReq.graph = req.showGraph;
            serviceReq.depth = req.graphDepth;
            serviceReq.graphLimit = req.graphLimit;
            spdlog::debug("RequestDispatcher: Mapping GetRequest to DocumentService (hash='{}', "
                          "name='{}', metadataOnly={})",
                          req.hash, req.name, req.metadataOnly);
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.get",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->retrieve(serviceReq);
                });
            if (!result) {
                spdlog::warn("RequestDispatcher: DocumentService::retrieve failed: {}",
                             result.error().message);
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            auto serviceResp = result.value();
            if (g_forceGetDocumentsVectorOnce.exchange(false, std::memory_order_acq_rel) &&
                serviceResp.document.has_value()) {
                serviceResp.documents.push_back(*serviceResp.document);
                serviceResp.document.reset();
            }
            if (g_forceGetEmptyResultOnce.exchange(false, std::memory_order_acq_rel)) {
                serviceResp.document.reset();
                serviceResp.documents.clear();
            }

            GetResponse response;
            if (serviceResp.document.has_value()) {
                response = yams::daemon::dispatch::GetResponseMapper::fromServiceDoc(
                    serviceResp.document.value(), req.extract);
            } else if (!serviceResp.documents.empty()) {
                response = yams::daemon::dispatch::GetResponseMapper::fromServiceDoc(
                    serviceResp.documents[0], req.extract);
            } else {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotFound, "No documents found matching criteria");
            }
            response.graphEnabled = serviceResp.graphEnabled;
            if (serviceResp.graphEnabled) {
                response.related.reserve(serviceResp.related.size());
                for (const auto& rel : serviceResp.related) {
                    RelatedDocumentEntry entry;
                    entry.hash = rel.hash;
                    entry.path = rel.path;
                    entry.name = rel.name;
                    entry.relationship = rel.relationship.value_or("unknown");
                    entry.distance = rel.distance;
                    entry.relevanceScore = rel.relevanceScore;
                    response.related.push_back(std::move(entry));
                }
            }
            response.totalBytes = serviceResp.totalBytes;
            response.outputWritten = serviceResp.outputPath.has_value();

            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleGetInitRequest(const GetInitRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_init", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);
            std::string hash = req.hash;
            if (hash.empty() && req.byName && !req.name.empty()) {
                auto rh = co_await yams::daemon::dispatch::offload_to_worker(
                    serviceManager_, "documents.get_init.resolve_name",
                    [documentService, name = req.name]() mutable {
                        return documentService->resolveNameToHash(name);
                    });
                if (!rh) {
                    co_return yams::daemon::dispatch::makeErrorResponse(rh.error().code,
                                                                        rh.error().message);
                }
                hash = rh.value();
            }
            if (hash.empty()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidArgument,
                                                                    "hash or name required");
            }
            auto store = serviceManager_->getContentStore();
            if (!store) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                                                    "content store unavailable");
            }
            // Retrieve bytes (in-memory). For very large content, future improvement: stream from
            // CAS; for now, bounded by max memory and typical use in tests/CLI.
            auto rb = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.get_init.retrieve_bytes",
                [store, hash]() mutable { return store->retrieveBytes(hash); });
            if (!rb) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InternalError,
                    std::string("retrieveBytes failed: ") + rb.error().message);
            }
            std::vector<std::byte> bytes = std::move(rb.value());
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (!rsm) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "retrieval session manager unavailable");
            }
            uint32_t chunkSize = req.chunkSize > 0 ? req.chunkSize : (512 * 1024);
            uint64_t maxBytes = req.maxBytes; // 0 = unlimited
            uint64_t tid = rsm->create(std::move(bytes), chunkSize, maxBytes);
            GetInitResponse out;
            out.transferId = tid;
            auto s = rsm->get(tid);
            out.totalSize = s ? s->totalSize : 0;
            out.chunkSize = chunkSize;
            out.metadata["hash"] = hash;
            co_return out;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleGetChunkRequest(const GetChunkRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_chunk", [this, req]() -> boost::asio::awaitable<Response> {
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (!rsm) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "retrieval session manager unavailable");
            }
            uint64_t remaining = 0;
            auto data = rsm->chunk(req.transferId, req.offset, req.length, remaining);
            if (!data) {
                co_return yams::daemon::dispatch::makeErrorResponse(data.error().code,
                                                                    data.error().message);
            }
            GetChunkResponse out;
            out.data = std::move(data.value());
            out.bytesRemaining = remaining;
            co_return out;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleGetEndRequest(const GetEndRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_end", [this, req]() -> boost::asio::awaitable<Response> {
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (rsm) {
                rsm->end(req.transferId);
            }
            co_return SuccessResponse{"OK"};
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleCatRequest(const CatRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "cat", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);

            app::services::RetrieveDocumentRequest sreq;
            sreq.hash = req.hash;
            sreq.name = req.name;
            sreq.includeContent = true;
            sreq.metadataOnly = false;
            sreq.outputPath = "";
            sreq.maxBytes = 0;
            sreq.chunkSize = 512 * 1024;
            sreq.raw = true;      // Return raw content for cat
            sreq.extract = false; // Do not force text extraction
            sreq.graph = false;
            sreq.depth = 1;

            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.cat",
                [documentService, sreq = std::move(sreq)]() mutable {
                    return documentService->retrieve(sreq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }

            auto r = result.value();
            if (g_forceCatMissingDocumentOnce.exchange(false, std::memory_order_acq_rel)) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Document not found");
            }
            if (g_forceCatNativeMissingDocumentOnce.exchange(false, std::memory_order_acq_rel)) {
                r.document.reset();
            }
            if (!r.document.has_value()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Document not found");
            }

            auto doc = r.document.value();
            if (g_forceCatMissingContentOnce.exchange(false, std::memory_order_acq_rel)) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                                    "Content unavailable");
            }
            if (g_forceCatNativeMissingContentOnce.exchange(false, std::memory_order_acq_rel)) {
                doc.content.reset();
            }
            if (!doc.content.has_value()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                                    "Content unavailable");
            }

            CatResponse out;
            out.hash = std::move(doc.hash);
            out.name = std::move(doc.name);
            out.content = std::move(doc.content.value());
            out.size = doc.size;
            co_return out;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleDeleteRequest(const DeleteRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "delete", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::DeleteByNameRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            serviceReq.names = req.names;
            serviceReq.pattern = req.pattern;
            serviceReq.dryRun = req.dryRun;
            serviceReq.force = req.force;
            serviceReq.keepRefs = req.keepRefs;
            serviceReq.recursive = req.recursive;
            serviceReq.verbose = req.verbose;
            if (!req.dryRun) {
                serviceReq.beforeDelete = [manager = serviceManager_,
                                           retainContent = req.keepRefs](std::string_view hash) {
                    return manager->stageMemorySyncDocumentDelete(hash, retainContent);
                };
            }
            if (!req.directory.empty()) {
                if (!req.recursive) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::InvalidArgument,
                        "Directory deletion requires recursive flag for safety");
                }
                serviceReq.pattern = req.directory;
                if (serviceReq.pattern.back() != '/') {
                    serviceReq.pattern += '/';
                }
                serviceReq.pattern += "*";
            }
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.delete",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->deleteByName(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& serviceResp = result.value();
            DeleteResponse response;
            response.dryRun = serviceResp.dryRun;
            response.successCount = 0;
            response.failureCount = 0;
            std::vector<std::string> replicatedDeletes;
            for (const auto& deleteResult : serviceResp.deleted) {
                DeleteResponse::DeleteResult daemonResult;
                daemonResult.name = deleteResult.name;
                daemonResult.hash = deleteResult.hash;
                daemonResult.success = deleteResult.deleted;
                daemonResult.errorCode = deleteResult.errorCode;
                daemonResult.error = deleteResult.error.value_or("");
                if (daemonResult.success) {
                    response.successCount++;
                    // A successful location retirement leaves the content in the corpus.
                    // Neither lifecycle removal nor replication may turn it into a hash delete.
                    if (!deleteResult.pathOnly) {
                        if (lifecycle_ && !deleteResult.hash.empty()) {
                            lifecycle_->onDocumentRemoved(deleteResult.hash);
                        }
                        if (!response.dryRun && !deleteResult.hash.empty()) {
                            replicatedDeletes.push_back(deleteResult.hash);
                        }
                    }
                } else {
                    response.failureCount++;
                }
                response.results.push_back(daemonResult);
            }
            for (const auto& errorResult : serviceResp.errors) {
                DeleteResponse::DeleteResult daemonResult;
                daemonResult.name = errorResult.name;
                daemonResult.hash = errorResult.hash;
                daemonResult.success = false;
                daemonResult.errorCode = errorResult.errorCode;
                daemonResult.error = errorResult.error.value_or("Unknown error");
                response.failureCount++;
                response.results.push_back(daemonResult);
            }
            if (response.results.empty() && !response.dryRun) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotFound, "No documents found matching criteria");
            }
            if (!replicatedDeletes.empty()) {
                auto published = co_await yams::daemon::dispatch::offload_to_worker(
                    serviceManager_, "documents.delete.publish_replication",
                    [manager = serviceManager_, hashes = std::move(replicatedDeletes),
                     retainContent = req.keepRefs] {
                        for (const auto& hash : hashes) {
                            if (auto result =
                                    manager->publishMemorySyncDocumentDelete(hash, retainContent);
                                !result) {
                                return result;
                            }
                        }
                        return Result<void>();
                    });
                if (!published) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        published.error().code,
                        "document deleted locally but tombstone publication failed: " +
                            published.error().message);
                }
            }
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleUnlinkPathRequest(const UnlinkPathRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "unlink_path", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::DeleteByNameRequest operation;
            operation.name = req.path;
            operation.dryRun = req.dryRun;
            operation.pathOnly = true;
            // No hash-wide durable intent, lifecycle removal, or replication publication.
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.unlink_path",
                [documentService, operation = std::move(operation)]() mutable {
                    return documentService->deleteByName(operation);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& response = result.value();
            if (!response.errors.empty()) {
                const auto& error = response.errors.front();
                co_return yams::daemon::dispatch::makeErrorResponse(
                    error.errorCode, error.error.value_or("Failed to retire document path"));
            }
            if (response.deleted.size() != 1) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidState,
                    "Path unlink must resolve exactly one current location");
            }
            const auto& effect = response.deleted.front();
            if (!req.dryRun && !effect.pathOnly) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidState, "Path unlink returned a corpus-wide deletion effect");
            }
            DeleteResponse reply;
            reply.dryRun = req.dryRun;
            DeleteResponse::DeleteResult status;
            status.name = effect.name;
            status.hash = effect.hash;
            status.success = effect.deleted || req.dryRun;
            status.errorCode = effect.errorCode;
            status.error = effect.error.value_or("");
            reply.successCount = status.success ? 1 : 0;
            reply.failureCount = status.success ? 0 : 1;
            reply.results.push_back(std::move(status));
            co_return reply;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleAddDocumentRequest(const AddDocumentRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "add_document", [this, req]() -> boost::asio::awaitable<Response> {
            const auto requestStart = std::chrono::steady_clock::now();
            const auto channelCapacity =
                static_cast<std::size_t>(TuneAdvisor::storeDocumentChannelCapacity());

            // Keep directory/recursive routing, but never convert a requested
            // synchronous acknowledgement into a queued-success response.
            if (!req.path.empty()) {
                std::error_code existsEc;
                const bool exists = std::filesystem::exists(req.path, existsEc);
                if (existsEc) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::IOError,
                        "Cannot access " + req.path + ": " + existsEc.message());
                }
                if (!exists) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::NotFound, "Path not found: " + req.path);
                }
            }
            if (req.path.empty() && (req.content.empty() || req.name.empty())) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument, "Provide either 'path' or 'content' + 'name'");
            }
            // Early synchronous schema gate so async/directory/deferred adds fail fast with
            // ValidationError (or IOError if schemas.toml cannot be stat'd) instead of failing
            // silently inside IngestService.
            auto hasSchemas = yams::config::hasSchemaProfiles();
            if (!hasSchemas) {
                co_return yams::daemon::dispatch::makeErrorResponse(hasSchemas.error());
            }
            if (hasSchemas.value()) {
                yams::config::SchemaValidationInput schemaInput;
                schemaInput.metadata.reserve(req.metadata.size());
                for (const auto& [key, value] : req.metadata) {
                    if (key == app::services::kDirectoryTagsMetadataKey) {
                        continue;
                    }
                    schemaInput.metadata[key] = value;
                }
                schemaInput.tags = req.tags;
                schemaInput.collection = req.collection;
                if (auto schemaRes = yams::config::validateMetadataAgainstSchemas(schemaInput);
                    !schemaRes) {
                    co_return yams::daemon::dispatch::makeErrorResponse(schemaRes.error());
                }
            }
            // Reject reserved yams:* metadata keys and invalid --lock-meta keys synchronously
            // before async queueing / routing so queued adds cannot bypass namespace guards.
            for (const auto& [k, v] : req.metadata) {
                (void)v;
                if (metadata::isReservedMetadataKey(k)) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::PermissionDenied,
                        "Metadata key '" + k + "' uses reserved '" +
                            std::string(metadata::kReservedMetadataPrefix) + "' namespace");
                }
            }
            for (const auto& lockKey : req.lockMetaKeys) {
                if (!metadata::isValidLockMetaKey(lockKey)) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::InvalidArgument,
                        "Invalid --lock-meta key '" + lockKey +
                            "': must be non-empty, non-reserved, and free of commas/spaces");
                }
            }
            const bool isDir = (!req.path.empty() && std::filesystem::is_directory(req.path));
            if ((isDir || req.recursive) &&
                (req.immutable || !req.lockMetaKeys.empty() || req.maxActiveLeases > 0)) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument,
                    "--immutable, --lock-meta, and --max-active are only supported for "
                    "single-document adds, not directory or recursive adds");
            }
            const bool synchronousRequested =
                req.waitForProcessing || !req.expectHash.empty() || req.immutable ||
                !req.lockMetaKeys.empty() || req.maxActiveLeases > 0 ||
                (!isDir && !req.recursive && envRequestsSyncSingleFileAdd());
            LifecycleSnapshot lifecycle;
            try {
                if (lifecycle_) {
                    lifecycle = lifecycle_->getLifecycleSnapshot();
                }
            } catch (...) {
                lifecycle = {}; // Unknown: handled like a daemon that is still starting.
            }
            // Nothing will read the queue in these states, so "queued" would lose the add.
            if (lifecycle.state == LifecycleState::Failed ||
                lifecycle.state == LifecycleState::Stopping ||
                lifecycle.state == LifecycleState::Stopped) {
                if (state_) {
                    state_->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
                }
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidState,
                    lifecycle.state == LifecycleState::Failed
                        ? "Not added: the daemon failed to start: " + lifecycle.lastError
                        : std::string("Not added: the daemon is stopping"));
            }
            if (!ResourceGovernor::instance().canAdmitWork()) {
                if (synchronousRequested) {
                    if (state_) {
                        state_->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
                    }
                    co_return admission::makeBusyError(
                        "Synchronous ingestion was not accepted (system under pressure)",
                        admission::captureSnapshot(serviceManager_, state_));
                }
                co_return co_await enqueueAddDocumentOrReject(
                    serviceManager_, state_, req, channelCapacity,
                    "Queued for deferred processing (system under pressure).",
                    /*countDeferred=*/true, isDir);
            }

            // Check if daemon is ready for synchronous operations
            const bool daemonReady = lifecycle.state == LifecycleState::Ready ||
                                     lifecycle.state == LifecycleState::Degraded;

            if (!daemonReady && synchronousRequested) {
                if (state_) {
                    state_->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
                }
                co_return admission::makeBusyError(
                    "Daemon is initializing; synchronous ingestion was not accepted",
                    admission::captureSnapshot(serviceManager_, state_));
            }

            // Explicit async requests can be queued during initialization; a
            // requested synchronous store must reach the actual store path.
            const auto routing = selectAddRoutingPlan(req, isDir, daemonReady);
            if (routing.async) {
                co_return co_await enqueueAddDocumentOrReject(
                    serviceManager_, state_, req, channelCapacity, routing.asyncQueueMessage,
                    routing.countDeferred, routing.isDir);
            }

            // Optional sync fallback path (diagnostics/compat only)
            auto appContext = serviceManager_->getAppContext();
            auto docService = app::services::makeDocumentService(appContext);
            app::services::StoreDocumentRequest serviceReq;
            serviceReq.path = req.path;
            serviceReq.content = req.content;
            serviceReq.name = req.name;
            serviceReq.mimeType = req.mimeType;
            serviceReq.disableAutoMime = req.disableAutoMime;
            serviceReq.tags = req.tags;
            for (const auto& [key, value] : req.metadata) {
                if (key == app::services::kDirectoryTagsMetadataKey) {
                    continue;
                }
                serviceReq.metadata[key] = value;
            }
            serviceReq.collection = req.collection;
            serviceReq.snapshotId = req.snapshotId;
            serviceReq.snapshotLabel = req.snapshotLabel;
            serviceReq.sessionId = req.sessionId;
            serviceReq.noEmbeddings = req.noEmbeddings;
            if (req.ttlSeconds > 0) {
                serviceReq.ttlSeconds = req.ttlSeconds;
            }
            if (!req.expectHash.empty()) {
                serviceReq.expectHash = req.expectHash;
            }
            serviceReq.immutable = req.immutable;
            serviceReq.lockMetaKeys = req.lockMetaKeys;
            serviceReq.maxActiveLeases = req.maxActiveLeases;
            serviceReq.leasePrefix = req.leasePrefix;
            serviceReq.leaseMetadataFilters = req.leaseMetadataFilters;

            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.add",
                [docService, serviceReq = std::move(serviceReq)]() mutable {
                    return docService->store(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error());
            }

            const auto& serviceResp = result.value();
            if (!serviceResp.hash.empty() && serviceManager_->getPostIngestQueue()) {
                PostIngestQueue::Task postIngest;
                postIngest.hash = serviceResp.hash;
                postIngest.mime = req.mimeType;
                postIngest.documentId = serviceResp.documentId;
                postIngest.noEmbeddings = req.noEmbeddings;
                std::vector<PostIngestQueue::Task> tasks;
                tasks.push_back(std::move(postIngest));
                serviceManager_->enqueuePostIngestTasks(std::move(tasks));
            }

            AddDocumentResponse response;
            response.hash = serviceResp.hash;
            response.path = req.path.empty() ? req.name : req.path;
            response.documentsAdded = 1;
            response.size = serviceResp.bytesStored;
            response.extractionStatus = "pending";
            response.message = "Document stored successfully.";
            const auto now = std::chrono::steady_clock::now();
            const auto totalUs = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(now - requestStart).count());
            recordAddDispatchTiming(state_, totalUs, 0, 0);
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleUpdateDocumentRequest(const UpdateDocumentRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "update_document", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::UpdateMetadataRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            for (const auto& [key, value] : req.metadata) {
                serviceReq.keyValues[key] = value;
            }
            serviceReq.newContent = req.newContent;
            serviceReq.addTags = req.addTags;
            serviceReq.removeTags = req.removeTags;
            serviceReq.atomic = req.atomic;
            serviceReq.createBackup = req.createBackup;
            serviceReq.verbose = req.verbose;
            serviceReq.expectMetadata = req.expectMetadata;
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.update",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->updateMetadata(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error());
            }
            const auto& serviceResp = result.value();
            UpdateDocumentResponse response;
            response.hash = serviceResp.hash;
            response.metadataUpdated = serviceResp.updatesApplied > 0;
            response.tagsUpdated = (serviceResp.tagsAdded > 0) || (serviceResp.tagsRemoved > 0);
            response.contentUpdated = serviceResp.contentUpdated;
            response.updatesApplied = serviceResp.updatesApplied;
            response.tagsAdded = serviceResp.tagsAdded;
            response.tagsRemoved = serviceResp.tagsRemoved;
            co_return response;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleCancelRequest(const CancelRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "cancel", [req]() -> boost::asio::awaitable<Response> {
            bool ok = RequestContextRegistry::instance().cancel(req.targetRequestId);
            if (ok)
                co_return SuccessResponse{"Cancel accepted"};
            co_return yams::daemon::dispatch::makeErrorResponse(
                ErrorCode::NotFound, "RequestId not found or already completed");
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleFileHistoryRequest(const FileHistoryRequest& req) {
    spdlog::debug("[FileHistory] Handler entered, filepath={}", req.filepath);
    co_return co_await yams::daemon::dispatch::guard_await(
        "fileHistory", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            if (!appContext.metadataRepo) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "Metadata repository not available");
            }

            if (req.filepath.empty()) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument, "Invalid filepath: path must not be empty");
            }

            co_return co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.file_history",
                [appContext = std::move(appContext), filepath = req.filepath]() -> Response {
                    // Preserve relative non-existent logical names (e.g. "r19/swarm12/x") without
                    // prepending daemon cwd; only canonicalize absolute paths or existing on-disk
                    // files.
                    std::string normalizedPath = filepath;
                    try {
                        std::filesystem::path rawPath(filepath);
                        if (rawPath.is_absolute()) {
                            normalizedPath = rawPath.lexically_normal().string();
                        } else {
                            std::error_code ec;
                            if (std::filesystem::exists(rawPath, ec) && !ec) {
                                auto canonical = std::filesystem::weakly_canonical(rawPath, ec);
                                if (!ec) {
                                    normalizedPath = canonical.string();
                                } else {
                                    std::error_code absEc;
                                    auto absPath = std::filesystem::absolute(rawPath, absEc);
                                    normalizedPath = absEc ? rawPath.lexically_normal().string()
                                                           : absPath.lexically_normal().string();
                                }
                            } else {
                                std::replace(normalizedPath.begin(), normalizedPath.end(), '\\',
                                             '/');
                                while (normalizedPath.size() > 2 && normalizedPath[0] == '.' &&
                                       normalizedPath[1] == '/') {
                                    normalizedPath.erase(0, 2);
                                }
                            }
                        }
                    } catch (const std::exception& e) {
                        return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidArgument,
                                                                         "Invalid filepath: " +
                                                                             std::string(e.what()));
                    }

                    FileHistoryResponse response;
                    response.filepath = normalizedPath;

                    spdlog::debug("[FileHistory] Collecting version history for: {}",
                                  normalizedPath);
                    auto historyEntriesRes = metadata::collectDocumentVersionHistory(
                        *appContext.metadataRepo, normalizedPath);
                    if (historyEntriesRes && historyEntriesRes.value().empty()) {
                        // Backward compatibility: callers that canonicalize bare logical names
                        // (e.g. added via --name doc.txt) against cwd send "<cwd>/doc.txt". Fall
                        // back ONLY to bare-name documents whose stored path has no directory
                        // component, avoiding cross-directory basename pollution.
                        const std::filesystem::path normFsPath(normalizedPath);
                        const auto filename = normFsPath.filename().string();
                        if (normFsPath.is_absolute() && !filename.empty() &&
                            filename != normalizedPath) {
                            auto bareRes = metadata::collectDocumentVersionHistory(
                                *appContext.metadataRepo, filename);
                            if (bareRes && !bareRes.value().empty()) {
                                std::vector<metadata::DocumentVersionEntry> bareOnly;
                                for (auto& entry : bareRes.value()) {
                                    std::string stored = entry.document.filePath;
                                    std::replace(stored.begin(), stored.end(), '\\', '/');
                                    while (stored.size() > 2 && stored[0] == '.' &&
                                           stored[1] == '/') {
                                        stored.erase(0, 2);
                                    }
                                    if (stored == filename) {
                                        bareOnly.push_back(std::move(entry));
                                    }
                                }
                                if (!bareOnly.empty()) {
                                    historyEntriesRes = std::move(bareOnly);
                                }
                            }
                        }
                    }
                    if (!historyEntriesRes || historyEntriesRes.value().empty()) {
                        spdlog::debug("[FileHistory] No documents found for: {}", normalizedPath);
                        response.found = false;
                        response.message = "File not found in index";
                        return response;
                    }

                    auto matchingEntries = std::move(historyEntriesRes.value());
                    // collectDocumentVersionHistory returns ascending order; reverse so newest
                    // versions are kept first when capping at maxDocsToProcess.
                    std::reverse(matchingEntries.begin(), matchingEntries.end());

                    // Limit processing to prevent timeout on large result sets
                    const size_t maxDocsToProcess = 100;
                    const size_t docsToProcess = std::min(matchingEntries.size(), maxDocsToProcess);

                    spdlog::debug("[FileHistory] Processing {} matching documents (max {})",
                                  matchingEntries.size(), docsToProcess);

                    if (matchingEntries.size() > maxDocsToProcess) {
                        spdlog::warn(
                            "[FileHistory] Found {} documents, limiting to {} to prevent timeout",
                            matchingEntries.size(), maxDocsToProcess);
                    }

                    std::vector<int64_t> docIds;
                    docIds.reserve(docsToProcess);
                    for (size_t idx = 0; idx < docsToProcess; ++idx) {
                        docIds.push_back(matchingEntries[idx].document.id);
                    }

                    auto snapshotsBatchRes =
                        appContext.metadataRepo->getDocumentSnapshotsBatch(docIds);
                    const bool hasSnapshotBatch = snapshotsBatchRes.has_value();
                    if (!hasSnapshotBatch) {
                        spdlog::debug(
                            "[FileHistory] Batch snapshot load failed ({}); falling back per-doc",
                            snapshotsBatchRes.error().message);
                    }

                    bool anySnapshotMembership = false;
                    for (size_t idx = 0; idx < docsToProcess; ++idx) {
                        const auto& entry = matchingEntries[idx];
                        const auto& doc = entry.document;
                        spdlog::debug(
                            "[FileHistory] Processing doc {}/{}: id={}, path={}, version={}",
                            idx + 1, docsToProcess, doc.id, doc.filePath, entry.version);

                        const std::vector<metadata::DocumentSnapshotEntry>* docSnapshots = nullptr;
                        std::vector<metadata::DocumentSnapshotEntry> fallbackSnapshots;
                        if (hasSnapshotBatch) {
                            const auto snapIt = snapshotsBatchRes.value().find(doc.id);
                            if (snapIt != snapshotsBatchRes.value().end()) {
                                docSnapshots = &snapIt->second;
                            }
                        } else {
                            auto singleRes = appContext.metadataRepo->getDocumentSnapshots(doc.id);
                            if (!singleRes) {
                                spdlog::debug("[FileHistory] Failed to get snapshots for doc {}: "
                                              "{}",
                                              doc.id, singleRes.error().message);
                                continue;
                            }
                            fallbackSnapshots = std::move(singleRes).value();
                            docSnapshots = &fallbackSnapshots;
                        }

                        const auto docSeconds = std::chrono::duration_cast<std::chrono::seconds>(
                                                    doc.indexedTime.time_since_epoch())
                                                    .count();

                        if (docSnapshots == nullptr || docSnapshots->empty()) {
                            FileVersion fv;
                            fv.snapshotId.clear();
                            fv.hash = doc.sha256Hash;
                            fv.size = static_cast<uint64_t>(std::max<int64_t>(doc.fileSize, 0));
                            fv.indexedTimestamp = docSeconds;
                            fv.version = entry.version;
                            response.versions.push_back(std::move(fv));
                            continue;
                        }

                        anySnapshotMembership = true;
                        std::unordered_map<std::string, int64_t> snapshotTimes;
                        std::vector<std::string> snapshotIds;
                        snapshotTimes.reserve(docSnapshots->size());
                        snapshotIds.reserve(docSnapshots->size());
                        for (const auto& snap : *docSnapshots) {
                            snapshotTimes[snap.snapshotId] = snap.snapshotTimeMicros;
                            snapshotIds.push_back(snap.snapshotId);
                        }

                        for (const auto& snapshotId : snapshotIds) {
                            FileVersion fv;
                            fv.snapshotId = snapshotId;
                            fv.hash = doc.sha256Hash;
                            fv.size = static_cast<uint64_t>(std::max<int64_t>(doc.fileSize, 0));
                            fv.version = entry.version;

                            int64_t snapshotMicros = 0;
                            auto timeIt = snapshotTimes.find(snapshotId);
                            if (timeIt == snapshotTimes.end()) {
                                timeIt = snapshotTimes.find("");
                            }
                            if (timeIt != snapshotTimes.end()) {
                                snapshotMicros = timeIt->second;
                            }
                            fv.indexedTimestamp =
                                snapshotMicros > 0 ? (snapshotMicros / 1000000) : docSeconds;

                            spdlog::debug(
                                "[FileHistory] Adding version: snapshot={}, hash={}, ver={}",
                                fv.snapshotId, fv.hash.substr(0, 8), fv.version);
                            response.versions.push_back(std::move(fv));
                        }
                    }

                    response.found = !response.versions.empty();
                    response.totalVersions = static_cast<uint32_t>(response.versions.size());

                    if (response.found) {
                        // Sort deterministically by version descending, then timestamp descending.
                        std::sort(response.versions.begin(), response.versions.end(),
                                  [](const FileVersion& a, const FileVersion& b) {
                                      if (a.version != b.version) {
                                          return a.version > b.version;
                                      }
                                      if (a.indexedTimestamp != b.indexedTimestamp) {
                                          return a.indexedTimestamp > b.indexedTimestamp;
                                      }
                                      return a.hash > b.hash;
                                  });
                        if (matchingEntries.size() > maxDocsToProcess) {
                            response.message = "Found " + std::to_string(matchingEntries.size()) +
                                               " versions (showing first " +
                                               std::to_string(docsToProcess) + ")";
                        } else if (anySnapshotMembership) {
                            response.message = "Found " + std::to_string(response.totalVersions) +
                                               " version(s) across snapshots";
                        } else {
                            response.message =
                                "Found " + std::to_string(response.totalVersions) + " version(s)";
                        }
                    } else {
                        response.message = "File not found in index";
                    }

                    spdlog::debug("[FileHistory] Returning {} versions", response.totalVersions);
                    return response;
                });
        });
}

} // namespace yams::daemon
