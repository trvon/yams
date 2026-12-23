#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/services.hpp>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/core/assert.hpp>
#include <yams/crypto/hasher.h>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/components/TuneAdvisor.h>

namespace yams::app::services {

namespace {

// Small adds mostly wait for disk syncs, and adds that arrive together share them, so the default
// is not tied to the CPU count. The byte budget keeps large files at the CPU-based limit: more of
// them in flight only makes each one wait longer, up to its timeout.
constexpr std::size_t kDefaultInFlightAdds = 32;
constexpr std::uint64_t kInFlightByteBudget = 32ULL * 1024 * 1024;

std::size_t resolveBatchConcurrency(std::size_t batchSize, int maxConcurrent,
                                    std::uint64_t batchBytes) {
    using yams::daemon::TuneAdvisor;
    if (batchSize == 0) {
        return 1;
    }

    if (maxConcurrent > 0) {
        return std::min<std::size_t>(static_cast<std::size_t>(maxConcurrent), batchSize);
    }

    if (!TuneAdvisor::enableParallelIngest()) {
        return 1;
    }

    std::size_t cap = TuneAdvisor::maxIngestWorkers();
    if (TuneAdvisor::explicitMaxIngestWorkers() == 0 &&
        TuneAdvisor::tuningProfile() != TuneAdvisor::Profile::Efficient) {
        const auto averageBytes = std::max<std::uint64_t>(1, batchBytes / batchSize);
        cap = std::max(cap, static_cast<std::size_t>(std::min<std::uint64_t>(
                                kDefaultInFlightAdds, kInFlightByteBudget / averageBytes)));
    }

    const std::size_t storageCap = TuneAdvisor::storagePoolSize();
    if (storageCap > 0) {
        cap = std::min(cap, storageCap);
    }

    const auto result = std::min(batchSize, cap);
    YAMS_POSTCONDITION(result >= 1, "batch concurrency must be at least 1");
    return result;
}

std::uint64_t totalBytes(const std::vector<AddOptions>& batch) {
    std::uint64_t total = 0;
    for (const auto& item : batch) {
        std::error_code ec;
        const auto size =
            item.path.empty() ? item.content.size() : std::filesystem::file_size(item.path, ec);
        total += ec ? 0 : size;
    }
    return total;
}

using MillisecondsRep = std::chrono::milliseconds::rep;
using TimeoutBudget = std::uint64_t;

TimeoutBudget saturatingMultiply(TimeoutBudget lhs, TimeoutBudget rhs) {
    constexpr auto kMax = static_cast<TimeoutBudget>(std::chrono::milliseconds::max().count());
    if (lhs == 0 || rhs == 0) {
        return 0;
    }
    return lhs > kMax / rhs ? kMax : lhs * rhs;
}

TimeoutBudget saturatingAdd(TimeoutBudget lhs, TimeoutBudget rhs) {
    constexpr auto kMax = static_cast<TimeoutBudget>(std::chrono::milliseconds::max().count());
    return lhs > kMax - rhs ? kMax : lhs + rhs;
}

} // namespace

bool detail::isTerminalDaemonAddError(const Error& error) {
    switch (error.code) {
        case ErrorCode::Conflict:
        case ErrorCode::InvalidArgument:
        case ErrorCode::PermissionDenied:
            return true;
        case ErrorCode::ResourceExhausted:
            // --max-active refusals carry structured details; daemon overload does not.
            return error.detailsJson.has_value() && !error.detailsJson->empty();
        default:
            return false;
    }
}

std::chrono::milliseconds detail::calculateAddTimeout(const AddOptions& options) {
    const auto retries = static_cast<TimeoutBudget>(std::max(0, options.retries));
    const auto timeoutMs = static_cast<TimeoutBudget>(std::max(1, options.timeoutMs));
    const auto backoffMs = static_cast<TimeoutBudget>(std::max(0, options.backoffMs));

    const auto attemptBudget = saturatingMultiply(retries + 1, timeoutMs);
    const auto backoffBudget = saturatingMultiply(saturatingMultiply(retries, backoffMs), 4);
    return std::chrono::milliseconds{
        static_cast<MillisecondsRep>(saturatingAdd(attemptBudget, backoffBudget))};
}

DocumentIngestionService::DocumentIngestionService(
    std::shared_ptr<yams::daemon::DaemonClient> client)
    : client_(std::move(client)) {}

static yams::daemon::ClientConfig
makeIngestionClientConfig(const std::optional<std::filesystem::path>& socketPath,
                          const std::optional<std::filesystem::path>& explicitDataDir,
                          int timeoutMs) {
    yams::daemon::ClientConfig cfg;
    if (socketPath && !socketPath->empty())
        cfg.socketPath = *socketPath;
    if (explicitDataDir && !explicitDataDir->empty())
        cfg.dataDir = *explicitDataDir;
    cfg.enableChunkedResponses = false;
    cfg.singleUseConnections = false;
    cfg.requestTimeout = std::chrono::milliseconds(std::max(1, timeoutMs));
    return cfg;
}

static bool isSameIngestionClientConfig(const yams::daemon::ClientConfig& lhs,
                                        const yams::daemon::ClientConfig& rhs) {
    return lhs.socketPath == rhs.socketPath && lhs.dataDir == rhs.dataDir &&
           lhs.requestTimeout == rhs.requestTimeout &&
           lhs.enableChunkedResponses == rhs.enableChunkedResponses &&
           lhs.singleUseConnections == rhs.singleUseConnections;
}

std::shared_ptr<yams::daemon::DaemonClient>
DocumentIngestionService::getOrCreateClient(const AddOptions& opts) const {
    const auto cfg =
        makeIngestionClientConfig(opts.socketPath, opts.explicitDataDir, opts.timeoutMs);
    std::lock_guard<std::mutex> lock{clientMutex_};
    if (client_ && !cachedClientConfig_) {
        // Caller provided a preconfigured client; preserve it unless we have an explicit
        // comparable config snapshot to replace against.
        return client_;
    }
    if (client_ && cachedClientConfig_ && isSameIngestionClientConfig(*cachedClientConfig_, cfg)) {
        return client_;
    }
    client_ = std::make_shared<yams::daemon::DaemonClient>(cfg);
    cachedClientConfig_ = cfg;
    return client_;
}

std::shared_ptr<yams::daemon::DaemonClient>
DocumentIngestionService::getOrCreateClient(const DeleteOptions& opts) const {
    const auto cfg =
        makeIngestionClientConfig(opts.socketPath, opts.explicitDataDir, opts.timeoutMs);
    std::lock_guard<std::mutex> lock{clientMutex_};
    if (client_ && !cachedClientConfig_) {
        return client_;
    }
    if (client_ && cachedClientConfig_ && isSameIngestionClientConfig(*cachedClientConfig_, cfg)) {
        return client_;
    }
    client_ = std::make_shared<yams::daemon::DaemonClient>(cfg);
    cachedClientConfig_ = cfg;
    return client_;
}

std::shared_ptr<yams::daemon::DaemonClient>
DocumentIngestionService::getOrCreateClient(const UpdateOptions& opts) const {
    const auto cfg =
        makeIngestionClientConfig(opts.socketPath, opts.explicitDataDir, opts.timeoutMs);
    std::lock_guard<std::mutex> lock{clientMutex_};
    if (client_ && !cachedClientConfig_) {
        return client_;
    }
    if (client_ && cachedClientConfig_ && isSameIngestionClientConfig(*cachedClientConfig_, cfg)) {
        return client_;
    }
    client_ = std::make_shared<yams::daemon::DaemonClient>(cfg);
    cachedClientConfig_ = cfg;
    return client_;
}

std::string DocumentIngestionService::normalizePath(const std::string& inPath) {
    if (inPath.empty() || inPath == "-")
        return inPath;
    std::error_code ec;
    auto abs = std::filesystem::absolute(inPath, ec);
    auto canon = std::filesystem::weakly_canonical(abs, ec);
    return (canon.empty() ? abs : canon).string();
}

yams::daemon::AddDocumentRequest DocumentIngestionService::buildRequest(const AddOptions& opts) {
    yams::daemon::AddDocumentRequest dreq;
    dreq.path = normalizePath(opts.path);
    dreq.content = opts.content;
    dreq.name = opts.name;
    dreq.mimeType = opts.mimeType;
    dreq.disableAutoMime = opts.disableAutoMime;
    dreq.noEmbeddings = opts.noEmbeddings;
    dreq.collection = opts.collection;
    dreq.snapshotId = opts.snapshotId;
    dreq.snapshotLabel = opts.snapshotLabel;
    dreq.sessionId = opts.sessionId;
    dreq.recursive = opts.recursive;
    dreq.includePatterns = opts.includePatterns;
    dreq.excludePatterns = opts.excludePatterns;
    dreq.noGitignore = opts.noGitignore;
    dreq.tags = opts.tags;
    dreq.waitForProcessing = opts.waitForProcessing || opts.verify;
    dreq.waitTimeoutSeconds = opts.waitTimeoutSeconds;
    if (opts.ttlSeconds && *opts.ttlSeconds > 0) {
        dreq.ttlSeconds = *opts.ttlSeconds;
    }
    if (opts.expectHash && !opts.expectHash->empty()) {
        dreq.expectHash = *opts.expectHash;
    }
    dreq.immutable = opts.immutable;
    dreq.lockMetaKeys = opts.lockMetaKeys;
    dreq.maxActiveLeases = opts.maxActiveLeases;
    dreq.leasePrefix = opts.leasePrefix;
    dreq.leaseMetadataFilters = opts.leaseMetadataFilters;
    for (const auto& [k, v] : opts.metadata) {
        dreq.metadata[k] = v;
    }
    if (!opts.directoryTags.empty()) {
        auto encoded = encodeDirectoryTagsMetadata(opts.directoryTags);
        if (!encoded.empty()) {
            dreq.metadata[std::string(kDirectoryTagsMetadataKey)] = std::move(encoded);
        }
    }
    return dreq;
}

namespace {

boost::asio::awaitable<Result<yams::daemon::AddDocumentResponse>>
addViaDaemonWithClient(std::shared_ptr<yams::daemon::DaemonClient> client, AddOptions opts) {
    if (opts.path.empty() && opts.content.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Provide a file path or inline content for add operation"};
    }
    if (!opts.path.empty() && !opts.content.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Cannot specify both file path and inline content simultaneously"};
    }
    if (!opts.content.empty() && opts.name.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Inline content requires a non-empty document name"};
    }

    auto dreq = DocumentIngestionService::buildRequest(opts);
    // Retriable daemon call with backoff
    std::string lastError;
    auto exec = co_await boost::asio::this_coro::executor;
    for (int attempt = 0; attempt <= std::max(0, opts.retries); ++attempt) {
        try {
            auto attemptStart = std::chrono::steady_clock::now();
            spdlog::debug("[addViaDaemonAsync] attempt={} path={} timeoutMs={}", attempt, opts.path,
                          opts.timeoutMs);

            auto res = co_await client->streamingAddDocument(dreq);

            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - attemptStart)
                               .count();
            spdlog::debug("[addViaDaemonAsync] got result in {}ms", elapsed);

            if (res) {
                // Optional strong verification for single-file and inline/stdin adds
                if (opts.verify) {
                    try {
                        std::error_code fec;
                        bool isFile = !dreq.path.empty() && !opts.recursive &&
                                      std::filesystem::is_regular_file(dreq.path, fec) && !fec;
                        if (isFile) {
                            auto hasher = yams::crypto::createSHA256Hasher();
                            std::string expected = hasher->hashFile(dreq.path);
                            const auto& ar = res.value();
                            auto fsize = std::filesystem::file_size(dreq.path);
                            bool ok = true;
                            std::string why;
                            if (ar.hash.empty()) {
                                ok = false;
                                why = "missing hash in response";
                            } else if (!expected.empty() && expected != ar.hash) {
                                ok = false;
                                why = "hash mismatch";
                            } else if (ar.size != 0 && ar.size != fsize) {
                                ok = false;
                                why = "size mismatch";
                            }
                            if (!ok) {
                                co_return Error{ErrorCode::InvalidData,
                                                std::string("verification failed: ") + why};
                            }
                        } else if (!dreq.content.empty()) {
                            auto hasher = yams::crypto::createSHA256Hasher();
                            std::string expected = hasher->hash(dreq.content);
                            const auto& ar = res.value();
                            bool ok = true;
                            std::string why;
                            if (ar.hash.empty()) {
                                ok = false;
                                why = "missing hash in response";
                            } else if (!expected.empty() && expected != ar.hash) {
                                ok = false;
                                why = "hash mismatch";
                            } else if (ar.size != 0 && ar.size != dreq.content.size()) {
                                ok = false;
                                why = "size mismatch";
                            }
                            if (!ok) {
                                co_return Error{ErrorCode::InvalidData,
                                                std::string("verification failed: ") + why};
                            }
                        }
                    } catch (const std::exception& ex) {
                        co_return Error{ErrorCode::Unknown,
                                        std::string("verification error: ") + ex.what()};
                    } catch (...) {
                        co_return Error{ErrorCode::Unknown, "verification error: unknown"};
                    }
                }
                co_return res;
            }
            if (detail::isTerminalDaemonAddError(res.error())) {
                co_return res.error();
            }
            lastError = res.error().message;
        } catch (const std::exception& e) {
            lastError = e.what();
        } catch (...) {
            lastError = "unknown error";
        }

        if (attempt < opts.retries) {
            int delay = opts.backoffMs * (1 << attempt);
            if (delay < 0)
                delay = opts.backoffMs; // overflow guard
            boost::asio::steady_timer timer{exec};
            timer.expires_after(std::chrono::milliseconds(delay));
            co_await timer.async_wait(boost::asio::use_awaitable);
        }
    }
    co_return Error{ErrorCode::NetworkError,
                    lastError.empty() ? std::string("daemon add failed") : lastError};
}

} // namespace

boost::asio::awaitable<Result<yams::daemon::AddDocumentResponse>>
DocumentIngestionService::addViaDaemonAsync(const AddOptions& opts) const {
    return addViaDaemonWithClient(getOrCreateClient(opts), opts);
}

Result<yams::daemon::AddDocumentResponse>
DocumentIngestionService::addViaDaemon(const AddOptions& opts) const {
    // Wait with timeout: sum of per-attempt timeouts + backoff
    auto client = getOrCreateClient(opts);
    return yams::daemon::detail::awaitResultSync<yams::daemon::AddDocumentResponse>(
        yams::daemon::GlobalIOContext::global_executor(),
        [client = std::move(client), opts]() mutable {
            return addViaDaemonWithClient(std::move(client), std::move(opts));
        },
        detail::calculateAddTimeout(opts), "add");
}

boost::asio::awaitable<BatchAddResult>
DocumentIngestionService::addBatchAsync(const std::vector<AddOptions>& batch,
                                        int maxConcurrent) const {
    BatchAddResult out;
    out.results.resize(batch.size(), Error{ErrorCode::Unknown, "not started"});

    if (batch.empty())
        co_return out;

    const std::size_t concurrency =
        resolveBatchConcurrency(batch.size(), maxConcurrent, totalBytes(batch));
    auto exec = co_await boost::asio::this_coro::executor;

    // Sliding-window worker pool: each worker pulls the next pending index as
    // soon as its previous request completes, keeping `concurrency` requests
    // in flight at all times. (The previous wave-barrier + 5 ms polling join
    // quantized every wave to the poll interval and stalled on stragglers.)
    auto nextIndex = std::make_shared<std::atomic<std::size_t>>(0);
    auto worker = [this, &batch, &out, nextIndex]() -> boost::asio::awaitable<void> {
        while (true) {
            const std::size_t index = nextIndex->fetch_add(1, std::memory_order_relaxed);
            if (index >= batch.size()) {
                break;
            }
            try {
                out.results[index] = co_await addViaDaemonAsync(batch[index]);
            } catch (const std::exception& e) {
                out.results[index] =
                    Error{ErrorCode::InternalError,
                          std::string("batch add failed with exception: ") + e.what()};
            } catch (...) {
                out.results[index] =
                    Error{ErrorCode::InternalError, "batch add failed with unknown exception"};
            }
        }
        co_return;
    };

    co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable), void()>(
        [exec, concurrency, worker](auto handler) {
            using HandlerT = std::decay_t<decltype(handler)>;
            auto handlerPtr = std::make_shared<HandlerT>(std::move(handler));
            auto remaining = std::make_shared<std::atomic<std::size_t>>(concurrency);
            for (std::size_t w = 0; w < concurrency; ++w) {
                boost::asio::co_spawn(exec, worker, [handlerPtr, remaining](std::exception_ptr) {
                    if (remaining->fetch_sub(1, std::memory_order_acq_rel) == 1) {
                        (*handlerPtr)();
                    }
                });
            }
        },
        boost::asio::use_awaitable);

    for (const auto& r : out.results) {
        if (r)
            ++out.succeeded;
        else
            ++out.failed;
    }
    YAMS_POSTCONDITION(out.succeeded + out.failed == batch.size(),
                       "batch accounting must match input size");
    co_return out;
}

int DocumentIngestionService::testing_resolveBatchConcurrency(std::size_t batchSize,
                                                              int maxConcurrent,
                                                              std::uint64_t batchBytes) {
    return static_cast<int>(resolveBatchConcurrency(batchSize, maxConcurrent, batchBytes));
}

Result<yams::daemon::DeleteResponse>
DocumentIngestionService::deleteDocument(const DeleteOptions& opts) const {
    yams::daemon::DeleteRequest dreq;
    dreq.names = opts.names;
    dreq.dryRun = opts.dryRun;
    dreq.force = true; // service layer assumes caller confirmed
    dreq.sessionId = opts.sessionId;
    // Set hash from first entry if only hashes provided
    if (!opts.hashes.empty() && opts.names.empty()) {
        dreq.hash = opts.hashes.front();
    }

    auto client = getOrCreateClient(opts);
    return yams::daemon::detail::awaitResultSync<yams::daemon::DeleteResponse>(
        yams::daemon::GlobalIOContext::global_executor(),
        [client = std::move(client), dreq = std::move(dreq)]() { return client->remove(dreq); },
        std::chrono::milliseconds(std::max(1, opts.timeoutMs)), "delete");
}

Result<yams::daemon::UpdateDocumentResponse>
DocumentIngestionService::updateDocument(const UpdateOptions& opts) const {
    yams::daemon::UpdateDocumentRequest dreq;
    dreq.hash = opts.hash;
    dreq.name = opts.name;
    dreq.addTags = opts.addTags;
    dreq.removeTags = opts.removeTags;
    dreq.metadata = opts.setMetadata;
    dreq.expectMetadata = opts.expectMetadata;

    auto client = getOrCreateClient(opts);
    return yams::daemon::detail::awaitResultSync<yams::daemon::UpdateDocumentResponse>(
        yams::daemon::GlobalIOContext::global_executor(),
        [client = std::move(client), dreq = std::move(dreq)]() {
            return client->updateDocument(dreq);
        },
        std::chrono::milliseconds(std::max(1, opts.timeoutMs)), "update");
}

} // namespace yams::app::services
