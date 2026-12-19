#pragma once

#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/core/types.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/init_utils.hpp>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::daemon {
class IModelProvider;
struct StateComponent;
} // namespace yams::daemon

namespace yams::daemon::dispatch {

/**
 * @brief Offload a synchronous function to the WorkCoordinator's thread pool.
 *
 * This coroutine dispatches the provided callable to the WorkCoordinator's
 * executor, suspending the caller until the work completes on a worker thread.
 * This prevents blocking the IPC connection strand with heavy database
 * operations like list queries and snippet hydration.
 *
 * Uses boost::asio::async_initiate (non-experimental) to properly integrate
 * with the async operation model, posting completion back to the caller's executor.
 *
 * The job runs inside a WorkCoordinator::JobScope so a shutdown join that times out can name
 * the handler still holding the worker and how long it has been running.
 *
 * @tparam Fn Callable type that returns the result
 * @param sm ServiceManager providing access to WorkCoordinator
 * @param jobName String literal naming the job for shutdown diagnostics
 * @param fn The synchronous function to execute on a worker thread
 * @return awaitable yielding the result of fn()
 */
template <typename Fn>
inline boost::asio::awaitable<std::remove_cvref_t<std::invoke_result_t<Fn&>>>
offload_to_worker(ServiceManager* sm, const char* jobName, Fn&& fn) {
    using RawResult = std::invoke_result_t<Fn&>;
    using ResultType = std::remove_cvref_t<RawResult>;
    static_assert(!std::is_void_v<ResultType>, "offload_to_worker requires non-void result type");

    // Get WorkCoordinator from ServiceManager
    WorkCoordinator* coordinator = sm ? sm->getWorkCoordinator() : nullptr;
    if (!coordinator) {
        // Fallback to synchronous execution if no coordinator available
        spdlog::debug("offload_to_worker: no WorkCoordinator, executing synchronously");
        co_return fn();
    }

    // Use async_initiate to create a proper async operation without experimental features.
    // This posts work to the WorkCoordinator, then posts completion back to caller's executor.
    auto work_executor = coordinator->getExecutor();

    co_return co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable),
                                                   void(const std::exception_ptr&, ResultType)>(
        [work_executor, jobName](auto handler, auto f) mutable {
            // A completion can execute before the worker's post() returns. Keep
            // caller work alive on the worker through that entire posting scope,
            // not only in the completion handler which may already be destroyed.
            auto completionWork =
                boost::asio::make_work_guard(boost::asio::get_associated_executor(handler));
            boost::asio::post(
                work_executor, [handler = std::move(handler), f = std::move(f), jobName,
                                completionWork = std::move(completionWork)]() mutable {
                    std::exception_ptr ep;
                    ResultType result{};
                    try {
                        WorkCoordinator::JobScope jobScope(jobName);
                        result = f();
                    } catch (...) {
                        ep = std::current_exception();
                    }
                    // Keep completionWork here until post() and worker cleanup finish.
                    boost::asio::post(completionWork.get_executor(),
                                      [handler = std::move(handler), ep = std::move(ep),
                                       result = std::move(result)]() mutable {
                                          std::move(handler)(ep, std::move(result));
                                      });
                });
        },
        boost::asio::use_awaitable, std::forward<Fn>(fn));
}

yams::Result<std::shared_ptr<IModelProvider>> check_provider_ready(ServiceManager* sm);

// Load model with optional options JSON and timeout by offloading to ServiceManager worker pool.
boost::asio::awaitable<yams::Result<void>>
ensure_model_loaded(ServiceManager* sm, std::shared_ptr<IModelProvider> provider,
                    const std::string& model, int timeout_ms, const std::string& optionsJson = {});

// Embedding generation (single)
yams::Result<std::vector<float>> generate_single(IModelProvider* provider, const std::string& model,
                                                 const std::string& text, bool normalize);

// Embedding generation (batch)
yams::Result<std::vector<std::vector<float>>> generate_batch(IModelProvider* provider,
                                                             const std::string& model,
                                                             const std::vector<std::string>& texts,
                                                             bool normalize);

inline bool compute_vector_backend_usable(bool dim_known, bool provider_ready) noexcept {
    return dim_known && provider_ready;
}

struct VectorDiag {
    bool embeddingsAvailable{false};
    bool scoringEnabled{false};
    std::string buildReason{"unknown"};
};

VectorDiag collect_vector_diag(ServiceManager* sm);

// Re-export coroutine timeout/retry wrappers for dispatcher locality
template <typename T, typename Fn>
inline boost::asio::awaitable<yams::Result<T>> await_with_timeout(Fn&& fn, int timeout_ms) {
    co_return co_await yams::daemon::init::await_with_timeout<T>(std::forward<Fn>(fn), timeout_ms);
}
template <typename T, typename Fn, typename Backoff>
inline boost::asio::awaitable<yams::Result<T>> await_with_retry(Fn&& fn, int attempts,
                                                                Backoff backoff_ms) {
    co_return co_await yams::daemon::init::await_with_retry<T>(std::forward<Fn>(fn), attempts,
                                                               backoff_ms);
}

// Build plugins JSON snapshot and count
std::pair<std::string, size_t> build_plugins_json(ServiceManager* sm);

// Build typed providers list for StatusResponse
std::vector<yams::daemon::StatusResponse::ProviderInfo>
build_typed_providers(ServiceManager* sm, const yams::daemon::StateComponent* state);

void logDispatchFailureNoexcept(const char* tag, const char* message) noexcept;

// guard_await: standardize exception capture and error mapping for awaitable handlers.
template <typename Fn> boost::asio::awaitable<Response> guard_await(const char* tag, Fn&& fn) {
    try {
        co_return co_await fn();
    } catch (const std::exception& e) {
        logDispatchFailureNoexcept(tag, e.what());
        co_return makeErrorResponse(ErrorCode::InternalError, e.what());
    } catch (...) {
        logDispatchFailureNoexcept(tag, "unknown exception");
        co_return makeErrorResponse(ErrorCode::InternalError, "unknown exception");
    }
}

} // namespace yams::daemon::dispatch
