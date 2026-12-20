// Private implementation TU: DaemonBackend is the daemon IPC embedding transport.
// Split out of embedding_generator.cpp (Brick audit lead 1) so the generator TU
// no longer depends on daemon client/IPC headers; EmbeddingGenerator consumes
// this backend only through the IEmbeddingBackend seam and the factory below.
#include <yams/vector/embedding_generator.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>

#include <spdlog/spdlog.h>

#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/profiling.h>

namespace yams::vector {

class DaemonBackend;

/**
 * DaemonBackend - Daemon IPC backend
 * Communicates with the daemon service for embedding generation
 */
class DaemonBackend : public IEmbeddingBackend {
public:
    explicit DaemonBackend(const EmbeddingConfig& config) : config_(config), initialized_(false) {}

    bool initialize() override {
        YAMS_ZONE_SCOPED_N("DaemonBackend::initialize");

        if (initialized_) {
            return true;
        }

        try {
            // Daemon-internal callers must use the in-process model provider directly rather
            // than opening a recursive IPC client back into the same daemon process.
            if (yams::config::read_env_bool("YAMS_IN_DAEMON").valueOr(false)) {
                in_daemon_blocked_ = true;
                spdlog::error("DaemonBackend cannot initialize inside the daemon process; "
                              "daemon-internal callers must use the in-process model provider "
                              "directly (never recursive IPC)");
                return false;
            }
            in_daemon_blocked_ = false;

            // Configure daemon client with socket/auto-start from config
            daemon::ClientConfig dcfg;
            // If socket path is empty, let DaemonClient auto-resolve it
            if (!config_.daemon_socket.empty()) {
                dcfg.socketPath = config_.daemon_socket;
            }
            // Otherwise socketPath remains empty and DaemonClient will resolve it
            dcfg.requestTimeout = config_.daemon_timeout;
            dcfg.maxRetries = config_.daemon_max_retries;
            dcfg.autoStart = config_.daemon_auto_start;
            daemon_client_ = std::make_shared<daemon::DaemonClient>(dcfg);

            // No explicit connect here; transport connects lazily per request.

            // Verify daemon is responsive via DaemonClient, then request model preload (non-fatal
            // on error)
            auto daemonClient = daemon_client_;
            auto st = yams::daemon::detail::awaitResultSync<yams::daemon::StatusResponse>(
                yams::daemon::GlobalIOContext::global_executor(),
                [daemonClient]() { return daemonClient->status(); }, std::chrono::seconds(5),
                "DaemonBackend status probe");
            if (!st) {
                // Downgrade to debug to avoid noisy warnings during CLI init paths.
                // Search will gracefully fall back when daemon is unavailable/slow.
                spdlog::debug("Daemon status probe failed: {}", st.error().message);
            } else if (!config_.model_name.empty()) {
                const auto& s = st.value();
                bool provider_ready = false;
                // Prefer readiness flag when available
                auto it = s.readinessStates.find("model_provider");
                if (it != s.readinessStates.end()) {
                    provider_ready = it->second;
                }
                // Or presence of a provider entry in models
                if (!provider_ready) {
                    for (const auto& m : s.models) {
                        if (m.name == "(provider)") {
                            provider_ready = true;
                            break;
                        }
                    }
                }
                if (provider_ready) {
                    bool model_already_loaded = false;
                    try {
                        for (const auto& m : s.models) {
                            if (m.name == config_.model_name) {
                                model_already_loaded = true;
                                break;
                            }
                        }
                    } catch (...) {
                        spdlog::debug("DaemonBackend: failed to inspect loaded daemon models");
                    }

                    // Allow extended preload timeout via env (default 30s)
                    std::chrono::milliseconds preload_timeout = std::chrono::seconds(30);
                    if (auto configured =
                            yams::config::read_env_milliseconds("YAMS_MODEL_PRELOAD_TIMEOUT_MS")
                                .value;
                        configured && configured->count() > 0) {
                        preload_timeout = *configured;
                    }

                    if (model_already_loaded) {
                        spdlog::debug(
                            "Daemon already has model loaded; skipping preload (model={})",
                            config_.model_name);
                    } else {
                        daemon::LoadModelRequest req;
                        req.modelName = config_.model_name;
                        req.preload = true;
                        auto lm =
                            yams::daemon::detail::awaitResultSync<yams::daemon::ModelLoadResponse>(
                                yams::daemon::GlobalIOContext::global_executor(),
                                [daemonClient, req]() { return daemonClient->loadModel(req); },
                                preload_timeout, "DaemonBackend model preload");
                        if (!lm) {
                            spdlog::debug("Preload model in daemon did not complete: {}",
                                          lm.error().message);
                        }
                    }
                } else {
                    spdlog::debug("Daemon model provider not ready; skipping preload");
                }
            }

            initialized_ = true;
            spdlog::info("DaemonBackend connected to daemon service");
            return true;
        } catch (const std::exception& e) {
            spdlog::error("DaemonBackend initialization failed: {}", e.what());
            return false;
        }
    }

    void shutdown() override {
        if (daemon_client_) {
            daemon_client_->disconnect();
            daemon_client_.reset();
        }
        in_daemon_blocked_ = false;
        initialized_ = false;
        stats_ = GenerationStats{};
    }

    bool isInitialized() const override {
        if (!initialized_)
            return false;
        return daemon_client_ && daemon_client_->isConnected();
    }

    Result<std::vector<float>> generateEmbedding(const std::string& text) override {
        YAMS_ZONE_SCOPED_N("DaemonBackend::generateEmbedding");

        if (in_daemon_blocked_) {
            return Error{ErrorCode::InvalidState,
                         "DaemonBackend cannot be used inside the daemon process; daemon-internal "
                         "callers must use the in-process model provider directly"};
        }

        if (!isInitialized()) {
            return Error{ErrorCode::NotInitialized, "Daemon backend not connected"};
        }

        try {
            auto start = std::chrono::high_resolution_clock::now();

            daemon::GenerateEmbeddingRequest req;
            req.text = text;
            req.modelName = config_.model_name;
            req.normalize = config_.normalize_embeddings;

            auto daemonClient = daemon_client_;
            auto result = yams::daemon::detail::awaitResultSync<yams::daemon::EmbeddingResponse>(
                yams::daemon::GlobalIOContext::global_executor(),
                [daemonClient, req]() { return daemonClient->generateEmbedding(req); },
                config_.daemon_timeout, "DaemonBackend generateEmbedding");
            if (!result) {
                return Error{ErrorCode::NetworkError, result.error().message};
            }

            const auto& response = result.value();

            // Update cached dimensions
            if (response.dimensions > 0) {
                cached_dim_ = response.dimensions;
            }

            // Update stats
            auto end = std::chrono::high_resolution_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);
            updateStats(1, text.length() / 4, duration);

            return response.embedding;
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         std::string("Daemon embedding failed: ") + e.what()};
        }
    }

    Result<std::vector<std::vector<float>>>
    generateEmbeddings(std::span<const std::string> texts) override {
        YAMS_EMBEDDING_ZONE_BATCH(texts.size());

        if (in_daemon_blocked_) {
            return Error{ErrorCode::InvalidState,
                         "DaemonBackend cannot be used inside the daemon process; daemon-internal "
                         "callers must use the in-process model provider directly"};
        }

        if (!isInitialized()) {
            return Error{ErrorCode::NotInitialized, "Daemon backend not connected"};
        }

        try {
            auto start = std::chrono::high_resolution_clock::now();

            daemon::BatchEmbeddingRequest req;
            req.texts.reserve(texts.size());
            for (const auto& t : texts) {
                req.texts.emplace_back(common::sanitizeUtf8(t));
            }
            req.modelName = config_.model_name;
            req.normalize = config_.normalize_embeddings;
            req.batchSize = config_.batch_size;

            // Heuristic: use streaming for larger batches to avoid idle socket timeouts
            bool useStreaming = texts.size() > 1; // stream whenever batch > 1
            // When streaming, reduce sub-batch size to emit progress more frequently
            if (useStreaming) {
                req.batchSize = std::max<size_t>(4, std::min<size_t>(req.batchSize, 8));
            }

            std::optional<yams::daemon::BatchEmbeddingResponse> maybeResponse;
            Error lastError{ErrorCode::InternalError, "uninitialized"};
            const int maxAttempts = 4;
            size_t attempt = 0;
            size_t currentBatchSize = req.batchSize;
            while (attempt < maxAttempts) {
                ++attempt;
                spdlog::debug("[Embedding][Daemon] Batch request attempt {}: size={} streaming={} "
                              "sub_batch={}",
                              attempt, texts.size(), useStreaming ? "true" : "false",
                              currentBatchSize);
                req.batchSize = currentBatchSize;
                auto daemonClient = daemon_client_;
                yams::Result<yams::daemon::BatchEmbeddingResponse> result =
                    useStreaming
                        ? yams::daemon::detail::awaitResultSync<
                              yams::daemon::BatchEmbeddingResponse>(
                              yams::daemon::GlobalIOContext::global_executor(),
                              [daemonClient, req]() {
                                  return daemonClient->streamingBatchEmbeddings(req);
                              },
                              config_.daemon_timeout, "DaemonBackend streamingBatchEmbeddings")
                        : yams::daemon::detail::awaitResultSync<
                              yams::daemon::BatchEmbeddingResponse>(
                              yams::daemon::GlobalIOContext::global_executor(),
                              [daemonClient, req]() {
                                  return daemonClient->generateBatchEmbeddings(req);
                              },
                              config_.daemon_timeout, "DaemonBackend generateBatchEmbeddings");
                if (result) {
                    maybeResponse = result.value();
                    break;
                }
                lastError = result.error();
                spdlog::warn("[Embedding][Daemon] Batch embeddings failed (code={}, "
                             "msg='{}') on attempt {}",
                             static_cast<int>(lastError.code), lastError.message, attempt);
                // Retry on transient/network/timeout-like failures AND
                // plugin/resource errors InternalError (code=17): transient plugin
                // failures (e.g. ONNX model busy) ResourceExhausted: ONNX slot
                // contention under concurrent load
                const bool canRetry = lastError.code == ErrorCode::Timeout ||
                                      lastError.code == ErrorCode::NetworkError ||
                                      lastError.code == ErrorCode::InvalidState ||
                                      lastError.code == ErrorCode::InternalError ||
                                      lastError.code == ErrorCode::ResourceExhausted;
                if (!canRetry)
                    break;
                // Exponential backoff: 100ms, 200ms, 400ms, 800ms
                using namespace std::chrono_literals;
                std::this_thread::sleep_for(std::chrono::milliseconds(100u << (attempt - 1)));
                // Reduce sub-batch size to mitigate long single-run stalls
                if (currentBatchSize > 4)
                    currentBatchSize = std::max<size_t>(4, currentBatchSize / 2);
                // Force streaming on retry to ensure progress events
                useStreaming = true;
            }

            if (!maybeResponse) {
                return Error{ErrorCode::NetworkError, std::move(lastError.message)};
            }

            const auto& response = *maybeResponse;

            // Update cached dimensions
            if (response.dimensions > 0) {
                cached_dim_ = response.dimensions;
            }

            // Update stats
            auto end = std::chrono::high_resolution_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);
            size_t total_chars = 0;
            for (const auto& text : texts) {
                total_chars += text.length();
            }
            updateStats(texts.size(), total_chars / 4, duration);
            stats_.total_batches++;
            stats_.batch_count++; // Track number of batch operations

            return response.embeddings;
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         std::string("Daemon batch embedding failed: ") + e.what()};
        }
    }

    size_t getEmbeddingDimension() const override {
        if (cached_dim_ > 0)
            return cached_dim_;
        return config_.embedding_dim;
    }

    size_t getMaxSequenceLength() const override {
        if (cached_seq_len_ > 0)
            return cached_seq_len_;
        return config_.max_sequence_length;
    }

    std::string getBackendName() const override { return "Daemon"; }

    bool isAvailable() const override { return daemon_client_ && daemon_client_->isConnected(); }

    GenerationStats getStats() const override { return stats_; }
    void resetStats() override {
        stats_.total_texts_processed.store(0);
        stats_.total_tokens_processed.store(0);
        stats_.total_inference_time.store(0);
        stats_.avg_inference_time.store(0);
        stats_.batch_count.store(0);
        stats_.total_batches.store(0);
        stats_.throughput_texts_per_sec.store(0.0);
        stats_.throughput_tokens_per_sec.store(0.0);
    }

private:
    void updateStats(size_t texts, size_t tokens, std::chrono::milliseconds duration) {
        stats_.total_texts_processed.fetch_add(texts);
        stats_.total_tokens_processed.fetch_add(tokens);
        stats_.total_inference_time.fetch_add(duration.count());

        auto total_texts = stats_.total_texts_processed.load();
        if (total_texts > 0) {
            auto total_time = stats_.total_inference_time.load();
            stats_.avg_inference_time.store(
                total_time / static_cast<std::chrono::milliseconds::rep>(total_texts));
        }
        stats_.updateThroughput();
    }

    EmbeddingConfig config_;
    std::shared_ptr<daemon::DaemonClient> daemon_client_;
    bool in_daemon_blocked_{false};
    bool initialized_;
    GenerationStats stats_;
    mutable size_t cached_dim_ = 0;
    mutable size_t cached_seq_len_ = 0;
};

std::unique_ptr<IEmbeddingBackend> createDaemonBackend(const EmbeddingConfig& config) {
    return std::make_unique<DaemonBackend>(config);
}

} // namespace yams::vector
