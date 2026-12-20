// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/components/dispatch_utils.hpp>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <yams/daemon/components/PluginHostFsm.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/resource/external_plugin_host.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/daemon/resource/plugin_host.h>
#include <yams/search/search_engine.h>

#include <cstdio>

namespace yams::daemon::dispatch {

yams::Result<std::shared_ptr<IModelProvider>> check_provider_ready(ServiceManager* sm) {
    try {
        if (!sm)
            return yams::Error{yams::ErrorCode::InvalidState, "ServiceManager unavailable"};

        auto provider = sm->getModelProvider();
        if (provider && provider->isAvailable()) {
            spdlog::debug("check_provider_ready: provider available");
            return provider;
        }

        auto pluginStatusPtr = sm->getPluginStatusSnapshotPtr();
        auto hostState =
            pluginStatusPtr ? pluginStatusPtr->host.state : PluginHostState::NotInitialized;

        std::string message;
        switch (hostState) {
            case PluginHostState::NotInitialized:
                message = "Plugin system not yet initialized - daemon is starting up";
                break;
            case PluginHostState::ScanningDirectories:
                message = "Plugin system scanning directories - initialization in progress";
                break;
            case PluginHostState::LoadingPlugins:
                message = "Plugin system loading plugins - initialization in progress";
                break;
            case PluginHostState::Failed:
                message = "Plugin system failed to initialize";
                if (pluginStatusPtr && !pluginStatusPtr->host.lastError.empty()) {
                    message += ": " + pluginStatusPtr->host.lastError;
                }
                break;
            case PluginHostState::Ready:
                message = "Plugin system ready but model provider not available";
                if (pluginStatusPtr) {
                    for (const auto& rec : pluginStatusPtr->records) {
                        if (rec.isProvider) {
                            if (!rec.ready) {
                                message = "Model provider plugin loaded but not ready";
                                if (!rec.error.empty()) {
                                    message += ": " + rec.error;
                                }
                            } else if (rec.degraded) {
                                message = "Model provider is degraded";
                                if (!rec.error.empty()) {
                                    message += ": " + rec.error;
                                }
                            }
                            break;
                        }
                    }
                }
                break;
        }

        spdlog::info("check_provider_ready: provider not ready - {}", message);
        return yams::Error{yams::ErrorCode::InvalidState, message};
    } catch (const std::exception& e) {
        spdlog::warn("check_provider_ready: exception {}", e.what());
        return yams::Error{yams::ErrorCode::InternalError, e.what()};
    }
}

boost::asio::awaitable<yams::Result<void>>
ensure_model_loaded(ServiceManager* sm, std::shared_ptr<IModelProvider> provider,
                    const std::string& model, int timeout_ms, const std::string& optionsJson) {
    if (!provider)
        co_return yams::Error{yams::ErrorCode::InvalidState, "Provider null"};
    if (model.empty())
        co_return yams::Error{yams::ErrorCode::InvalidData, "Model name required"};
    if (provider->isModelLoaded(model))
        co_return yams::Result<void>();
    auto run_load = [provider, model, optionsJson]() -> yams::Result<void> {
        try {
            if (!optionsJson.empty())
                return provider->loadModelWithOptions(model, optionsJson);
            return provider->loadModel(model);
        } catch (const std::exception& e) {
            return yams::Error{yams::ErrorCode::InternalError, e.what()};
        }
    };
    co_return co_await yams::daemon::init::await_with_timeout<void>(
        [sm, run_load]() mutable -> boost::asio::awaitable<yams::Result<void>> {
            co_return co_await offload_to_worker(sm, "model.load", run_load);
        },
        timeout_ms);
}

yams::Result<std::vector<float>> generate_single(IModelProvider* provider, const std::string& model,
                                                 const std::string& text, bool /*normalize*/) {
    if (!provider)
        return yams::Error{yams::ErrorCode::InvalidState, "Provider null"};
    try {
        if (model.empty())
            return provider->generateEmbedding(text);
        return provider->generateEmbeddingFor(model, text);
    } catch (const std::exception& e) {
        return yams::Error{yams::ErrorCode::InternalError, e.what()};
    }
}

yams::Result<std::vector<std::vector<float>>> generate_batch(IModelProvider* provider,
                                                             const std::string& model,
                                                             const std::vector<std::string>& texts,
                                                             bool /*normalize*/) {
    if (!provider)
        return yams::Error{yams::ErrorCode::InvalidState, "Provider null"};
    try {
        if (model.empty())
            return provider->generateBatchEmbeddings(texts);
        return provider->generateBatchEmbeddingsFor(model, texts);
    } catch (const std::exception& e) {
        return yams::Error{yams::ErrorCode::InternalError, e.what()};
    }
}

VectorDiag collect_vector_diag(ServiceManager* sm) {
    VectorDiag d;
    if (!sm)
        return d;
    try {
        // Non-blocking shared_ptr snapshot (keeps engine alive for this read).
        auto cachedEngine = sm->getCachedSearchEngine();
        auto provider = sm->getModelProvider();
        if (provider) {
            try {
                d.embeddingsAvailable = provider->isAvailable();
            } catch (const std::exception& e) {
                spdlog::debug("collect_vector_diag: provider availability failed: {}", e.what());
                d.embeddingsAvailable = false;
            } catch (...) {
                spdlog::debug("collect_vector_diag: provider availability failed");
                d.embeddingsAvailable = false;
            }
        }
        if (cachedEngine) {
            try {
                const auto& cfg = cachedEngine->getConfig();
                d.scoringEnabled = (cfg.vectorWeight > 0.0f) && d.embeddingsAvailable;
            } catch (const std::exception& e) {
                spdlog::debug("collect_vector_diag: search config failed: {}", e.what());
                d.scoringEnabled = false;
            } catch (...) {
                spdlog::debug("collect_vector_diag: search config failed");
                d.scoringEnabled = false;
            }
        }
        try {
            // Get build reason from FSM snapshot instead of lastSearchBuildReason_
            auto fsmSnapshot = sm->getSearchEngineFsmSnapshot();
            d.buildReason = fsmSnapshot.buildReason;
        } catch (const std::exception& e) {
            spdlog::debug("collect_vector_diag: search FSM snapshot failed: {}", e.what());
            d.buildReason = "status-error";
        } catch (...) {
            spdlog::debug("collect_vector_diag: search FSM snapshot failed");
            d.buildReason = "status-error";
        }
    } catch (const std::exception& e) {
        spdlog::debug("collect_vector_diag failed: {}", e.what());
    } catch (...) {
        spdlog::debug("collect_vector_diag failed");
    }
    return d;
}

std::pair<std::string, size_t> build_plugins_json(ServiceManager* sm) {
    nlohmann::json arr = nlohmann::json::array();
    size_t count = 0;
    try {
        if (!sm)
            return {arr.dump(), 0};

        // Helper to add plugin descriptors to result
        auto addPlugins = [&](const std::vector<PluginDescriptor>& descs, const std::string& type) {
            count += descs.size();
            for (const auto& d : descs) {
                nlohmann::json rec;
                rec["name"] = d.name;
                rec["path"] = d.path.string();
                rec["type"] = type;
                if (!d.interfaces.empty())
                    rec["interfaces"] = d.interfaces;
                try {
                    if (!sm->adoptedProviderPluginName().empty() &&
                        sm->adoptedProviderPluginName() == d.name) {
                        rec["provider"] = true;
                        if (auto mp = sm->getModelProvider()) {
                            rec["models_loaded"] = mp->getLoadedModels().size();
                        }
                        try {
                            auto es = sm->getEmbeddingProviderFsmSnapshot();
                            const bool providerDegraded =
                                es.state == EmbeddingProviderState::Degraded;
                            if (providerDegraded) {
                                rec["degraded"] = true;
                                if (!sm->lastModelError().empty())
                                    rec["error"] = sm->lastModelError();
                            }
                        } catch (const std::exception& e) {
                            spdlog::debug("build_plugins_json: provider FSM failed: {}", e.what());
                        } catch (...) {
                            spdlog::debug("build_plugins_json: provider FSM failed");
                        }
                    }
                } catch (const std::exception& e) {
                    spdlog::debug("build_plugins_json: provider details failed: {}", e.what());
                } catch (...) {
                    spdlog::debug("build_plugins_json: provider details failed");
                }
                arr.push_back(std::move(rec));
            }
        };

        // ABI (native) plugins
        auto* abi = sm->getAbiPluginHost();
        if (abi) {
            addPlugins(abi->listLoaded(), "native");
        }

        // External (Python/JS) plugins
        auto* external = sm->getExternalPluginHost();
        if (external) {
            addPlugins(external->listLoaded(), "external");
        }
    } catch (const std::exception& e) {
        spdlog::debug("build_plugins_json failed: {}", e.what());
    } catch (...) {
        spdlog::debug("build_plugins_json failed");
    }
    return {arr.dump(), count};
}

std::vector<yams::daemon::StatusResponse::ProviderInfo>
build_typed_providers(ServiceManager* sm, const yams::daemon::StateComponent* state) {
    std::vector<yams::daemon::StatusResponse::ProviderInfo> providers;
    if (!sm) {
        spdlog::debug("[build_typed_providers] ServiceManager is null");
        return providers;
    }
    try {
        const bool providerReady = state ? state->readiness.modelProviderReady.load() : false;
        bool providerDegraded = false;
        try {
            auto es = sm->getEmbeddingProviderFsmSnapshot();
            providerDegraded = es.state == EmbeddingProviderState::Degraded;
        } catch (const std::exception& e) {
            spdlog::debug("build_typed_providers: provider FSM failed: {}", e.what());
        } catch (...) {
            spdlog::debug("build_typed_providers: provider FSM failed");
        }
        const std::string lastErr = sm->lastModelError();
        // Use cached snapshot - refreshed on plugin load/unload events, not on every status
        // request. Calling refreshPluginStatusSnapshot() here caused 5+ second blocking when
        // external plugins (e.g., Ghidra) are slow, leading to CLI timeouts on `yams daemon status
        // -d`.
        const auto statusSnapshot = sm->getPluginStatusSnapshotPtr();
        if (statusSnapshot && !statusSnapshot->records.empty()) {
            for (const auto& rec : statusSnapshot->records) {
                yams::daemon::StatusResponse::ProviderInfo p{};
                p.name = rec.name;
                p.isProvider = rec.isProvider;
                p.ready = rec.isProvider ? (rec.ready || providerReady) : rec.ready;
                p.degraded = rec.isProvider ? (rec.degraded || providerDegraded) : rec.degraded;
                p.error = rec.isProvider && !lastErr.empty() ? lastErr : rec.error;
                if (p.isProvider && p.error.empty())
                    p.error = lastErr;
                p.modelsLoaded = rec.modelsLoaded;
                p.interfaces = rec.interfaces;
                p.capabilities = rec.capabilities;
                spdlog::debug("[build_typed_providers]   snapshot plugin: name='{}' provider={}",
                              rec.name, rec.isProvider);
                providers.push_back(std::move(p));
            }
        } else {
            std::string adopted = sm->adoptedProviderPluginName();
            spdlog::debug(
                "[build_typed_providers] snapshot empty, falling back to FSM. adopted='{}'",
                adopted);
            const auto pluginSnap = sm->getPluginHostFsmSnapshot();
            for (const auto& name : pluginSnap.loadedPlugins) {
                yams::daemon::StatusResponse::ProviderInfo p{};
                p.name = name;
                p.isProvider = (!adopted.empty() && adopted == name);
                p.ready =
                    p.isProvider ? providerReady : (pluginSnap.state == PluginHostState::Ready);
                p.degraded =
                    p.isProvider ? providerDegraded : (pluginSnap.state == PluginHostState::Failed);
                p.error = p.isProvider ? lastErr : pluginSnap.lastError;
                p.modelsLoaded = 0u;
                providers.push_back(std::move(p));
            }
        }
    } catch (const std::exception& e) {
        spdlog::error("[build_typed_providers] Exception: {}", e.what());
    } catch (...) {
        spdlog::error("[build_typed_providers] Unknown exception");
    }
    spdlog::debug("[build_typed_providers] Returning {} providers", providers.size());
    return providers;
}

void logDispatchFailureNoexcept(const char* tag, const char* message) noexcept {
    try {
        spdlog::warn("[Dispatch] {}: exception: {}", tag, message);
    } catch (const std::exception& loggingError) {
        std::fputs("Dispatch logging failed for ", stderr);
        std::fputs(tag, stderr);
        std::fputs(": ", stderr);
        std::fputs(loggingError.what(), stderr);
        std::fputc('\n', stderr);
    } catch (...) {
        std::fputs("Dispatch logging failed for ", stderr);
        std::fputs(tag, stderr);
        std::fputc('\n', stderr);
    }
}

} // namespace yams::daemon::dispatch
