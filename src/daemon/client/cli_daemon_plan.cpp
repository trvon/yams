// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/cli/daemon_helpers.h>

#include <chrono>
#include <string_view>
#include <utility>
#include <yams/daemon/client/in_process_transport.h>
#include <yams/daemon/client/sandbox_detection.h>

namespace yams::cli {

Result<CliPreparedRetrieval> prepare_cli_retrieval(const boost::asio::any_io_executor& executor,
                                                   const std::filesystem::path& explicitDataDir,
                                                   const CliDaemonRequestOptions& options) {
    CliPreparedRetrieval prepared;
    auto cfg = build_cli_daemon_client_config(executor, explicitDataDir, options);
    auto planRes = prepare_cli_daemon_client_plan(cfg, options.accessPolicy, options.readyTimeout);
    if (!planRes) {
        return planRes.error();
    }

    prepared.plan = std::move(planRes.value());
    prepared.options.enableStreaming = options.enableChunkedResponses;
    prepared.options.progressiveOutput = options.progressiveOutput;
    prepared.options.singleUseConnections = prepared.plan.config.singleUseConnections;
    prepared.options.requestTimeoutMs =
        options.requestTimeout.count() > 0 ? options.requestTimeout.count() : 30000;
    prepared.options.headerTimeoutMs = options.headerTimeout.count() > 0
                                           ? options.headerTimeout.count()
                                           : prepared.options.requestTimeoutMs;
    prepared.options.bodyTimeoutMs = options.bodyTimeout.count() > 0
                                         ? options.bodyTimeout.count()
                                         : prepared.options.requestTimeoutMs;
    if (options.maxChunkSize > 0) {
        prepared.options.maxChunkSize = options.maxChunkSize;
    }
    apply_cli_daemon_plan_to_retrieval_options(prepared.plan, prepared.options);
    return prepared;
}

Result<CliDaemonClientPlan>
prepare_cli_daemon_client_plan(const yams::daemon::ClientConfig& requestedCfg,
                               CliDaemonAccessPolicy policy,
                               std::chrono::milliseconds readyTimeout) {
    const auto start = std::chrono::steady_clock::now();
    CliDaemonClientPlan plan;
    plan.config = requestedCfg;

    const bool socketForcedByEnv = detail::is_socket_mode_forced_by_env();
    const bool pinnedSocket = detail::explicit_socket_without_autostart();
    const bool requireSocket =
        socketForcedByEnv || pinnedSocket || (policy == CliDaemonAccessPolicy::RequireSocket);
    plan.requireSocket = requireSocket;
    plan.allowInProcessFallback = !requireSocket;
    plan.allowLocalServiceFallback = false;
    plan.allowSocketAutoStart = requireSocket && !pinnedSocket;

    if (pinnedSocket) {
        plan.config.autoStart = false;
        if (plan.config.socketPath.empty()) {
            plan.config.socketPath = detail::explicit_socket_path();
        }
        if (plan.config.transportMode == yams::daemon::ClientTransportMode::Auto) {
            plan.config.transportMode = yams::daemon::ClientTransportMode::Socket;
        }
    }

    if (!requireSocket) {
        plan.config.autoStart = false;
    }

    auto effectiveReadyTimeout = readyTimeout;
    if (effectiveReadyTimeout.count() < 0) {
        effectiveReadyTimeout =
            requireSocket ? std::chrono::milliseconds(10000) : std::chrono::milliseconds(1200);
    }

    const auto resolvedMode = yams::daemon::resolve_transport_mode(plan.config);
    plan.resolvedMode = resolvedMode;
    plan.config.transportMode = resolvedMode;

    if (resolvedMode == yams::daemon::ClientTransportMode::InProcess && requireSocket) {
        detail::cli_perf_trace("daemon_plan.invalid_mode",
                               std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - start));
        return Error{ErrorCode::InvalidState,
                     "Socket transport required by configuration (YAMS_EMBEDDED)"};
    }

    if (resolvedMode == yams::daemon::ClientTransportMode::Socket) {
        auto ready = detail::ensure_socket_daemon_ready(plan.config, effectiveReadyTimeout);
        if (!ready) {
            if (requireSocket) {
                return ready.error();
            }
            plan.usedInProcessFallback = true;
            plan.fallbackReason = ready.error().message;
            plan.resolvedMode = yams::daemon::ClientTransportMode::InProcess;
            plan.config.transportMode = yams::daemon::ClientTransportMode::InProcess;
            plan.config.autoStart = false;
        }
    }

    if (plan.resolvedMode == yams::daemon::ClientTransportMode::InProcess &&
        !plan.config.transport) {
        auto transport = yams::daemon::makeInProcessTransport(plan.config.dataDir);
        if (!transport) {
            return transport.error();
        }
        plan.config.transport = std::move(transport.value());
    }

    detail::cli_perf_trace("daemon_plan.ready",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start),
                           plan.usedInProcessFallback ? plan.fallbackReason : std::string_view{});

    return plan;
}

void apply_cli_daemon_plan_to_retrieval_options(const CliDaemonClientPlan& plan,
                                                yams::app::services::RetrievalOptions& opts) {
    opts.transportMode = plan.resolvedMode;
    opts.autoStart = plan.config.autoStart;
    opts.executor = plan.config.executor;
    opts.transport = plan.config.transport;
    if (!plan.config.socketPath.empty()) {
        opts.socketPath = plan.config.socketPath;
    }
    if (!plan.config.dataDir.empty()) {
        opts.explicitDataDir = plan.config.dataDir;
    }
}

Result<CliDaemonClientLease> acquire_cli_daemon_client_shared_with_policy(
    const yams::daemon::ClientConfig& requestedCfg, CliDaemonAccessPolicy policy,
    size_t min_clients, size_t max_clients, std::chrono::milliseconds readyTimeout) {
    const auto start = std::chrono::steady_clock::now();
    auto planRes = prepare_cli_daemon_client_plan(requestedCfg, policy, readyTimeout);
    if (!planRes) {
        detail::cli_perf_trace("daemon_client_plan.failed",
                               std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - start),
                               planRes.error().message);
        return planRes.error();
    }

    auto plan = std::move(planRes.value());
    auto leaseRes = acquire_cli_daemon_client_shared(plan.config, min_clients, max_clients);
    if (!leaseRes) {
        detail::cli_perf_trace("daemon_client_acquire.failed",
                               std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - start),
                               leaseRes.error().message);
        return leaseRes.error();
    }

    CliDaemonClientLease out;
    out.plan = std::move(plan);
    out.lease = std::move(leaseRes.value());
    detail::cli_perf_trace("daemon_client_acquire.success",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start));
    return out;
}

Result<std::shared_ptr<DaemonClientPool::Lease>> acquire_cli_daemon_client_shared_with_fallback(
    const yams::daemon::ClientConfig& requestedCfg, CliDaemonAccessPolicy policy,
    size_t min_clients, size_t max_clients, std::chrono::milliseconds readyTimeout,
    CliDaemonClientPlan* outPlan) {
    auto leaseRes = acquire_cli_daemon_client_shared_with_policy(requestedCfg, policy, min_clients,
                                                                 max_clients, readyTimeout);
    if (!leaseRes) {
        return leaseRes.error();
    }
    auto lease = std::move(leaseRes.value());
    if (outPlan != nullptr) {
        *outPlan = lease.plan;
    }
    return std::move(lease.lease);
}

} // namespace yams::cli
