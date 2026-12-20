// SPDX-License-Identifier: GPL-3.0-or-later
#pragma once

#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <string>
#include <string_view>
#include <utility>

namespace yams::daemon::detail {

inline Error makeNotReadyErrorFromStatus(const StatusResponse& status, std::string_view operation) {
    std::string statusText = status.overallStatus;
    if (statusText.empty()) {
        statusText = status.ready ? "ready" : "initializing";
    }

    std::string message = std::string("Daemon not ready yet for ") + std::string(operation) +
                          " (status=" + statusText + ")";

    if (status.retryAfterMs > 0) {
        message += ", retry in " + std::to_string(status.retryAfterMs) + "ms";
    } else {
        message += ", try again shortly";
    }

    return Error{ErrorCode::InvalidState, std::move(message)};
}

inline Error makeErrorFromResponse(const ErrorResponse& response) {
    std::string message = response.message;
    if (response.retry.has_value() && response.retry->retryAfterMs > 0 &&
        message.find("retry in ") == std::string::npos) {
        message += "; retry in " + std::to_string(response.retry->retryAfterMs) + "ms";
    }
    Error err{response.code, std::move(message)};
    err.detailsJson = response.detailsJson;
    return err;
}

} // namespace yams::daemon::detail
