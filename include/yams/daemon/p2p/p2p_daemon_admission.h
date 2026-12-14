// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/p2p/p2p_admission.h>

#include <spdlog/spdlog.h>

namespace yams::daemon::p2p {

/// Daemon-side admission adapter for outbound P2P reconnect and sync work.
/// Preserves ResourceGovernor critical-pressure deferral without coupling yams_p2p
/// to ResourceGovernor.
[[nodiscard]] inline P2pAdmissionCallback makeDaemonOutboundAdmission() {
    return []() -> bool {
        const auto& governor = ResourceGovernor::instance();
        if (governor.getPressureLevel() >= ResourcePressureLevel::Critical ||
            !governor.canAdmitWork()) {
            spdlog::debug("[p2p] deferring outbound sync under {} pressure",
                          pressureLevelName(governor.getPressureLevel()));
            return false;
        }
        return true;
    };
}

/// Daemon-side admission adapter for inbound P2P listener accept work.
/// Preserves ResourceGovernor emergency-pressure deferral without coupling yams_p2p
/// to ResourceGovernor.
[[nodiscard]] inline P2pAdmissionCallback makeDaemonInboundAdmission() {
    return []() -> bool {
        const auto& governor = ResourceGovernor::instance();
        return governor.getPressureLevel() < ResourcePressureLevel::Emergency &&
               governor.canAdmitWork();
    };
}

} // namespace yams::daemon::p2p
