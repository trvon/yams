// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <functional>

namespace yams::daemon::p2p {

/// Lightweight work-admission callback used by P2P transport and sync loops.
/// Returns true when work may proceed and false when work should be deferred.
/// An empty callback defaults to allow-all so embedded/client-only callers do
/// not depend on daemon ResourceGovernor state.
using P2pAdmissionCallback = std::function<bool()>;

/// Evaluate an optional admission callback; an unset callback permits work.
[[nodiscard]] inline bool admitP2pWork(const P2pAdmissionCallback& callback) {
    return !callback || callback();
}

} // namespace yams::daemon::p2p
