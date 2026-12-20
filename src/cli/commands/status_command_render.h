// SPDX-License-Identifier: GPL-3.0-or-later
#pragma once

#include <iosfwd>
#include <string_view>

#include <nlohmann/json_fwd.hpp>

namespace yams::daemon {
struct StatusResponse;
} // namespace yams::daemon

namespace yams::cli {

struct SyncStatusSummary;

void renderProbeStatus(const yams::daemon::StatusResponse& s, std::string_view reportedDataDir,
                       bool jsonOutput, std::ostream& out);

void renderDaemonStatusJson(const yams::daemon::StatusResponse& s,
                            const SyncStatusSummary& syncSummary, std::string_view reportedDataDir,
                            std::ostream& out);

void renderDaemonStatusText(const yams::daemon::StatusResponse& s,
                            const SyncStatusSummary& syncSummary, std::string_view reportedDataDir,
                            bool verbose, std::ostream& out);

void renderCorpusStatsText(const nlohmann::json& corpusJson, std::ostream& out);

} // namespace yams::cli
