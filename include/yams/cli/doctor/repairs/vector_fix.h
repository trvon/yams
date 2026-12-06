#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <optional>
#include <ostream>
#include <string>
#include <yams/core/types.h>

namespace yams::cli {
class YamsCLI;
} // namespace yams::cli

namespace yams::cli::doctor {

class DoctorContext;

/// Detects embedding dimension and embedding-space mismatches between DB and active backend/model,
/// then applies backend-safe config alignment. Implements `yams doctor --vectors`.
class VectorFixRepair {
public:
    struct Result {
        std::string backend;
        std::optional<size_t> dbDim;
        std::optional<size_t> modelDim;
        std::string modelName;
        std::string matchingModel;
        std::optional<std::string> foreignEmbeddingSpace;
        bool spaceMismatch{false};
        bool mismatch{false};
        bool fixed{false};
        std::string error;
    };

    explicit VectorFixRepair(YamsCLI* cli);

    /// Run the detection + fix (mutates config when mismatch is found).
    Result execute(const DoctorContext& ctx);

    /// Render the result.
    static void render(std::ostream& os, const Result& r, bool jsonOutput);

private:
    YamsCLI* cli_{nullptr};
};

/// Ensures the daemon is not running before destructive vector DB recreation.
/// When `stopDaemon` is true and `isRunning()` is true, invokes `requestStop()` and polls
/// `isRunning()` until it becomes false or `timeout` elapses.
yams::Result<void> ensureDaemonStoppedForRecreate(
    bool stopDaemon, const std::function<bool()>& isRunning,
    const std::function<yams::Result<void>()>& requestStop,
    std::chrono::milliseconds timeout = std::chrono::seconds(15),
    std::chrono::milliseconds pollInterval = std::chrono::milliseconds(100));

} // namespace yams::cli::doctor
