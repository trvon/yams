#pragma once

#include <cstddef>
#include <optional>
#include <ostream>
#include <string>

namespace yams::cli {
class YamsCLI;
} // namespace yams::cli

namespace yams::daemon {
struct StatusResponse;
} // namespace yams::daemon

namespace yams::cli::doctor {

class DoctorContext;

/// Checks embedding health: active backend, degraded state, stale embeddings,
/// embedding-space compatibility, and dimension alignment.
class EmbeddingHealthCheck {
public:
    struct Result {
        size_t staleCount{0};
        size_t dimMismatch{0};
        bool embeddingAvailable{false};
        bool degraded{false};
        std::string degradedReason;
        std::string backend;
        std::string modelId;
        std::string modelVersion;
        bool spaceMismatch{false};
        std::optional<std::string> foreignEmbeddingSpace;
        bool ok{true};
    };

    Result execute(const DoctorContext& ctx, const daemon::StatusResponse* daemonStatus);

    static void render(std::ostream& os, const Result& r);
};

} // namespace yams::cli::doctor
