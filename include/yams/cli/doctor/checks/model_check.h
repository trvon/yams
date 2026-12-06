#pragma once

#include <cstddef>
#include <ostream>
#include <string>
#include <vector>

namespace yams::daemon {
struct StatusResponse;
} // namespace yams::daemon

namespace yams::cli {
class YamsCLI;
} // namespace yams::cli

namespace yams::cli::doctor {

class DoctorContext;

/// Checks active embedding backend policy, installed ONNX model directories,
/// missing companion files / ONNX plugin, and old model locations needing migration.
class ModelCheck {
public:
    struct ModelInfo {
        std::string name;
        int dim{-1};           // resolved dimension, or -1 if unknown
        std::string dimSource; // "metadata", "heuristic", or ""
        bool missingConfig{false};
        bool missingTokenizer{false};
    };

    struct Result {
        std::string backend;
        bool isTrainingFree{false};
        std::string activeModel;
        size_t activeDim{0};
        bool activeModelMissing{false};
        bool activeModelMissingConfig{false};
        bool activeModelMissingTokenizer{false};
        bool onnxPluginFound{false};
        std::string onnxPluginPath;
        std::vector<ModelInfo> models;
        size_t oldLocationCount{0};
        std::string oldLocationPath;
        std::string newLocationPath;
    };

    /// Run the diagnostic (filesystem/config-only, no SQLite).
    Result execute(const DoctorContext& ctx, const daemon::StatusResponse* daemonStatus = nullptr);

    /// Render the result to the given output stream using UI helpers.
    static void render(std::ostream& os, const Result& r);
};

} // namespace yams::cli::doctor
