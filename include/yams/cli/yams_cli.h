#pragma once

#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <boost/asio/any_io_executor.hpp>
#include <CLI/CLI.hpp>
#include <yams/cli/command.h>
#include <yams/cli/output_controls.h>
#include <yams/cli/repo_files.h>
#include <yams/core/types.h>

namespace yams::api {
class IContentStore;
}

namespace yams::app::services {
struct AppContext;
}

namespace yams::metadata {
class ConnectionPool;
class Database;
class KnowledgeGraphStore;
class MetadataRepository;
struct MetadataValueCount;
} // namespace yams::metadata

namespace yams::vector {
class EmbeddingGenerator;
class VectorDatabase;
} // namespace yams::vector

namespace yams::daemon {
class IModelProvider;
struct ResolvedEmbeddingConfig;
} // namespace yams::daemon

namespace yams::cli {

/**
 * Main CLI application class
 */
class YamsCLI {
public:
    explicit YamsCLI(boost::asio::any_io_executor executor = {});
    ~YamsCLI();

    /// Resolve the daemon socket path using the same env/config/default precedence as CLI tools.
    static std::filesystem::path resolveConfiguredDaemonSocketPath();

    /// Resolve the daemon PID file using config.toml when present, else daemon defaults.
    static std::filesystem::path resolveConfiguredDaemonPidFilePath();

    /// Apply the daemon's tuning settings (config file and environment) to this process.
    static void loadTuningSettings();

    /**
     * Get the executor for async operations
     */
    boost::asio::any_io_executor getExecutor() const { return executor_; }

    /**
     * Run the CLI with given arguments
     */
    int run(int argc, char* argv[]);

    /**
     * Get the content store instance
     */
    std::shared_ptr<api::IContentStore> getContentStore() const { return contentStore_; }

    /**
     * Get the metadata repository instance
     */
    std::shared_ptr<metadata::MetadataRepository> getMetadataRepository() const {
        return metadataRepo_;
    }

    std::shared_ptr<metadata::KnowledgeGraphStore> getKnowledgeGraphStore() const {
        return kgStore_;
    }

    /**
     * Get the vector database instance
     */
    std::shared_ptr<vector::VectorDatabase> getVectorDatabase() const { return vectorDatabase_; }

    /**
     * Get the embedding generator instance
     * Performs lazy initialization on first access to avoid unnecessary daemon connections
     */
    std::shared_ptr<vector::EmbeddingGenerator> getEmbeddingGenerator();

    /**
     * Get a local model provider instance backed directly by a loaded plugin.
     * This avoids daemon IPC for local embedding generation workflows.
     */
    std::shared_ptr<daemon::IModelProvider> getLocalModelProvider();

    /**
     * Get the currently selected embedding model name, if one was resolved.
     */
    const std::string& getEmbeddingModelName() const { return embeddingModelName_; }

    /**
     * Get the immutable embedding policy captured for this CLI data-path lifecycle.
     */
    const daemon::ResolvedEmbeddingConfig& getResolvedEmbeddingConfig();

    /**
     * Get the connection pool instance
     */
    std::shared_ptr<metadata::ConnectionPool> getConnectionPool() const { return connectionPool_; }

    /**
     * Get the database instance
     */
    std::shared_ptr<metadata::Database> getDatabase() const { return database_; }

    /**
     * Get the application context for services
     * Lazily initializes the context on first access
     */
    std::shared_ptr<app::services::AppContext> getAppContext();

    /**
     * Get the data directory path
     */
    std::filesystem::path getDataPath() const { return dataPath_; }

    // True if user explicitly provided --data-dir/--storage on this run
    bool hasExplicitDataDir() const;

    /**
     * Set the data directory path
     */
    void setDataPath(const std::filesystem::path& p) {
        dataPath_ = p;
        embeddingPolicy_.reset();
    }

    /**
     * Get verbose flag
     */
    bool getVerbose() const { return verbose_; }

    /**
     * Get JSON output flag
     */
    bool getJsonOutput() const { return jsonOutput_; }

    /**
     * Set JSON output flag (e.g. when a subcommand receives --format json)
     */
    void setJsonOutput(bool enabled) { jsonOutput_ = enabled; }

    void registerReadOptions(CLI::App& command);
    std::size_t outputBudgetChars() const { return retrievalOutputConfig_.budgetChars; }
    bool getQuiet() const { return quiet_; }
    const RetrievalOutputConfig& retrievalOutputConfig() const { return retrievalOutputConfig_; }
    Result<RepoIndex> readRepoIndex(const std::filesystem::path& root);
    Result<RepoIndex> readRepoIndex(const RepoFiles& files);
    Result<RepoDiff> repoFreshness(const RepoFiles& files);

    /**
     * Ensure storage is initialized (lazy)
     */
    Result<void> ensureStorageInitialized();

    /**
     * Ensure only metadata DB access is initialized.
     * Use for read-only metadata commands that do not need CAS, refs DB, KG, vectors, or plugins.
     */
    Result<void> ensureMetadataInitialized();

    /**
     * Fast path for metadata value counts query.
     * Opens database directly without full storage initialization.
     * Use this for simple read-only metadata queries to avoid the overhead
     * of initializing ContentStore, VectorDatabase, EmbeddingGenerator, etc.
     */
    Result<std::unordered_map<std::string, std::vector<metadata::MetadataValueCount>>>
    fastMetadataValueCounts(const std::vector<std::string>& keys, int limit = 10000);

    /**
     * Register a command
     */
    void registerCommand(std::unique_ptr<ICommand> command);

    /**
     * Defer execution of a command until after parsing; runner will execute once via async spawn.
     */
    void setPendingCommand(ICommand* cmd);

    /// A command-specific hint printed under the error when the command fails.
    void setErrorHint(std::string hint) { errorHint_ = std::move(hint); }

    /// The registered command or alias nearest to `typed`, or empty when none is close.
    static std::string closestCommandName(std::string_view typed);

    /**
     * Find the magic_numbers.json file in standard locations
     */
    static std::filesystem::path findMagicNumbersFile();

private:
    // Track if config provided data dir and the CLI option to enforce precedence
    CLI::Option* storageOpt_{nullptr};
    /**
     * Compression configuration loaded from config file
     */
    struct CompressionConfig {
        bool enable = true;
        std::string algorithm = "zstd";
        int level = 3;
    };
    /**
     * Initialize the storage system
     */
    Result<void> initializeStorage();

    /**
     * Register all built-in commands
     */
    void registerBuiltinCommands();

    /**
     * Register a minimal built-in set when a one-shot command can use a fast path.
     * Returns true if a reduced command set was registered.
     */
    bool registerBuiltinCommandsFor(std::string_view commandName);

    /**
     * Load compression configuration from config file
     */
    CompressionConfig loadCompressionConfig() const;

    /**
     * Get the config file path
     */
    std::filesystem::path getConfigPath() const;
    const daemon::ResolvedEmbeddingConfig& getEmbeddingPolicy();

    /**
     * Check if config migration is needed and prompt user
     */
    void checkConfigMigration(bool suppressStdout = false);

    struct RunParsePlan {
        std::vector<char*> argv;
        std::string perfLabel;
        int argc{0};
    };

    void registerCommandsForRun(std::string_view subcmd);
    RunParsePlan buildRunParsePlan(int argc, char* argv[],
                                   const std::vector<std::string>& topLevelCommands) const;
    void parseRunPlan(const RunParsePlan& plan);
    // Arguments no command recognises, found by parsing `plan` with every
    // callback removed so nothing runs.
    int reportUnrecognizedArguments(const std::vector<std::string>& extra,
                                    std::string_view subcmd) const;
    void applyParsedLogLevel();
    void applyParsedDataDirPrecedence();
    void runConfigMigrationPreflight(std::string_view subcmd, bool suppressStdout = false);
    int runPendingCommand();

private:
    boost::asio::any_io_executor executor_;

    std::unique_ptr<CLI::App> app_;
    std::vector<std::unique_ptr<ICommand>> commands_;

    // Core components
    std::shared_ptr<api::IContentStore> contentStore_;
    std::shared_ptr<metadata::ConnectionPool> connectionPool_;
    std::shared_ptr<metadata::Database> database_;
    std::shared_ptr<metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<metadata::KnowledgeGraphStore> kgStore_;
    std::shared_ptr<vector::VectorDatabase> vectorDatabase_;
    std::shared_ptr<vector::EmbeddingGenerator> embeddingGenerator_; // Unified embedding generator
    std::shared_ptr<daemon::IModelProvider> localModelProvider_;
    std::shared_ptr<const daemon::ResolvedEmbeddingConfig> embeddingPolicy_;

    // App services context
    std::shared_ptr<app::services::AppContext> appContext_;
    mutable std::mutex appContextMutex_;

    // Configuration
    std::filesystem::path dataPath_;
    std::string embeddingModelName_;
    bool verbose_ = false;
    bool jsonOutput_ = false;
    bool quiet_ = false;
    RetrievalOutputConfig retrievalOutputConfig_;

    // Deferred execution: a single command to run post-parse
    void printCommandError(const Error& error) const;
    ICommand* pendingCommand_ = nullptr;
    std::string errorHint_;
    bool skipGlobalTeardown_ = false;
};

} // namespace yams::cli
