#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <yams/app/services/graph_context_service.hpp>
#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/graph_explore_presenter.h>
#include <yams/cli/graph_helpers.h>
#include <yams/cli/graph_ingest_support.h>
#include <yams/cli/graph_query_execution.h>
#include <yams/cli/graph_query_presenter.h>
#include <yams/cli/graph_scope_support.h>
#include <yams/cli/graph_topology_presenter.h>
#include <yams/cli/graph_topology_support.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/fs_utils.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/node_key_utils.h>
#include <yams/metadata/path_utils.h>
#include <yams/topology/topology_metadata_store.h>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>

namespace yams::cli {

using json = nlohmann::json;

namespace {

std::string normalizeScopePath(std::string_view value) {
    auto normalized = common::canonicalizePathForComparison(value);
#ifdef _WIN32
    std::ranges::transform(normalized, normalized.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
#endif
    return normalized;
}

bool graphPathWithinScope(std::string_view candidatePath, const std::filesystem::path& scopePath) {
    if (candidatePath.empty()) {
        return false;
    }
    const auto candidate = normalizeScopePath(candidatePath);
    auto scope = normalizeScopePath(scopePath.generic_string());
    if (candidate == scope) {
        return true;
    }
    if (!scope.empty() && scope.back() != '/') {
        scope.push_back('/');
    }
    return candidate.starts_with(scope);
}

bool graphNodeKeyWithinScope(std::string_view nodeKey, const std::filesystem::path& scopePath) {
    if (const auto sourcePath = metadata::sourcePathFromNodeKey(nodeKey)) {
        return graphPathWithinScope(*sourcePath, scopePath);
    }
    std::string normalizedNodeKey(nodeKey);
#ifdef _WIN32
    std::ranges::transform(normalizedNodeKey, normalizedNodeKey.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
#endif
    const auto scope = normalizeScopePath(scopePath.generic_string());
    const auto offset = normalizedNodeKey.find(scope);
    if (offset == std::string::npos) {
        return false;
    }
    if (offset != 0 && normalizedNodeKey[offset - 1] != '@' &&
        normalizedNodeKey[offset - 1] != '/' && normalizedNodeKey[offset - 1] != ':') {
        return false;
    }
    const auto end = offset + scope.size();
    return end == normalizedNodeKey.size() || normalizedNodeKey[end] == '/' ||
           normalizedNodeKey[end] == '@';
}

bool graphExploreEscapesScope(const app::services::GraphExploreResponse& response,
                              const std::filesystem::path& scopePath) {
    const auto symbolEscapes = std::ranges::any_of(response.entrySymbols, [&](const auto& symbol) {
        return !graphPathWithinScope(symbol.filePath, scopePath);
    });
    const auto fileEscapes = std::ranges::any_of(response.files, [&](const auto& file) {
        return !graphPathWithinScope(file.filePath, scopePath);
    });
    const auto relationEscapes =
        std::ranges::any_of(response.relationships, [&](const auto& relation) {
            return !graphNodeKeyWithinScope(relation.sourceNodeKey, scopePath) ||
                   !graphNodeKeyWithinScope(relation.targetNodeKey, scopePath);
        });
    return symbolEscapes || fileEscapes || relationEscapes;
}

} // namespace

class GraphCommand : public ICommand {
public:
    std::string getName() const override { return "graph"; }
    std::string getDescription() const override {
        return "Inspect knowledge graph relationships and entities";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;
        auto* cmd = app.add_subcommand(getName(), getDescription());
        if (cli_)
            cli_->registerReadOptions(*cmd);

        // Target selection - multiple options available
        auto* group = cmd->add_option_group("target");
        group->add_option("hash", hash_, "SHA-256 of the target document");
        group->add_option("--name", name_, "Path/name of the target document");
        group->add_option("--node-key", nodeKey_, "Direct KG node key (e.g., fn:abc123:0x1000)");
        group->add_option("--node-id", nodeId_, "Direct KG node ID (integer)");
        // For listing nodes by type without traversal
        group->add_option("--list-type", listNodeType_,
                          "List KG nodes by type (e.g., binary.function, binary.import)");

        cmd->add_option("--depth", depth_, "Graph traversal depth (1-5)")
            ->default_val(1)
            ->check(CLI::Range(1, 5));
        cmd->add_option(
            "--explore", exploreQuery_,
            "Build graph context for a symbol, file, or natural-language query; a file expands "
            "to files in its directory, sharing its tags, or semantically near it");
        cmd->add_option("--max-files", exploreMaxFiles_, "Maximum files to include for --explore")
            ->default_val(8);

        // Agent-oriented navigation ops (share --depth where relevant)
        cmd->add_option(
            "--lookup", lookupSymbol_,
            "Resolve a named node (symbol or ingested); fails on stores with only file nodes");
        cmd->add_option("--at-file", lookupAtFile_, "Disambiguate --lookup by file path substring");
        cmd->add_option(
            "--trace", traceFrom_,
            "Trace a path from this node (use with --to); needs symbol or ingested nodes");
        cmd->add_option("--to", traceTo_, "Target symbol for --trace");

        // Relation filtering for traversal
        cmd->add_option("--relation,-r", relationFilter_,
                        "Filter edges by relation (e.g., calls, contains, imports)");

        // Output options
        limitOption_ =
            cmd->add_option("--limit,-l", limit_, "Maximum results to return")->default_val(100);
        cmd->add_option("--offset", offset_, "Pagination offset")->default_val(0);
        cmd->add_flag("-v,--verbose", verbose_, "Verbose output with properties");
        cmd->add_flag("--json", jsonOutput_, "Output as JSON");
        cmd->add_option("--format", outputFormat_, "Output format: table, json, dot (for graphviz)")
            ->default_val("table");

        // Search within node properties (for binary analysis)
        cmd->add_option("--prop-filter", propFilter_,
                        "Filter nodes by JSON property (e.g., 'decompiled:malloc')");

        auto* scopeCwd =
            cmd->add_flag("--scope-cwd", scopeToCwd_,
                          "Scope list/topology results under CWD; --explore is scoped by default");
        auto* globalExplore =
            cmd->add_flag("--global", globalExplore_,
                          "Allow --explore results outside the current working directory");
        scopeCwd->excludes(globalExplore);
        globalExplore->excludes(scopeCwd);

        // yams-66h: List available node types with counts
        cmd->add_flag("--list-types", listTypes_, "List available node types with counts");

        // yams-kt5t: List relation types with counts
        cmd->add_flag("--relations", listRelations_, "List available relation types with counts");

        // yams-kt5t: Search nodes by label pattern
        cmd->add_option("--search", searchPattern_,
                        "Search nodes by label pattern (supports * and ? wildcards)");

        cmd->add_flag("--topology-snapshots", topologySnapshots_,
                      "Show topology snapshot summary from the artifact store");
        cmd->add_flag("--topology-clusters", topologyClusters_,
                      "List topology clusters from the artifact store");
        cmd->add_option("--cluster", topologyClusterId_, "Show detail for a topology cluster id");
        cmd->add_option("--snapshot", topologySnapshotId_,
                        "Specific topology snapshot id (defaults to latest)");

        // Write subcommands for external graphs (same payload as the MCP graph tool).
        auto* ingest = cmd->add_subcommand(
            "ingest",
            "Upsert nodes, edges and aliases from a JSON payload (MCP graph ingest shape)");
        ingest
            ->add_option("--file,-f", ingestFile_,
                         "Payload file with nodes/edges/aliases, or '-' for stdin")
            ->required();
        ingest->add_flag("--json", jsonOutput_, "Output as JSON");
        ingest->add_flag("--strict", ingestStrict_,
                         "Exit non-zero when any row was refused (ns_conflicts) or any edge "
                         "was unresolved; written rows stay written");
        ingest->callback([this]() {
            mode_ = Mode::Ingest;
            cli_->setPendingCommand(this);
        });

        auto* remove = cmd->add_subcommand(
            "remove",
            "Delete graph rows whose properties.ns equals --ns (never by relation alone)");
        remove->add_option("--ns", removeNs_, "Caller namespace to remove (properties.ns)")
            ->required()
            ->check([](const std::string& value) {
                return value.empty() ? std::string("--ns must not be empty") : std::string{};
            });
        remove->add_option("--relation,-r", removeRelation_,
                           "Only remove namespaced edges with this relation; keep nodes");
        remove->add_flag("--dry-run", removeDryRun_, "Report what would be removed");
        remove->add_flag("--include-foreign-edges", removeIncludeForeign_,
                         "Also remove other owners' edges that touch the namespace's nodes");
        remove->add_flag("--json", jsonOutput_, "Output as JSON");
        remove->callback([this]() {
            mode_ = Mode::Remove;
            cli_->setPendingCommand(this);
        });

        auto* link = cmd->add_subcommand(
            "link", "Create a typed edge between two documents or knowledge graph nodes");
        link->add_option("src", linkSrc_, "Source document (name, path, hash) or KG node key")
            ->required();
        link->add_option("dst", linkDst_, "Destination document (name, path, hash) or KG node key")
            ->required();
        link->add_option("-r,--rel,--relation", linkRelation_,
                         "Edge relation (e.g., supports, contradicts, supersedes)")
            ->required();
        link->add_option("-w,--weight", linkWeight_, "Edge weight (default: 1.0)")
            ->default_val(1.0f);
        link->add_option("--ns,--namespace", linkNs_,
                         "Optional namespace stored in edge properties.ns")
            ->check([](const std::string& value) {
                return value.empty() ? std::string("--ns must not be empty") : std::string{};
            });
        link->add_option("--note", linkNote_, "Optional note stored in edge properties.note");
        link->add_option("--prop", linkProps_, "Optional edge property as key=value (repeatable)")
            ->allow_extra_args(false);
        link->add_flag("--json", jsonOutput_, "Output as JSON");
        link->callback([this]() {
            mode_ = Mode::Link;
            cli_->setPendingCommand(this);
        });

        cmd->callback([this]() { cli_->setPendingCommand(this); });
    }

    Result<void> execute() override { return Result<void>(); }

    boost::asio::awaitable<Result<void>> executeAsync() override {
        OutputBudget outputBudget(std::cout, cli_ ? cli_->outputBudgetChars() : 0);
        try {
            using namespace yams::daemon;
            invocationCwd_ = invocationCwdForCli();

            if (mode_ == Mode::Ingest) {
                co_return co_await executeIngest();
            }
            if (mode_ == Mode::Remove) {
                co_return co_await executeRemove();
            }
            if (mode_ == Mode::Link) {
                co_return co_await executeLink();
            }

            if (!exploreQuery_.empty()) {
                co_return co_await executeGraphExplore();
            }

            if (!lookupSymbol_.empty()) {
                co_return co_await executeGraphLookup();
            }
            if (!traceFrom_.empty()) {
                co_return co_await executeGraphTrace();
            }

            // yams-66h: Handle --list-types mode (show available node types)
            if (listTypes_) {
                co_return co_await executeListTypes();
            }

            // yams-kt5t: Handle --relations mode (show relation types with counts)
            if (listRelations_) {
                co_return co_await executeListRelations();
            }

            // yams-kt5t: Handle --search mode (search nodes by label pattern)
            if (!searchPattern_.empty()) {
                co_return co_await executeSearch();
            }

            if (topologySnapshots_) {
                co_return executeTopologySnapshots();
            }

            if (topologyClusters_) {
                co_return executeTopologyClusters();
            }

            if (!topologyClusterId_.empty()) {
                co_return executeTopologyClusterDetail();
            }

            // Handle --list-type mode (list nodes by type without traversal)
            if (!listNodeType_.empty()) {
                co_return co_await executeListByType();
            }

            // Handle standard graph traversal
            co_return co_await executeGraphTraversal();

        } catch (const std::exception& e) {
            co_return Error{ErrorCode::Unknown, e.what()};
        }
    }

private:
    static Result<std::string> readIngestPayload(const std::string& path) {
        if (path == "-") {
            std::string text{std::istreambuf_iterator<char>(std::cin),
                             std::istreambuf_iterator<char>()};
            return text;
        }
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            return Error{ErrorCode::FileNotFound, "Cannot read graph ingest payload: " + path};
        }
        std::ostringstream buffer;
        buffer << in.rdbuf();
        return buffer.str();
    }

    boost::asio::awaitable<Result<void>> executeIngest() {
        auto text = readIngestPayload(ingestFile_);
        if (!text) {
            co_return text.error();
        }
        auto request = parseGraphIngestPayloadText(text.value());
        if (!request) {
            co_return request.error();
        }

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        // Chunks run in order (nodes, then edges, then aliases); each one commits on its own.
        // Stop at the first chunk that fails, and always report what did commit.
        const auto chunks = chunkGraphIngestRequest(request.value(), kGraphIngestChunkRows);
        GraphIngestProgress progress(chunks.size());
        for (const auto& chunk : chunks) {
            auto r = co_await client.call<yams::daemon::KgIngestRequest>(chunk);
            if (!progress.record(r)) {
                break;
            }
        }
        const auto& merged = progress.merged();

        if (wantsJsonOutput()) {
            std::cout << graphIngestProgressToJson(progress).dump(2) << "\n";
        } else {
            std::cout << "nodes: " << merged.nodesInserted << " inserted, " << merged.nodesUpdated
                      << " updated, " << merged.nodesSkipped << " skipped\n";
            std::cout << "edges: " << merged.edgesInserted << " inserted, " << merged.edgesUpdated
                      << " updated, " << merged.edgesSkipped << " skipped ("
                      << merged.unresolvedEdges.size() << " unresolved)\n";
            std::cout << "aliases: " << merged.aliasesInserted << " inserted, "
                      << merged.aliasesUpdated << " updated, " << merged.aliasesSkipped
                      << " skipped\n";
            if (!merged.nsConflicts.empty()) {
                std::cout << "ns conflicts: " << merged.nsConflicts.size()
                          << " rows refused (use --json for the list)\n";
            }
            std::cout << "chunks: " << progress.chunksCommitted() << "/" << progress.chunksTotal()
                      << " committed\n";
            constexpr std::size_t kShown = 20;
            for (std::size_t i = 0; i < merged.unresolvedEdges.size() && i < kShown; ++i) {
                const auto& edge = merged.unresolvedEdges[i];
                std::cout << "  unresolved: " << edge.srcNodeKey << " -[" << edge.relation << "]-> "
                          << edge.dstNodeKey << " (missing "
                          << (edge.srcMissing && edge.dstMissing ? "both"
                              : edge.srcMissing                  ? "src"
                                                                 : "dst")
                          << ")\n";
            }
            if (merged.unresolvedEdges.size() > kShown) {
                std::cout << "  ... " << (merged.unresolvedEdges.size() - kShown)
                          << " more (use --json for the full list)\n";
            }
            for (const auto& error : merged.errors) {
                if (error.rfind("Edge ", 0) != 0 && error.rfind("Namespace conflict", 0) != 0) {
                    std::cerr << "warning: " << error << "\n";
                }
            }
        }
        if (!progress.complete()) {
            co_return Error{ErrorCode::WriteError,
                            "Graph ingest stopped: " + progress.failure() + " (" +
                                std::to_string(progress.chunksCommitted()) + "/" +
                                std::to_string(progress.chunksTotal()) + " chunks committed)"};
        }
        if (ingestStrict_ && progress.hasRefusals()) {
            co_return Error{ErrorCode::ValidationError,
                            "strict: " + std::to_string(merged.nsConflicts.size()) +
                                " ns conflicts, " + std::to_string(merged.unresolvedEdges.size()) +
                                " unresolved edges (committed rows were kept)"};
        }
        co_return Result<void>();
    }

    boost::asio::awaitable<Result<void>> executeRemove() {
        yams::daemon::KgRemoveRequest request;
        request.ns = removeNs_;
        request.relation = removeRelation_;
        request.dryRun = removeDryRun_;
        request.includeForeignEdges = removeIncludeForeign_;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        auto r = co_await client.call<yams::daemon::KgRemoveRequest>(request);
        if (!r) {
            co_return Error{r.error().code, "Graph removal failed: " + r.error().message};
        }
        if (wantsJsonOutput()) {
            std::cout << graphRemoveResponseToJson(r.value(), removeNs_, removeRelation_).dump(2)
                      << "\n";
        } else {
            const auto& resp = r.value();
            std::cout << (resp.dryRun || resp.refused ? "would remove " : "removed ")
                      << resp.nodesRemoved << " nodes, " << resp.edgesRemoved << " edges ("
                      << resp.foreignEdgesRemoved
                      << " not owned by the namespace) (ns=" << removeNs_;
            if (!removeRelation_.empty()) {
                std::cout << ", relation=" << removeRelation_;
            }
            std::cout << ")\n";
        }
        if (r.value().refused) {
            co_return Error{ErrorCode::InvalidOperation,
                            "refused: " + std::to_string(r.value().foreignEdgesRemoved) +
                                " incident edges are not owned by '" + removeNs_ +
                                "'; nothing was removed. Re-run with --include-foreign-edges to "
                                "remove them too"};
        }
        co_return Result<void>();
    }

    boost::asio::awaitable<Result<void>> executeLink() {
        auto normalizedRelation = normalizeGraphLinkRelation(linkRelation_);
        if (!normalizedRelation) {
            co_return normalizedRelation.error();
        }
        auto validatedWeight = validateGraphLinkWeight(linkWeight_);
        if (!validatedWeight) {
            co_return validatedWeight.error();
        }
        auto propertiesJson = buildGraphLinkPropertiesJson(linkNs_, linkNote_, linkProps_);
        if (!propertiesJson) {
            co_return propertiesJson.error();
        }

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        auto srcRes = co_await resolveGraphLinkEndpoint(client, linkSrc_, "source", invocationCwd_);
        if (!srcRes) {
            co_return srcRes.error();
        }
        auto dstRes =
            co_await resolveGraphLinkEndpoint(client, linkDst_, "destination", invocationCwd_);
        if (!dstRes) {
            co_return dstRes.error();
        }

        GraphLinkRequestOptions reqOptions;
        reqOptions.src = std::move(srcRes.value());
        reqOptions.dst = std::move(dstRes.value());
        reqOptions.relation = normalizedRelation.value();
        reqOptions.weight = validatedWeight.value();
        reqOptions.ns = linkNs_;
        reqOptions.note = linkNote_;
        reqOptions.props = linkProps_;

        auto requestRes = buildGraphLinkIngestRequest(reqOptions);
        if (!requestRes) {
            co_return requestRes.error();
        }
        const auto& request = requestRes.value();

        auto r = co_await client.call<yams::daemon::KgIngestRequest>(request);
        if (!r) {
            co_return Error{r.error().code, "Graph link failed: " + r.error().message};
        }
        const auto& resp = r.value();
        if (!resp.success) {
            const std::string detail =
                resp.errors.empty() ? std::string("ingest did not commit") : resp.errors.back();
            co_return Error{ErrorCode::WriteError, "Graph link failed: " + detail};
        }
        if (!resp.nsConflicts.empty()) {
            const auto& conflict = resp.nsConflicts.front();
            co_return Error{ErrorCode::InvalidOperation, "Namespace conflict (" + conflict.reason +
                                                             ") linking " + reqOptions.src.nodeKey +
                                                             " -[" + normalizedRelation.value() +
                                                             "]-> " + reqOptions.dst.nodeKey};
        }
        if (!resp.unresolvedEdges.empty()) {
            const auto& unresolved = resp.unresolvedEdges.front();
            std::string which = (unresolved.srcMissing && unresolved.dstMissing)
                                    ? "source and destination"
                                : unresolved.srcMissing ? "source"
                                                        : "destination";
            co_return Error{ErrorCode::NotFound, "Unresolved link " + which +
                                                     " endpoint: " + unresolved.srcNodeKey +
                                                     " -> " + unresolved.dstNodeKey};
        }

        GraphLinkJsonSummary summary;
        summary.srcNodeKey = reqOptions.src.nodeKey;
        summary.dstNodeKey = reqOptions.dst.nodeKey;
        summary.relation = normalizedRelation.value();
        summary.weight = validatedWeight.value();
        summary.ns = request.ns;
        summary.propertiesJson = propertiesJson.value();
        summary.ingest = resp;

        if (wantsJsonOutput()) {
            std::cout << graphLinkResponseToJson(summary).dump(2) << "\n";
        } else {
            const char* verb = resp.edgesInserted > 0  ? "Linked"
                               : resp.edgesUpdated > 0 ? "Updated"
                                                       : "Unchanged";
            std::cout << verb << " " << summary.srcNodeKey << " -[" << summary.relation << "]-> "
                      << summary.dstNodeKey << " (weight=" << summary.weight;
            if (!summary.ns.empty()) {
                std::cout << ", ns=" << summary.ns;
            }
            std::cout << ")\n";
        }
        co_return Result<void>();
    }

    Result<yams::cli::CliDaemonClientLease> acquireGraphClientLease() const {
        yams::daemon::ClientConfig cfg;
        if (cli_ && cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        cfg.requestTimeout = std::chrono::milliseconds(60000);
        return yams::cli::acquire_cli_daemon_client_shared_with_policy(
            cfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback, 1, 12,
            std::chrono::milliseconds(10000));
    }

    bool wantsJsonOutput() const {
        return jsonOutput_ || outputFormat_ == "json" || (cli_ != nullptr && cli_->getJsonOutput());
    }

    void printFallbackNoticeIfNeeded(const yams::cli::CliDaemonClientPlan& plan) const {
        if (!plan.usedInProcessFallback) {
            return;
        }
        if (!plan.fallbackReason.empty()) {
            spdlog::info("graph: socket transport unavailable; using in-process transport: {}",
                         plan.fallbackReason);
        } else {
            spdlog::info("graph: socket transport unavailable; using in-process transport");
        }
        if (wantsJsonOutput()) {
            return;
        }
        const bool verboseMode = verbose_ || (cli_ != nullptr && cli_->getVerbose());
        if (!verboseMode) {
            return;
        }
        std::cout << "Using in-process transport (socket daemon not ready)"
                  << "\n";
        if (!plan.fallbackReason.empty()) {
            std::cout << "  Reason: " << plan.fallbackReason << "\n";
        }
    }

    void printGraphNotFoundHints(const std::string& name) const {
        const auto displayName = projectPathForCli(name, invocationCwd_);
        if (!displayName.empty()) {
            std::cout << yams::cli::ui::status_info("If this file is new, run: yams add \"" +
                                                    displayName + "\" --sync")
                      << "\n";
            std::cout << yams::cli::ui::status_info("Then retry: yams graph --name \"" +
                                                    displayName + "\" --depth " +
                                                    std::to_string(depth_))
                      << "\n";
        }
        if (auto searchHint = buildGraphSearchHint(name, invocationCwd_); !searchHint.empty()) {
            std::cout << yams::cli::ui::status_info("Or explore graph labels with: " + searchHint)
                      << "\n";
        }
    }

    struct GraphSearchGroup {
        std::string key;
        std::string label;
        std::string path;
        std::vector<const yams::daemon::GraphNode*> nodes;
        std::set<std::string> types;
        bool generatedOrCache{false};
    };

    static bool isGeneratedOrCachePath(std::string_view path) {
        return path.find("/.cache/") != std::string_view::npos ||
               path.find("/build/") != std::string_view::npos ||
               path.find("/public/search/") != std::string_view::npos ||
               path.find("/node_modules/") != std::string_view::npos ||
               path.find("/third_party/") != std::string_view::npos ||
               path.find("/.git/") != std::string_view::npos;
    }

    static std::string canonicalGraphSearchPath(const yams::daemon::GraphNode& node) {
        auto path = displayGraphNodePath(node);
        if (path.empty()) {
            path = node.label;
        }
        if (path.empty()) {
            return {};
        }
        try {
            auto derived = yams::metadata::computePathDerivedValues(path);
            if (!derived.normalizedPath.empty()) {
                return derived.normalizedPath;
            }
        } catch (const std::exception& e) {
            spdlog::trace("graph: canonical path fallback for '{}': {}", path, e.what());
        } catch (...) {
            spdlog::trace("graph: canonical path fallback for '{}'", path);
        }
        return std::filesystem::path(path).lexically_normal().generic_string();
    }

    static std::vector<GraphSearchGroup>
    buildCanonicalGraphSearchGroups(const std::vector<yams::daemon::GraphNode>& nodes) {
        std::map<std::string, GraphSearchGroup> byKey;
        for (const auto& node : nodes) {
            auto key = canonicalGraphSearchPath(node);
            if (key.empty()) {
                key = node.nodeKey.empty() ? std::to_string(node.nodeId) : node.nodeKey;
            }
            auto& group = byKey[key];
            if (group.key.empty()) {
                group.key = key;
                group.path = displayGraphNodePath(node);
                if (group.path.empty() && key.find('/') != std::string::npos) {
                    group.path = key;
                }
                group.label = group.path.empty() ? node.label : group.path;
                group.generatedOrCache = isGeneratedOrCachePath(key) ||
                                         isGeneratedOrCachePath(group.path) ||
                                         isGeneratedOrCachePath(node.label);
            }
            group.nodes.push_back(&node);
            if (!node.type.empty()) {
                group.types.insert(node.type);
            }
        }

        std::vector<GraphSearchGroup> groups;
        groups.reserve(byKey.size());
        for (auto& [_, group] : byKey) {
            groups.push_back(std::move(group));
        }
        return groups;
    }

    json makeGraphSearchGroupJson(const GraphSearchGroup& group,
                                  const std::filesystem::path& cwd) const {
        json out;
        out["key"] = group.key;
        out["label"] = group.label.find('/') == std::string::npos
                           ? group.label
                           : projectPathForCli(group.label, cwd);
        if (!group.path.empty()) {
            out["path"] = group.path;
        }
        out["nodeCount"] = group.nodes.size();
        out["generatedOrCache"] = group.generatedOrCache;
        out["types"] = json::array();
        for (const auto& type : group.types) {
            out["types"].push_back(type);
        }
        out["nodeIds"] = json::array();
        for (const auto* node : group.nodes) {
            out["nodeIds"].push_back(node->nodeId);
        }
        return out;
    }

    GraphTopologySupport topologySupport() const {
        return GraphTopologySupport(cli_, topologySnapshotId_);
    }

    Result<void> executeTopologySnapshots() {
        auto support = topologySupport();
        auto snapshotRes = support.loadTopologySnapshot();
        if (!snapshotRes) {
            return snapshotRes.error();
        }

        TopologyCommandRenderOptions options;
        options.jsonOutput = wantsJsonOutput();
        options.verbose = verbose_;
        options.requestedSnapshotId = topologySnapshotId_;
        return renderTopologySnapshots(std::cout, snapshotRes.value(), options);
    }

    Result<void> executeTopologyClusters() {
        auto support = topologySupport();
        auto snapshotRes = support.loadTopologySnapshot();
        if (!snapshotRes) {
            return snapshotRes.error();
        }
        const auto& snapshotOpt = snapshotRes.value();
        if (!snapshotOpt.has_value()) {
            if (wantsJsonOutput()) {
                json out;
                out["snapshot_id"] =
                    topologySnapshotId_.empty() ? json(nullptr) : json(topologySnapshotId_);
                out["clusters"] = json::array();
                std::cout << out.dump(2) << "\n";
            } else {
                std::cout << yams::cli::ui::section_header("Topology Clusters") << "\n\n";
                std::cout << yams::cli::ui::status_info("No topology snapshot available") << "\n";
            }
            return Result<void>();
        }

        TopologyCommandRenderOptions options;
        options.jsonOutput = wantsJsonOutput();
        options.verbose = verbose_;
        options.scopeToCwd = scopeToCwd_;
        options.cwd = std::filesystem::current_path();
        return renderTopologyClusters(std::cout, *snapshotOpt, support, options);
    }

    Result<void> executeTopologyClusterDetail() {
        auto support = topologySupport();
        auto snapshotRes = support.loadTopologySnapshot();
        if (!snapshotRes) {
            return snapshotRes.error();
        }

        const auto& snapshotOpt = snapshotRes.value();
        if (!snapshotOpt.has_value()) {
            return Error{ErrorCode::NotFound, "No topology snapshot available"};
        }

        TopologyCommandRenderOptions options;
        options.jsonOutput = wantsJsonOutput();
        options.scopeToCwd = scopeToCwd_;
        options.cwd = std::filesystem::current_path();
        options.clusterId = topologyClusterId_;
        return renderTopologyClusterDetail(std::cout, *snapshotOpt, support, options);
    }

    // yams-66h: List available node types with counts
    boost::asio::awaitable<Result<void>> executeListTypes() {
        using namespace yams::daemon;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        auto r = co_await executeGraphListTypesQuery(client);
        if (!r) {
            std::cerr << "Graph query error: " << r.error().message << "\n";
            co_return r.error();
        }

        const auto& resp = r.value();

        if (!resp.kgAvailable) {
            std::cout << yams::cli::ui::status_error("Knowledge graph not available") << "\n";
            co_return Result<void>();
        }

        if (wantsJsonOutput()) {
            json out;
            out["totalTypes"] = resp.nodeTypeCounts.size();
            json types = json::array();
            for (const auto& [type, count] : resp.nodeTypeCounts) {
                types.push_back({{"type", type}, {"count", count}});
            }
            out["nodeTypes"] = types;
            std::cout << out.dump(2) << "\n";
        } else {
            std::cout << yams::cli::ui::section_header("Available Node Types") << "\n\n";

            if (resp.nodeTypeCounts.empty()) {
                std::cout << yams::cli::ui::status_info("No node types found in knowledge graph")
                          << "\n";
                std::cout << "\nHint: Add files with 'yams add <path>' to populate the graph.\n";
            } else {
                // Build table
                yams::cli::ui::Table table;
                table.headers = {"TYPE", "COUNT"};
                table.has_header = true;

                uint64_t totalNodes = 0;
                for (const auto& [type, count] : resp.nodeTypeCounts) {
                    table.add_row({type, yams::cli::ui::format_number(count)});
                    totalNodes += count;
                }

                yams::cli::ui::render_table(std::cout, table);

                std::cout << "\n"
                          << yams::cli::ui::status_info(
                                 "Total: " + yams::cli::ui::format_number(totalNodes) +
                                 " nodes across " + std::to_string(resp.nodeTypeCounts.size()) +
                                 " types")
                          << "\n";
                std::cout << "\nUsage: yams graph --list-type <type> to view nodes of a type\n";
            }
        }

        co_return Result<void>();
    }

    // yams-kt5t: List relation types with counts
    boost::asio::awaitable<Result<void>> executeListRelations() {
        using namespace yams::daemon;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        auto r = co_await executeGraphListRelationsQuery(client);
        if (!r) {
            std::cerr << "Graph query error: " << r.error().message << "\n";
            co_return r.error();
        }

        const auto& resp = r.value();

        if (!resp.kgAvailable) {
            std::cout << yams::cli::ui::status_error("Knowledge graph not available") << "\n";
            co_return Result<void>();
        }

        if (wantsJsonOutput()) {
            json out;
            out["totalRelations"] = resp.relationTypeCounts.size();
            json relations = json::array();
            for (const auto& [relation, count] : resp.relationTypeCounts) {
                relations.push_back({{"relation", relation}, {"count", count}});
            }
            out["relationTypes"] = relations;
            std::cout << out.dump(2) << "\n";
        } else {
            std::cout << yams::cli::ui::section_header("Available Relation Types") << "\n\n";

            if (resp.relationTypeCounts.empty()) {
                std::cout << yams::cli::ui::status_info("No relations found in knowledge graph")
                          << "\n";
                std::cout << "\nHint: Add files with 'yams add <path>' to populate the graph.\n";
            } else {
                // Build table
                yams::cli::ui::Table table;
                table.headers = {"RELATION", "COUNT"};
                table.has_header = true;

                uint64_t totalEdges = 0;
                for (const auto& [relation, count] : resp.relationTypeCounts) {
                    table.add_row({relation, yams::cli::ui::format_number(count)});
                    totalEdges += count;
                }

                yams::cli::ui::render_table(std::cout, table);

                std::cout << "\n"
                          << yams::cli::ui::status_info(
                                 "Total: " + yams::cli::ui::format_number(totalEdges) +
                                 " edges across " + std::to_string(resp.relationTypeCounts.size()) +
                                 " relation types")
                          << "\n";
                std::cout
                    << "\nUsage: yams graph --node-key <key> -r <relation> to filter by relation\n";
            }
        }

        co_return Result<void>();
    }

    // yams-kt5t: Search nodes by label pattern
    boost::asio::awaitable<Result<void>> executeSearch() {
        using namespace yams::daemon;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        auto r = co_await executeGraphSearchQuery(client,
                                                  GraphSearchQueryOptions{.pattern = searchPattern_,
                                                                          .limit = limit_,
                                                                          .offset = offset_,
                                                                          .verbose = verbose_});
        if (!r) {
            std::cerr << "Graph search error: " << r.error().message << "\n";
            co_return r.error();
        }

        const auto& resp = r.value();

        if (!resp.kgAvailable) {
            std::cout << yams::cli::ui::status_error("Knowledge graph not available") << "\n";
            co_return Result<void>();
        }

        const auto cwd = std::filesystem::current_path();
        const auto canonicalGroups = buildCanonicalGraphSearchGroups(resp.connectedNodes);

        if (wantsJsonOutput()) {
            json out;
            out["pattern"] = searchPattern_;
            out["limit"] = limit_;
            out["offset"] = offset_;
            out["totalNodesFound"] = resp.totalNodesFound;
            out["truncated"] = resp.truncated;

            json jsonNodes = json::array();
            for (const auto& node : resp.connectedNodes) {
                jsonNodes.push_back(makeGraphNodeJson(node));
            }
            out["nodes"] = jsonNodes;
            json groups = json::array();
            for (const auto& group : canonicalGroups) {
                groups.push_back(makeGraphSearchGroupJson(group, cwd));
            }
            out["canonicalGroups"] = groups;
            std::cout << out.dump(2) << "\n";
        } else {
            std::cout << yams::cli::ui::section_header("Search: " + searchPattern_) << "\n\n";

            std::string summary = "Found " + yams::cli::ui::format_number(resp.totalNodesFound) +
                                  " matching node" + (resp.totalNodesFound != 1 ? "s" : "");
            std::cout << yams::cli::ui::status_info(summary) << "\n";
            std::vector<const GraphSearchGroup*> visibleGroups;
            visibleGroups.reserve(canonicalGroups.size());
            std::size_t hiddenGroups = 0;
            for (const auto& group : canonicalGroups) {
                if (group.generatedOrCache) {
                    ++hiddenGroups;
                    continue;
                }
                visibleGroups.push_back(&group);
            }
            if (visibleGroups.empty()) {
                for (const auto& group : canonicalGroups) {
                    visibleGroups.push_back(&group);
                }
                hiddenGroups = 0;
            }

            std::cout << "Showing: " << visibleGroups.size() << " canonical group"
                      << (visibleGroups.size() != 1 ? "s" : "") << " from "
                      << resp.connectedNodes.size() << " node"
                      << (resp.connectedNodes.size() != 1 ? "s" : "") << " (offset " << offset_
                      << ", limit " << limit_ << ")";
            if (hiddenGroups > 0) {
                std::cout << " · hidden generated/cache groups: " << hiddenGroups;
            }
            std::cout << "\n\n";

            if (!resp.connectedNodes.empty()) {
                yams::cli::ui::Table table;
                table.headers = {"NODES", "TYPES", "LABEL", "KEY"};
                table.has_header = true;

                for (const auto* group : visibleGroups) {
                    std::string types;
                    for (const auto& type : group->types) {
                        if (!types.empty()) {
                            types += ",";
                        }
                        types += type;
                    }
                    if (types.empty()) {
                        types = "-";
                    }
                    table.add_row({std::to_string(group->nodes.size()),
                                   yams::cli::ui::truncate_to_width(types, 22),
                                   yams::cli::ui::truncate_to_width(
                                       group->label.find('/') == std::string::npos
                                           ? group->label
                                           : projectPathForCli(group->label, cwd),
                                       55),
                                   yams::cli::ui::truncate_to_width(group->key, 48)});
                }
                yams::cli::ui::render_table(std::cout, table);
            }

            if (resp.truncated) {
                std::cout << "\n"
                          << yams::cli::ui::status_warning(
                                 "Results truncated. Use --limit and --offset for pagination.")
                          << "\n";
            }

            std::cout << "\nHint: Use wildcards in pattern: * (any chars), ? (single char)\n";
        }

        co_return Result<void>();
    }

    boost::asio::awaitable<Result<void>> executeListByType() {
        using namespace yams::daemon;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        const auto cwd = std::filesystem::current_path();
        auto r = co_await executeGraphListByTypeQuery(
            client, GraphListByTypeQueryOptions{.nodeType = listNodeType_,
                                                .limit = limit_,
                                                .offset = offset_,
                                                .verbose = verbose_,
                                                .scopePathPrefix =
                                                    scopeToCwd_ ? cwd.generic_string() : ""});
        if (!r) {
            std::cerr << "Graph query error: " << r.error().message << "\n";
            co_return r.error();
        }

        const auto& resp = r.value();
        const auto& nodes = resp.connectedNodes;

        if (wantsJsonOutput()) {
            json out;
            out["type"] = listNodeType_;
            out["limit"] = limit_;
            out["offset"] = offset_;
            out["totalNodesFound"] = resp.totalNodesFound;
            out["truncated"] = resp.truncated;
            out["scoped"] = scopeToCwd_;
            if (scopeToCwd_) {
                out["filteredCount"] = nodes.size();
                out["cwd"] = cwd.generic_string();
            }

            json jsonNodes = json::array();
            for (const auto& node : nodes) {
                jsonNodes.push_back(makeGraphNodeJson(node));
            }
            out["nodes"] = jsonNodes;
            std::cout << out.dump(2) << "\n";
        } else {
            // Table format using ui_helpers for uniform CLI output
            std::cout << yams::cli::ui::section_header("KG Nodes: " + listNodeType_) << "\n\n";

            // Summary line
            std::string summary = "Found " + yams::cli::ui::format_number(resp.totalNodesFound) +
                                  " node" + (resp.totalNodesFound != 1 ? "s" : "");
            std::cout << yams::cli::ui::status_info(summary) << "\n";
            if (scopeToCwd_) {
                std::cout << yams::cli::ui::status_info(std::string{kGraphScopeToCwdDescription})
                          << "\n";
            }
            std::cout << "Showing: " << nodes.size() << " (offset " << offset_ << ", limit "
                      << limit_ << ")\n\n";

            // Build table
            yams::cli::ui::Table table;
            table.headers = {"ID", "LABEL", "KEY"};
            if (verbose_) {
                table.headers.push_back("HASH");
            }
            table.has_header = true;

            for (const auto& node : nodes) {
                std::vector<std::string> row;
                row.push_back(std::to_string(node.nodeId));
                row.push_back(yams::cli::ui::truncate_to_width(node.label, 40));
                row.push_back(yams::cli::ui::truncate_to_width(node.nodeKey, 30));
                if (verbose_) {
                    std::string hashDisplay =
                        node.documentHash.empty() ? "-" : node.documentHash.substr(0, 12) + "...";
                    row.push_back(hashDisplay);
                }
                table.add_row(row);
            }

            yams::cli::ui::render_table(std::cout, table);

            // Properties in verbose mode (after table)
            if (verbose_) {
                renderGraphNodePropertiesSection(std::cout, nodes);
            }

            if (resp.truncated) {
                std::cout << "\n"
                          << yams::cli::ui::status_warning(
                                 "Results truncated. Use --limit and --offset for pagination.")
                          << "\n";
            }
        }

        co_return Result<void>();
    }

    boost::asio::awaitable<Result<void>> executeGraphTraversal() {
        using namespace yams::daemon;

        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        const GraphTraversalQueryOptions traversalOptions{.depth = depth_,
                                                          .limit = limit_,
                                                          .offset = offset_,
                                                          .verbose = verbose_,
                                                          .relationFilter = relationFilter_};

        if (!nodeKey_.empty() || nodeId_ >= 0) {
            auto r = co_await executeGraphTraversalByNode(
                client, traversalOptions, nodeKey_,
                nodeId_ >= 0 ? std::optional<int64_t>{nodeId_} : std::nullopt);
            if (!r) {
                std::cerr << "Graph query error: " << r.error().message << "\n";
                co_return r.error();
            }

            // client.call<GraphQueryRequest> returns Result<GraphQueryResponse> directly
            co_return printGraphQueryResponse(r.value());
        }

        // --name and <hash> resolve the document and list its related documents, starting from
        // doc:<hash>. Path nodes (path:logical:, path:<snapshot>:) only chain to blob versions.
        auto r = co_await executeDocumentGraphLookup(
            client, DocumentGraphLookupOptions{.hash = hash_,
                                               .name = name_,
                                               .depth = depth_,
                                               .limit = limitGiven() ? limit_ : 0,
                                               .verbose = verbose_,
                                               .relationFilter = relationFilter_,
                                               .cwd = invocationCwd_});
        if (!r) {
            if (!name_.empty() &&
                r.error().message.find("Document not found with name") != std::string::npos) {
                printGraphNotFoundHints(name_);
            }
            co_return r.error();
        }

        const auto& resp = r.value();
        co_return printDocumentGraphResponse(resp);
    }

    Result<void> printGraphQueryResponse(const yams::daemon::GraphQueryResponse& resp) {
        return yams::cli::renderGraphQueryResponse(
            std::cout, resp,
            GraphQueryRenderOptions{.jsonOutput = wantsJsonOutput(),
                                    .verbose = verbose_,
                                    .outputFormat = outputFormat_,
                                    .cwd = invocationCwd_});
    }

    // --limit has a default for listings; the document lookup only caps when it is given.
    bool limitGiven() const { return limitOption_ != nullptr && limitOption_->count() > 0; }

    Result<void> printDocumentGraphResponse(const yams::daemon::GetResponse& resp) const {
        return yams::cli::renderDocumentGraphResponse(
            std::cout, resp,
            DocumentGraphRenderOptions{
                .jsonOutput = wantsJsonOutput(), .depth = depth_, .cwd = invocationCwd_});
    }

    boost::asio::awaitable<Result<void>> executeGraphExplore() {
        const bool scopeToInvocationCwd = !globalExplore_;
        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        daemon::GraphExploreRequest req;
        req.query = exploreQuery_;
        if (scopeToInvocationCwd) {
            req.scopePathPrefix = invocationCwd_.lexically_normal().generic_string();
        }
        req.maxFiles = static_cast<uint64_t>(exploreMaxFiles_);

        auto result = co_await client.call(req);
        if (!result) {
            co_return result.error();
        }

        auto appResponse = yams::cli::mapGraphExploreResponseFromDaemon(result.value());
        if (scopeToInvocationCwd && graphExploreEscapesScope(appResponse, invocationCwd_)) {
            co_return Error{ErrorCode::InvalidData,
                            "Daemon graph explore returned results outside the requested scope"};
        }
        if (wantsJsonOutput()) {
            std::cout << yams::cli::makeGraphExploreJson(appResponse).dump(2) << "\n";
        } else {
            yams::cli::renderGraphExploreMarkdown(std::cout, appResponse, invocationCwd_);
        }
        co_return Result<void>();
    }

    template <typename Sym> static void appendSymbolJson(nlohmann::json& arr, const Sym& s) {
        nlohmann::json sj;
        sj["label"] = s.label;
        sj["qualifiedName"] = s.qualifiedName;
        sj["kind"] = s.kind;
        sj["filePath"] = s.filePath;
        if (s.startLine.has_value())
            sj["startLine"] = *s.startLine;
        if (s.endLine.has_value())
            sj["endLine"] = *s.endLine;
        arr.push_back(std::move(sj));
    }

    template <typename Sym> static void printSymbolLine(const Sym& s) {
        std::cout << "  " << s.qualifiedName << " [" << s.kind << "] " << s.filePath;
        if (s.startLine.has_value())
            std::cout << ":" << *s.startLine;
        std::cout << "\n";
    }

    template <typename Resp> void renderLookup(const Resp& resp) const {
        if (wantsJsonOutput()) {
            nlohmann::json j;
            j["symbol"] = resp.symbol;
            j["ambiguous"] = resp.ambiguous;
            j["snippetRenderMicros"] = resp.snippetRenderMicros;
            j["snippetsRendered"] = resp.snippetsRendered;
            j["matches"] = nlohmann::json::array();
            for (const auto& m : resp.matches)
                appendSymbolJson(j["matches"], m);
            j["trail"] = nlohmann::json::array();
            for (const auto& r : resp.trail)
                j["trail"].push_back({{"relation", r.relation},
                                      {"source", r.sourceLabel},
                                      {"target", r.targetLabel}});
            j["warnings"] = resp.warnings;
            std::cout << j.dump(2) << "\n";
            return;
        }
        if (resp.matches.empty()) {
            std::cout << "No symbol matching '" << resp.symbol << "' found\n";
        } else {
            if (resp.ambiguous)
                std::cout << resp.matches.size() << " matches (ambiguous):\n";
            for (const auto& m : resp.matches)
                printSymbolLine(m);
            if (!resp.trail.empty()) {
                std::cout << "Relationships:\n";
                for (const auto& r : resp.trail)
                    std::cout << "  " << r.sourceLabel << " --" << r.relation << "--> "
                              << r.targetLabel << "\n";
            }
        }
        for (const auto& w : resp.warnings)
            std::cout << "warning: " << w << "\n";
    }

    template <typename Resp> void renderTrace(const Resp& resp) const {
        if (wantsJsonOutput()) {
            nlohmann::json j;
            j["from"] = resp.from;
            j["to"] = resp.to;
            j["found"] = resp.found;
            j["snippetRenderMicros"] = resp.snippetRenderMicros;
            j["snippetsRendered"] = resp.snippetsRendered;
            j["path"] = nlohmann::json::array();
            for (const auto& r : resp.path)
                j["path"].push_back({{"relation", r.relation},
                                     {"source", r.sourceLabel},
                                     {"target", r.targetLabel}});
            j["warnings"] = resp.warnings;
            std::cout << j.dump(2) << "\n";
            return;
        }
        if (!resp.found) {
            std::cout << "No path found from '" << resp.from << "' to '" << resp.to << "'\n";
        } else {
            std::cout << "Path from '" << resp.from << "' to '" << resp.to << "' ("
                      << resp.path.size() << " hop(s)):\n";
            for (const auto& r : resp.path)
                std::cout << "  " << r.sourceLabel << " --" << r.relation << "--> " << r.targetLabel
                          << "\n";
        }
        for (const auto& w : resp.warnings)
            std::cout << "warning: " << w << "\n";
    }

    boost::asio::awaitable<Result<void>> executeGraphLookup() {
        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        daemon::GraphSymbolLookupRequest req;
        req.symbol = lookupSymbol_;
        if (!lookupAtFile_.empty()) {
            req.hasFile = true;
            req.file = lookupAtFile_;
        }
        req.includeCode = verbose_;
        auto result = co_await client.call(req);
        if (!result) {
            co_return result.error();
        }
        renderLookup(result.value());
        co_return Result<void>();
    }

    boost::asio::awaitable<Result<void>> executeGraphTrace() {
        if (traceTo_.empty()) {
            co_return Error{ErrorCode::InvalidArgument, "--trace requires --to <symbol>"};
        }
        const auto maxDepth = static_cast<uint64_t>(depth_ > 1 ? depth_ : 6);
        auto leaseRes = acquireGraphClientLease();
        if (!leaseRes) {
            co_return leaseRes.error();
        }
        auto leaseHandle = std::move(leaseRes.value());
        printFallbackNoticeIfNeeded(leaseHandle.plan);
        auto& client = **leaseHandle.lease;

        daemon::GraphTraceRequest req;
        req.from = traceFrom_;
        req.to = traceTo_;
        req.maxDepth = maxDepth;
        auto result = co_await client.call(req);
        if (!result) {
            co_return result.error();
        }
        renderTrace(result.value());
        co_return Result<void>();
    }

    YamsCLI* cli_{nullptr};
    std::filesystem::path invocationCwd_ = invocationCwdForCli();
    std::string hash_;
    std::string name_;
    std::string nodeKey_;
    int64_t nodeId_{-1};
    std::string listNodeType_;
    std::string relationFilter_;
    std::string exploreQuery_;
    std::size_t exploreMaxFiles_{8};
    int depth_{1};
    size_t limit_{100};
    CLI::Option* limitOption_{nullptr};
    size_t offset_{0};
    bool verbose_{false};
    bool jsonOutput_{false};
    std::string outputFormat_{"table"};
    std::string propFilter_;
    bool listTypes_{false};
    bool listRelations_{false};
    std::string searchPattern_;
    bool topologySnapshots_{false};
    bool topologyClusters_{false};
    std::string topologyClusterId_;
    std::string topologySnapshotId_;
    bool scopeToCwd_{false};
    bool globalExplore_{false};
    std::string lookupSymbol_;
    std::string lookupAtFile_;
    std::string traceFrom_;
    std::string traceTo_;
    enum class Mode { Read, Ingest, Remove, Link };
    Mode mode_{Mode::Read};
    std::string ingestFile_;
    std::string removeNs_;
    std::string removeRelation_;
    bool removeDryRun_{false};
    bool removeIncludeForeign_{false};
    bool ingestStrict_{false};
    std::string linkSrc_;
    std::string linkDst_;
    std::string linkRelation_;
    float linkWeight_{1.0f};
    std::string linkNs_;
    std::string linkNote_;
    std::vector<std::string> linkProps_;
};

std::unique_ptr<ICommand> createGraphCommand() {
    return std::make_unique<GraphCommand>();
}

} // namespace yams::cli
