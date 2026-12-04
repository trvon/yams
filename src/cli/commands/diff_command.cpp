// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <yams/api/content_store.h>
#include <yams/cli/command.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/hash_predicates.h>
#include <yams/config/config_helpers.h>
#include <yams/diff/unified_diff.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/tree_differ.h>
#include <yams/metadata/versioning_util.h>

#if defined(YAMS_HAS_STD_FORMAT) && YAMS_HAS_STD_FORMAT
#include <format>
namespace yamsfmt = std;
#else
#include <spdlog/fmt/fmt.h>
namespace yamsfmt = fmt;
#endif

#include <nlohmann/json.hpp>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <optional>
#include <set>
#include <sstream>
#include <unordered_set>
#include <vector>

namespace yams::cli {

using json = nlohmann::json;

class DiffCommand : public ICommand {
public:
    std::string getName() const override { return "diff"; }

    std::string getDescription() const override {
        return "Compare snapshots, document versions, or document hashes";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("diff", getDescription());

        // Positional arguments: snapshot IDs, document name, or document hashes
        cmd->add_option("targetA", targetA_,
                        "Snapshot ID, document name (for version diff), or first document hash")
            ->required();
        cmd->add_option("targetB", targetB_,
                        "Second snapshot ID or document hash (optional for document version diff)");

        // Document version selection options
        cmd->add_option("--from", fromVersion_,
                        "Starting 1-based version number (for document version diff)")
            ->check(CLI::PositiveNumber);
        cmd->add_option("--to", toVersion_,
                        "Ending 1-based version number (for document version diff)")
            ->check(CLI::PositiveNumber);

        // Unified diff context lines
        cmd->add_option("-U,--context", contextLines_,
                        "Number of context lines for unified diff output")
            ->default_val(3);

        // Output format options
        cmd->add_option("--format", format_,
                        "Output format: unified, tree, flat, json (auto by mode when omitted)")
            ->check(CLI::IsMember({"unified", "tree", "flat", "json"}));
        cmd->add_flag("--json", jsonOutput_, "Output diff as JSON");

        // Legacy flag for flat diff (convenience shortcut)
        cmd->add_flag("--flat-diff", flatDiff_,
                      "Use flat diff format (legacy mode, equivalent to --format flat)");

        // Filtering options (snapshot diff)
        cmd->add_option("--include", includePatterns_,
                        "Include only files matching patterns (comma-separated globs, e.g., "
                        "*.cpp,*.h)");
        cmd->add_option("--exclude", excludePatterns_,
                        "Exclude files matching patterns (comma-separated globs, e.g., "
                        "*.log,build/**)");
        cmd->add_option("--type", changeType_,
                        "Filter by change type: added, deleted, modified, renamed")
            ->check(CLI::IsMember({"added", "deleted", "modified", "renamed"}));

        // Display options
        cmd->add_flag("--stats", statsOnly_, "Show only summary statistics");
        cmd->add_flag("--no-renames", noRenames_, "Disable rename detection");
        cmd->add_flag("-v,--verbose", verbose_, "Show detailed information including hashes");

        cmd->callback([this]() {
            if ((jsonOutput_ || format_ == "json") && cli_) {
                cli_->setJsonOutput(true);
            }
            if (cli_) {
                cli_->setPendingCommand(this);
            }
        });
    }

    Result<void> execute() override {
        try {
            // Ensure storage is initialized
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                return Error{ErrorCode::NotInitialized,
                             "YAMS not initialized. Run 'yams init' first."};
            }

            auto metadataRepo = cli_->getMetadataRepository();
            auto contentStore = cli_->getContentStore();

            if (!metadataRepo || !contentStore) {
                return Error{ErrorCode::NotInitialized,
                             "Failed to access metadata repository or content store"};
            }

            const bool jsonMode =
                jsonOutput_ || format_ == "json" || (cli_ && cli_->getJsonOutput());

            // Mode 1: Single positional argument -> document version diff
            if (targetB_.empty()) {
                return executeDocumentVersionDiff(metadataRepo, contentStore, jsonMode);
            }

            if (fromVersion_.has_value() || toVersion_.has_value()) {
                return Error{ErrorCode::InvalidArgument,
                             "--from and --to can only be used with a single document name"};
            }

            // Mode 2: Two positional arguments -> snapshot diff if both match tree_snapshots,
            // otherwise document hash/name unified diff.
            auto snapshotAMeta = getSnapshotMetadata(metadataRepo, targetA_);
            auto snapshotBMeta = getSnapshotMetadata(metadataRepo, targetB_);

            if (snapshotAMeta && snapshotBMeta) {
                if (format_ == "unified") {
                    return Error{ErrorCode::InvalidArgument,
                                 "--format unified is not supported for snapshot diffs"};
                }
                return executeSnapshotDiff(contentStore, *snapshotAMeta, *snapshotBMeta, jsonMode);
            }

            // Try resolving both targets as documents (hashes or names)
            auto docARes = resolveDocumentTarget(metadataRepo, contentStore, targetA_);
            auto docBRes = resolveDocumentTarget(metadataRepo, contentStore, targetB_);

            if (docARes && docBRes) {
                return executeDocumentPairDiff(contentStore, docARes.value(), docBRes.value(),
                                               jsonMode);
            }

            // Preserve clear snapshot error messages when one target was a snapshot
            if (snapshotAMeta && !snapshotBMeta) {
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Snapshot '{}' not found", targetB_)};
            }
            if (!snapshotAMeta && snapshotBMeta) {
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Snapshot '{}' not found", targetA_)};
            }

            if (!docARes) {
                return docARes.error();
            }
            return docBRes.error();

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, std::string(e.what())};
        }
    }

private:
    YamsCLI* cli_ = nullptr;
    std::string targetA_;
    std::string targetB_;
    std::optional<std::int64_t> fromVersion_;
    std::optional<std::int64_t> toVersion_;
    std::size_t contextLines_ = 3;
    std::string format_;
    bool jsonOutput_ = false;
    std::string includePatterns_;
    std::string excludePatterns_;
    std::string changeType_;
    bool statsOnly_ = false;
    bool noRenames_ = false;
    bool verbose_ = false;
    bool flatDiff_ = false;

    struct SnapshotMetadata {
        std::string snapshot_id;
        std::string label;
        std::string collection;
        std::string tree_root_hash;
        int64_t created_at = 0;
    };

    struct ResolvedDocTarget {
        std::string hash;
        std::string name;
        std::int64_t version = 0;
    };

    struct VersionedDoc {
        metadata::DocumentInfo doc;
        std::int64_t explicitVersion = 0;
        std::int64_t effectiveVersion = 0;
    };

    Result<std::vector<VersionedDoc>>
    resolveDocumentVersions(const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
                            const std::string& name) {
        auto historyRes = metadata::collectDocumentVersionHistory(*metadataRepo, name);
        if (!historyRes) {
            return historyRes.error();
        }
        auto entries = std::move(historyRes.value());
        if (entries.empty()) {
            return std::vector<VersionedDoc>{};
        }

        // Enforce single-series resolution: never merge distinct paths sharing a basename
        // (e.g. /a/foo.txt and /b/foo.txt) into one version history.
        std::set<std::string> distinctPaths;
        for (const auto& entry : entries) {
            distinctPaths.insert(entry.document.filePath);
        }
        if (distinctPaths.size() > 1) {
            std::string normalized = name;
            std::replace(normalized.begin(), normalized.end(), '\\', '/');
            while (normalized.size() > 2 && normalized[0] == '.' && normalized[1] == '/') {
                normalized.erase(0, 2);
            }

            std::vector<metadata::DocumentVersionEntry> exactMatches;
            for (const auto& entry : entries) {
                if (entry.document.filePath == normalized) {
                    exactMatches.push_back(entry);
                }
            }
            if (!exactMatches.empty()) {
                entries = std::move(exactMatches);
            } else {
                std::string pathList;
                for (const auto& p : distinctPaths) {
                    if (!pathList.empty()) {
                        pathList += ", ";
                    }
                    pathList += p;
                }
                return Error{ErrorCode::InvalidArgument,
                             yamsfmt::format("Ambiguous document name '{}' matches multiple paths: "
                                             "{}. Specify an exact path.",
                                             name, pathList)};
            }
        }

        std::vector<VersionedDoc> versions;
        versions.reserve(entries.size());
        bool anyExplicitVersion = false;
        for (auto& e : entries) {
            VersionedDoc v;
            v.doc = std::move(e.document);
            v.explicitVersion = e.version;
            if (v.explicitVersion > 0) {
                anyExplicitVersion = true;
            }
            versions.push_back(std::move(v));
        }

        for (std::size_t i = 0; i < versions.size(); ++i) {
            versions[i].effectiveVersion =
                anyExplicitVersion ? versions[i].explicitVersion : static_cast<std::int64_t>(i + 1);
        }

        return versions;
    }

    Result<ResolvedDocTarget>
    resolveDocumentTarget(const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
                          const std::shared_ptr<api::IContentStore>& contentStore,
                          const std::string& target) {
        if (yams::common::looksLikePartialHashArgument(target)) {
            if (target.size() == 64) {
                auto docRes = metadataRepo->getDocumentByHash(target);
                if (docRes && docRes.value().has_value()) {
                    const auto& doc = docRes.value().value();
                    std::int64_t ver = 0;
                    auto verRes = metadataRepo->getMetadata(doc.id, "version");
                    if (verRes && verRes.value().has_value()) {
                        try {
                            ver = verRes.value().value().asInteger();
                        } catch (...) {
                            ver = 0;
                        }
                    }
                    return ResolvedDocTarget{
                        doc.sha256Hash, doc.fileName.empty() ? doc.filePath : doc.fileName, ver};
                }
                // Allow raw CAS lookup even if no metadata row exists
                if (auto exists = contentStore->exists(target); exists && exists.value()) {
                    return ResolvedDocTarget{target, target, 0};
                }
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Document hash '{}' not found", target)};
            }

            auto hashesRes = metadataRepo->findDistinctHashesByPrefix(target, 2);
            if (!hashesRes) {
                return hashesRes.error();
            }
            const auto& hashes = hashesRes.value();
            if (hashes.empty()) {
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Document hash prefix '{}' not found", target)};
            }
            if (hashes.size() > 1) {
                return Error{ErrorCode::InvalidArgument,
                             yamsfmt::format("Ambiguous hash prefix '{}'", target)};
            }

            auto docRes = metadataRepo->getDocumentByHash(hashes.front());
            if (!docRes) {
                return docRes.error();
            }
            if (!docRes.value().has_value()) {
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Document hash prefix '{}' not found", target)};
            }
            const auto& doc = docRes.value().value();
            std::int64_t ver = 0;
            auto verRes = metadataRepo->getMetadata(doc.id, "version");
            if (verRes && verRes.value().has_value()) {
                try {
                    ver = verRes.value().value().asInteger();
                } catch (...) {
                    ver = 0;
                }
            }
            return ResolvedDocTarget{doc.sha256Hash,
                                     doc.fileName.empty() ? doc.filePath : doc.fileName, ver};
        }

        // Resolve by document name (latest version)
        auto versionsRes = resolveDocumentVersions(metadataRepo, target);
        if (!versionsRes) {
            return versionsRes.error();
        }
        if (versionsRes.value().empty()) {
            return Error{ErrorCode::NotFound, yamsfmt::format("Document '{}' not found", target)};
        }
        const auto& latest = versionsRes.value().back();
        return ResolvedDocTarget{latest.doc.sha256Hash,
                                 latest.doc.fileName.empty() ? latest.doc.filePath
                                                             : latest.doc.fileName,
                                 latest.effectiveVersion};
    }

    Result<std::string> loadDocumentContent(const std::shared_ptr<api::IContentStore>& contentStore,
                                            const std::string& hash) {
        auto bytesRes = contentStore->retrieveBytes(hash);
        if (!bytesRes) {
            return Error{ErrorCode::NotFound,
                         yamsfmt::format("Failed to retrieve content for '{}': {}", hash,
                                         bytesRes.error().message)};
        }
        const auto& bytes = bytesRes.value();
        std::string content;
        content.resize(bytes.size());
        if (!bytes.empty()) {
            std::memcpy(content.data(), bytes.data(), bytes.size());
        }
        return content;
    }

    Result<void>
    executeDocumentVersionDiff(const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
                               const std::shared_ptr<api::IContentStore>& contentStore,
                               bool jsonMode) {
        auto versionsRes = resolveDocumentVersions(metadataRepo, targetA_);
        if (!versionsRes) {
            return versionsRes.error();
        }
        const auto& versions = versionsRes.value();
        if (versions.empty()) {
            return Error{ErrorCode::NotFound, yamsfmt::format("Document '{}' not found", targetA_)};
        }

        const bool anyExplicitVersion =
            std::any_of(versions.begin(), versions.end(),
                        [](const VersionedDoc& v) { return v.explicitVersion > 0; });

        auto findVersionIdx = [&](std::int64_t requested) -> std::optional<std::size_t> {
            if (requested < 1) {
                return std::nullopt;
            }
            if (anyExplicitVersion) {
                for (std::size_t i = 0; i < versions.size(); ++i) {
                    if (versions[i].explicitVersion == requested) {
                        return i;
                    }
                }
                return std::nullopt;
            }
            const auto ordinalIdx = static_cast<std::size_t>(requested - 1);
            if (ordinalIdx < versions.size()) {
                return ordinalIdx;
            }
            return std::nullopt;
        };

        auto formatAvailableVersions = [&]() -> std::string {
            std::string avail;
            for (const auto& v : versions) {
                if (v.effectiveVersion <= 0) {
                    continue;
                }
                if (!avail.empty()) {
                    avail += ", ";
                }
                avail += std::to_string(v.effectiveVersion);
            }
            return avail;
        };

        std::size_t fromIdx = 0;
        std::size_t toIdx = 0;

        if (!fromVersion_.has_value() && !toVersion_.has_value()) {
            if (versions.size() < 2) {
                return Error{
                    ErrorCode::InvalidArgument,
                    yamsfmt::format("Document '{}' has only {} version(s); at least 2 versions "
                                    "are required to diff",
                                    targetA_, versions.size())};
            }
            fromIdx = versions.size() - 2;
            toIdx = versions.size() - 1;
        } else {
            if (toVersion_.has_value()) {
                auto found = findVersionIdx(*toVersion_);
                if (!found) {
                    return Error{ErrorCode::NotFound,
                                 yamsfmt::format("Version {} not found for document '{}'; "
                                                 "available versions: {}",
                                                 *toVersion_, targetA_, formatAvailableVersions())};
                }
                toIdx = *found;
            } else {
                toIdx = versions.size() - 1;
            }

            if (fromVersion_.has_value()) {
                auto found = findVersionIdx(*fromVersion_);
                if (!found) {
                    return Error{ErrorCode::NotFound,
                                 yamsfmt::format("Version {} not found for document '{}'; "
                                                 "available versions: {}",
                                                 *fromVersion_, targetA_,
                                                 formatAvailableVersions())};
                }
                fromIdx = *found;
            } else {
                if (toIdx == 0) {
                    return Error{
                        ErrorCode::InvalidArgument,
                        yamsfmt::format("No previous version before version {} for document '{}'",
                                        versions[toIdx].effectiveVersion, targetA_)};
                }
                fromIdx = toIdx - 1;
            }
        }

        const auto& fromEntry = versions[fromIdx];
        const auto& toEntry = versions[toIdx];

        ResolvedDocTarget fromTarget{fromEntry.doc.sha256Hash,
                                     fromEntry.doc.fileName.empty() ? fromEntry.doc.filePath
                                                                    : fromEntry.doc.fileName,
                                     fromEntry.effectiveVersion};
        ResolvedDocTarget toTarget{toEntry.doc.sha256Hash,
                                   toEntry.doc.fileName.empty() ? toEntry.doc.filePath
                                                                : toEntry.doc.fileName,
                                   toEntry.effectiveVersion};

        return executeDocumentPairDiff(contentStore, fromTarget, toTarget, jsonMode);
    }

    Result<void> executeDocumentPairDiff(const std::shared_ptr<api::IContentStore>& contentStore,
                                         const ResolvedDocTarget& fromTarget,
                                         const ResolvedDocTarget& toTarget, bool jsonMode) {
        auto contentARes = loadDocumentContent(contentStore, fromTarget.hash);
        if (!contentARes) {
            return contentARes.error();
        }
        auto contentBRes = loadDocumentContent(contentStore, toTarget.hash);
        if (!contentBRes) {
            return contentBRes.error();
        }

        auto makeLabel = [](const ResolvedDocTarget& t, const char* prefix) {
            std::string base = t.name.empty() ? t.hash.substr(0, 12) : t.name;
            if (t.version > 0) {
                return yamsfmt::format("{}/{}@v{}", prefix, base, t.version);
            }
            return yamsfmt::format("{}/{}", prefix, base);
        };

        yams::diff::UnifiedDiffOptions opts;
        opts.contextLines = contextLines_;
        opts.labelA = makeLabel(fromTarget, "a");
        opts.labelB = makeLabel(toTarget, "b");

        auto diffRes =
            yams::diff::computeUnifiedDiff(contentARes.value(), contentBRes.value(), opts);

        if (jsonMode) {
            outputDocumentDiffJson(fromTarget, toTarget, diffRes);
        } else if (statsOnly_) {
            outputDocumentDiffStats(fromTarget, toTarget, diffRes);
        } else {
            if (!diffRes.unifiedText.empty()) {
                std::cout << diffRes.unifiedText;
            } else if (verbose_ && diffRes.identical) {
                std::cout << "Documents are identical\n";
            }
        }

        return Result<void>();
    }

    void outputDocumentDiffJson(const ResolvedDocTarget& fromTarget,
                                const ResolvedDocTarget& toTarget,
                                const yams::diff::UnifiedDiffResult& diffRes) {
        json hunksArr = json::array();
        for (const auto& hunk : diffRes.hunks) {
            json linesArr = json::array();
            for (const auto& line : hunk.lines) {
                const char* kindStr = "context";
                if (line.kind == yams::diff::DiffLine::Kind::Added) {
                    kindStr = "added";
                } else if (line.kind == yams::diff::DiffLine::Kind::Removed) {
                    kindStr = "removed";
                }
                linesArr.push_back(json{{"kind", kindStr},
                                        {"text", line.text},
                                        {"old_line", line.oldLine},
                                        {"new_line", line.newLine}});
            }
            hunksArr.push_back(json{{"old_start", hunk.oldStart},
                                    {"old_count", hunk.oldCount},
                                    {"new_start", hunk.newStart},
                                    {"new_count", hunk.newCount},
                                    {"lines", std::move(linesArr)}});
        }

        json out = {
            {"mode", "document"},
            {"from",
             {{"hash", fromTarget.hash},
              {"name", fromTarget.name},
              {"version", fromTarget.version}}},
            {"to",
             {{"hash", toTarget.hash}, {"name", toTarget.name}, {"version", toTarget.version}}},
            {"identical", diffRes.identical},
            {"binary", diffRes.binary},
            {"truncated", diffRes.truncated},
            {"additions", diffRes.additions},
            {"deletions", diffRes.deletions},
            {"hunks", std::move(hunksArr)},
            {"unified", diffRes.unifiedText}};

        std::cout << out.dump(2, ' ', false, json::error_handler_t::replace) << '\n';
    }

    void outputDocumentDiffStats(const ResolvedDocTarget& fromTarget,
                                 const ResolvedDocTarget& toTarget,
                                 const yams::diff::UnifiedDiffResult& diffRes) {
        std::string labelA =
            fromTarget.name.empty() ? fromTarget.hash.substr(0, 12) : fromTarget.name;
        std::string labelB = toTarget.name.empty() ? toTarget.hash.substr(0, 12) : toTarget.name;
        if (fromTarget.version > 0) {
            labelA += "@v" + std::to_string(fromTarget.version);
        }
        if (toTarget.version > 0) {
            labelB += "@v" + std::to_string(toTarget.version);
        }

        std::cout << yamsfmt::format("Document Comparison: {} → {}\n", labelA, labelB);
        if (diffRes.binary) {
            std::cout << (diffRes.identical ? "  Binary files are identical\n"
                                            : "  Binary files differ\n");
            return;
        }
        if (diffRes.identical) {
            std::cout << "  Identical (0 changes)\n";
            return;
        }
        std::cout << yamsfmt::format("  Lines added:   +{}\n", diffRes.additions);
        std::cout << yamsfmt::format("  Lines removed: -{}\n", diffRes.deletions);
        std::cout << yamsfmt::format("  Hunks:         {}\n", diffRes.hunks.size());
        if (diffRes.truncated) {
            std::cout << "  Note: diff was truncated due to size/edit-distance limit\n";
        }
    }

    Result<void> executeSnapshotDiff(const std::shared_ptr<api::IContentStore>& contentStore,
                                     const SnapshotMetadata& snapshotAMeta,
                                     const SnapshotMetadata& snapshotBMeta, bool jsonMode) {
        // Load tree roots from metadata
        auto treeRootA = snapshotAMeta.tree_root_hash;
        auto treeRootB = snapshotBMeta.tree_root_hash;

        if (treeRootA.empty() || treeRootB.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "One or both snapshots are missing tree metadata. Trees may not have been "
                         "built during snapshot creation. Consider re-creating snapshots with "
                         "'yams add --snapshot-id'."};
        }

        // Load tree nodes from storage
        auto treeA = loadTree(contentStore, treeRootA);
        if (!treeA) {
            return Error{ErrorCode::NotFound,
                         yamsfmt::format("Failed to load tree for snapshot '{}': {}", targetA_,
                                         treeA.error().message)};
        }

        auto treeB = loadTree(contentStore, treeRootB);
        if (!treeB) {
            return Error{ErrorCode::NotFound,
                         yamsfmt::format("Failed to load tree for snapshot '{}': {}", targetB_,
                                         treeB.error().message)};
        }

        // Configure diff options
        metadata::DiffOptions options;
        options.detectRenames = !noRenames_;
        options.excludePatterns = parsePatterns(excludePatterns_);

        // Compute diff
        metadata::TreeDiffer differ;
        auto diffResult = differ.computeDiff(*treeA.value(), *treeB.value(), options);

        if (!diffResult) {
            return Error{ErrorCode::Unknown,
                         yamsfmt::format("Failed to compute diff: {}", diffResult.error().message)};
        }

        // Apply include patterns if specified
        auto filteredChanges = applyIncludeFilter(diffResult.value().changes, includePatterns_);

        // Apply change type filter if specified
        if (!changeType_.empty()) {
            filteredChanges = applyTypeFilter(filteredChanges, changeType_);
        }

        std::string effectiveFormat = format_.empty() ? "tree" : format_;
        if (flatDiff_) {
            effectiveFormat = "flat";
        }

        // Output results
        if (jsonMode || effectiveFormat == "json") {
            outputJson(filteredChanges, snapshotAMeta, snapshotBMeta);
        } else if (statsOnly_) {
            outputStats(filteredChanges, targetA_, targetB_);
        } else if (effectiveFormat == "flat") {
            outputFlat(filteredChanges, targetA_, targetB_);
        } else {
            // Default: tree format
            outputTree(filteredChanges, targetA_, targetB_);
        }

        return Result<void>();
    }

    std::optional<SnapshotMetadata>
    getSnapshotMetadata([[maybe_unused]] std::shared_ptr<metadata::MetadataRepository> repo,
                        const std::string& snapshotId) {
        // Query metadata repository for snapshot by opening the database directly
        try {
            auto dbPath = cli_->getDataPath() / "yams.db";
            sqlite3* db = nullptr;

            if (sqlite3_open(dbPath.string().c_str(), &db) != SQLITE_OK || !db) {
                spdlog::error("Failed to open database: {}", db ? sqlite3_errmsg(db) : "null db");
                if (db)
                    sqlite3_close(db);
                return std::nullopt;
            }

            sqlite3_stmt* stmt = nullptr;

            const char* sql = "SELECT snapshot_id, snapshot_label, tree_root_hash, created_at "
                              "FROM tree_snapshots WHERE snapshot_id = ?";

            if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) != SQLITE_OK) {
                spdlog::error("Failed to prepare snapshot query: {}", sqlite3_errmsg(db));
                sqlite3_close(db);
                return std::nullopt;
            }

            sqlite3_bind_text(stmt, 1, snapshotId.c_str(), -1, SQLITE_TRANSIENT);

            SnapshotMetadata meta;
            if (sqlite3_step(stmt) == SQLITE_ROW) {
                meta.snapshot_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
                if (sqlite3_column_type(stmt, 1) != SQLITE_NULL) {
                    meta.label = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
                }
                // No collection column in tree_snapshots schema
                if (sqlite3_column_type(stmt, 2) != SQLITE_NULL) {
                    meta.tree_root_hash =
                        reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
                }
                meta.created_at = sqlite3_column_int64(stmt, 3);

                sqlite3_finalize(stmt);
                sqlite3_close(db);
                return meta;
            }

            sqlite3_finalize(stmt);
            sqlite3_close(db);
            return std::nullopt;

        } catch (const std::exception& e) {
            spdlog::error("Exception querying snapshot metadata: {}", e.what());
            return std::nullopt;
        }
    }

    Result<std::shared_ptr<metadata::TreeNode>>
    loadTree(std::shared_ptr<api::IContentStore> contentStore, const std::string& hexHash) {
        try {
            // Retrieve serialized tree from content store using retrieveBytes
            auto serializedResult = contentStore->retrieveBytes(hexHash);

            if (!serializedResult) {
                return Error{ErrorCode::NotFound,
                             yamsfmt::format("Tree object not found in storage: {}", hexHash)};
            }

            // Convert std::byte vector to uint8_t vector
            auto serializedData = serializedResult.value();
            std::vector<uint8_t> data;
            data.reserve(serializedData.size());
            for (auto b : serializedData) {
                data.push_back(static_cast<uint8_t>(b));
            }

            // Deserialize tree node
            auto node = metadata::TreeNode::deserialize(data);
            if (!node) {
                return Error{ErrorCode::Unknown, yamsfmt::format("Failed to deserialize tree: {}",
                                                                 node.error().message)};
            }

            // Return as shared_ptr
            return std::make_shared<metadata::TreeNode>(std::move(node.value()));

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown,
                         yamsfmt::format("Exception loading tree: {}", e.what())};
        }
    }

    std::vector<std::string> parsePatterns(const std::string& patterns) {
        if (patterns.empty())
            return {};

        std::vector<std::string> result;
        std::istringstream ss(patterns);
        std::string pattern;

        while (std::getline(ss, pattern, ',')) {
            yams::config::trim(pattern);
            if (!pattern.empty()) {
                result.push_back(pattern);
            }
        }

        return result;
    }

    std::vector<metadata::TreeChange>
    applyIncludeFilter(const std::vector<metadata::TreeChange>& changes,
                       const std::string& includePatterns) {
        if (includePatterns.empty())
            return changes;

        auto patterns = parsePatterns(includePatterns);
        std::vector<metadata::TreeChange> filtered;

        for (const auto& change : changes) {
            bool matches = false;
            // Check against the appropriate path based on change type
            const std::string& pathToCheck =
                (change.type == metadata::ChangeType::Deleted) ? change.oldPath : change.newPath;

            for (const auto& pattern : patterns) {
                if (matchesPattern(pathToCheck, pattern)) {
                    matches = true;
                    break;
                }
            }
            if (matches) {
                filtered.push_back(change);
            }
        }

        return filtered;
    }

    std::vector<metadata::TreeChange>
    applyTypeFilter(const std::vector<metadata::TreeChange>& changes, const std::string& typeName) {
        metadata::ChangeType targetType;

        if (typeName == "added") {
            targetType = metadata::ChangeType::Added;
        } else if (typeName == "deleted") {
            targetType = metadata::ChangeType::Deleted;
        } else if (typeName == "modified") {
            targetType = metadata::ChangeType::Modified;
        } else if (typeName == "renamed") {
            targetType = metadata::ChangeType::Renamed;
        } else {
            return changes; // Invalid type, return all
        }

        std::vector<metadata::TreeChange> filtered;
        for (const auto& change : changes) {
            if (change.type == targetType) {
                filtered.push_back(change);
            }
        }

        return filtered;
    }

    bool matchesPattern(const std::string& path, const std::string& pattern) {
        // Simple glob matching: support * and ?
        size_t pi = 0, si = 0;
        size_t starIdx = std::string::npos, matchIdx = 0;

        while (si < path.size()) {
            if (pi < pattern.size() && (pattern[pi] == '?' || pattern[pi] == path[si])) {
                ++pi;
                ++si;
            } else if (pi < pattern.size() && pattern[pi] == '*') {
                starIdx = pi;
                matchIdx = si;
                ++pi;
            } else if (starIdx != std::string::npos) {
                pi = starIdx + 1;
                ++matchIdx;
                si = matchIdx;
            } else {
                return false;
            }
        }

        while (pi < pattern.size() && pattern[pi] == '*') {
            ++pi;
        }

        return pi == pattern.size();
    }

    void outputTree(const std::vector<metadata::TreeChange>& changes, const std::string& snapA,
                    const std::string& snapB) {
        std::cout << yamsfmt::format("Comparing {} → {}\n\n", snapA, snapB);

        // Group by change type
        std::vector<metadata::TreeChange> added, deleted, modified, renamed;

        for (const auto& change : changes) {
            switch (change.type) {
                case metadata::ChangeType::Added:
                    added.push_back(change);
                    break;
                case metadata::ChangeType::Deleted:
                    deleted.push_back(change);
                    break;
                case metadata::ChangeType::Modified:
                    modified.push_back(change);
                    break;
                case metadata::ChangeType::Renamed:
                case metadata::ChangeType::Moved:
                    renamed.push_back(change);
                    break;
            }
        }

        // Output each group
        if (!added.empty()) {
            std::cout << yamsfmt::format("Added ({} files):\n", added.size());
            for (const auto& ch : added) {
                std::cout << "  + " << ch.newPath;
                if (verbose_ && !ch.newHash.empty()) {
                    std::cout << "  (hash: " << ch.newHash << ")";
                }
                std::cout << "\n";
            }
            std::cout << "\n";
        }

        if (!deleted.empty()) {
            std::cout << yamsfmt::format("Deleted ({} files):\n", deleted.size());
            for (const auto& ch : deleted) {
                std::cout << "  - " << ch.oldPath;
                if (verbose_ && !ch.oldHash.empty()) {
                    std::cout << "  (hash: " << ch.oldHash << ")";
                }
                std::cout << "\n";
            }
            std::cout << "\n";
        }

        if (!modified.empty()) {
            std::cout << yamsfmt::format("Modified ({} files):\n", modified.size());
            for (const auto& ch : modified) {
                std::cout << "  ~ " << ch.newPath;
                if (verbose_) {
                    std::cout << yamsfmt::format("  ({} → {})", ch.oldHash.substr(0, 8),
                                                 ch.newHash.substr(0, 8));
                }
                std::cout << "\n";
            }
            std::cout << "\n";
        }

        if (!renamed.empty()) {
            std::cout << yamsfmt::format("Renamed ({} files):\n", renamed.size());
            for (const auto& ch : renamed) {
                std::cout << "  → " << ch.oldPath << " → " << ch.newPath;
                if (verbose_ && !ch.newHash.empty()) {
                    std::cout << "  (hash: " << ch.newHash << ")";
                }
                std::cout << "\n";
            }
            std::cout << "\n";
        }

        // Summary
        std::cout << "Summary:\n";
        std::cout << yamsfmt::format("  +{} files added\n", added.size());
        std::cout << yamsfmt::format("  -{} files deleted\n", deleted.size());
        std::cout << yamsfmt::format("  ~{} files modified\n", modified.size());
        std::cout << yamsfmt::format("  →{} files renamed\n", renamed.size());
        std::cout << yamsfmt::format("  Total: {} changes\n", changes.size());
    }

    void outputFlat(const std::vector<metadata::TreeChange>& changes, const std::string& snapA,
                    const std::string& snapB) {
        std::cout << yamsfmt::format("Diff: {} → {}\n\n", snapA, snapB);

        for (const auto& change : changes) {
            std::string typeStr;
            std::string displayPath;

            switch (change.type) {
                case metadata::ChangeType::Added:
                    typeStr = "A";
                    displayPath = change.newPath;
                    break;
                case metadata::ChangeType::Deleted:
                    typeStr = "D";
                    displayPath = change.oldPath;
                    break;
                case metadata::ChangeType::Modified:
                    typeStr = "M";
                    displayPath = change.newPath;
                    break;
                case metadata::ChangeType::Renamed:
                case metadata::ChangeType::Moved:
                    typeStr = "R";
                    displayPath = change.newPath;
                    break;
            }

            std::cout << typeStr << " " << displayPath;

            if (change.type == metadata::ChangeType::Renamed ||
                change.type == metadata::ChangeType::Moved) {
                std::cout << " (from " << change.oldPath << ")";
            }

            if (verbose_) {
                if (!change.oldHash.empty()) {
                    std::cout << " [old: " << change.oldHash.substr(0, 8) << "]";
                }
                if (!change.newHash.empty()) {
                    std::cout << " [new: " << change.newHash.substr(0, 8) << "]";
                }
            }

            std::cout << "\n";
        }

        std::cout << yamsfmt::format("\nTotal changes: {}\n", changes.size());
    }

    void outputStats(const std::vector<metadata::TreeChange>& changes, const std::string& snapA,
                     const std::string& snapB) {
        size_t added = 0, deleted = 0, modified = 0, renamed = 0;

        for (const auto& change : changes) {
            switch (change.type) {
                case metadata::ChangeType::Added:
                    ++added;
                    break;
                case metadata::ChangeType::Deleted:
                    ++deleted;
                    break;
                case metadata::ChangeType::Modified:
                    ++modified;
                    break;
                case metadata::ChangeType::Renamed:
                case metadata::ChangeType::Moved:
                    ++renamed;
                    break;
            }
        }

        std::cout << yamsfmt::format("Snapshot Comparison: {} → {}\n", snapA, snapB);
        std::cout << yamsfmt::format("  Files added:    {}\n", added);
        std::cout << yamsfmt::format("  Files deleted:  {}\n", deleted);
        std::cout << yamsfmt::format("  Files modified: {}\n", modified);
        std::cout << yamsfmt::format("  Files renamed:  {}\n", renamed);
        std::cout << yamsfmt::format("  Total changes:  {}\n", changes.size());
    }

    void outputJson(const std::vector<metadata::TreeChange>& changes, const SnapshotMetadata& snapA,
                    const SnapshotMetadata& snapB) {
        json output;
        output["snapshotA"] = {{"id", snapA.snapshot_id},
                               {"label", snapA.label},
                               {"collection", snapA.collection},
                               {"tree_root", snapA.tree_root_hash}};

        output["snapshotB"] = {{"id", snapB.snapshot_id},
                               {"label", snapB.label},
                               {"collection", snapB.collection},
                               {"tree_root", snapB.tree_root_hash}};

        json changesArray = json::array();
        for (const auto& change : changes) {
            json changeObj;
            switch (change.type) {
                case metadata::ChangeType::Added:
                    changeObj["type"] = "added";
                    break;
                case metadata::ChangeType::Deleted:
                    changeObj["type"] = "deleted";
                    break;
                case metadata::ChangeType::Modified:
                    changeObj["type"] = "modified";
                    break;
                case metadata::ChangeType::Renamed:
                    changeObj["type"] = "renamed";
                    break;
                case metadata::ChangeType::Moved:
                    changeObj["type"] = "moved";
                    break;
            }

            changeObj["path"] = change.newPath.empty() ? change.oldPath : change.newPath;

            if (!change.oldPath.empty() && change.oldPath != change.newPath) {
                changeObj["oldPath"] = change.oldPath;
            }
            if (!change.oldHash.empty()) {
                changeObj["oldHash"] = change.oldHash;
            }
            if (!change.newHash.empty()) {
                changeObj["newHash"] = change.newHash;
            }

            changesArray.push_back(changeObj);
        }

        output["changes"] = changesArray;

        // Statistics
        size_t added = 0, deleted = 0, modified = 0, renamed = 0;
        for (const auto& change : changes) {
            switch (change.type) {
                case metadata::ChangeType::Added:
                    ++added;
                    break;
                case metadata::ChangeType::Deleted:
                    ++deleted;
                    break;
                case metadata::ChangeType::Modified:
                    ++modified;
                    break;
                case metadata::ChangeType::Renamed:
                case metadata::ChangeType::Moved:
                    ++renamed;
                    break;
            }
        }

        output["summary"] = {{"added", added},
                             {"deleted", deleted},
                             {"modified", modified},
                             {"renamed", renamed},
                             {"total", changes.size()}};

        std::cout << output.dump(2) << std::endl;
    }
};

// Factory function
std::unique_ptr<ICommand> createDiffCommand() {
    return std::make_unique<DiffCommand>();
}

} // namespace yams::cli
