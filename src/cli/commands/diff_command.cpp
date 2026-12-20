// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <spdlog/spdlog.h>
#include <yams/api/content_store.h>
#include <yams/cli/command.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/hash_predicates.h>
#include <yams/config/config_helpers.h>
#include <yams/detection/file_type_detector.h>
#include <yams/diff/unified_diff.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/tree_differ.h>
#include <yams/metadata/versioning_util.h>

#include <spdlog/fmt/fmt.h>

#include <nlohmann/json.hpp>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <optional>
#include <set>
#include <span>
#include <sstream>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace yams::cli {

using json = nlohmann::json;

Result<yams::diff::UnifiedDiffResult>
diffDocumentPairFromStore(api::IContentStore& contentStore, const std::string& hashA,
                          std::string_view mimeTypeA, const std::string& hashB,
                          std::string_view mimeTypeB, const yams::diff::UnifiedDiffOptions& opts) {
    constexpr std::size_t kBinaryProbeBytes = 8192;

    auto asStringView = [](const std::vector<std::byte>& bytes) noexcept -> std::string_view {
        if (bytes.empty()) {
            return {};
        }
        return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
    };

    // Same-hash short-circuit: identical content hashes never require loading full blobs.
    // When MIME metadata is available, classify with zero I/O; for raw CAS hashes without MIME
    // metadata, probe only the 8 KiB prefix so identical binaries are still classified accurately.
    if (!hashA.empty() && hashA == hashB) {
        yams::diff::UnifiedDiffResult result;
        result.identical = true;
        const std::string_view mime = !mimeTypeA.empty() ? mimeTypeA : mimeTypeB;
        if (!mime.empty()) {
            result.binary =
                detection::FileTypeDetector::instance().isBinaryMimeType(std::string(mime));
        } else {
            auto prefixRes = contentStore.retrieveBytesPrefix(hashA, kBinaryProbeBytes);
            if (!prefixRes) {
                return Error{ErrorCode::NotFound,
                             fmt::format("Failed to retrieve content for '{}': {}", hashA,
                                         prefixRes.error().message)};
            }
            result.binary = yams::diff::isBinaryContent(asStringView(prefixRes.value()));
        }
        return result;
    }

    // Probe 8 KiB prefix on each side first so binary files short-circuit without loading full
    // blobs from CAS.
    auto prefixARes = contentStore.retrieveBytesPrefix(hashA, kBinaryProbeBytes);
    if (!prefixARes) {
        return Error{ErrorCode::NotFound, fmt::format("Failed to retrieve content for '{}': {}",
                                                      hashA, prefixARes.error().message)};
    }
    auto prefixBRes = contentStore.retrieveBytesPrefix(hashB, kBinaryProbeBytes);
    if (!prefixBRes) {
        return Error{ErrorCode::NotFound, fmt::format("Failed to retrieve content for '{}': {}",
                                                      hashB, prefixBRes.error().message)};
    }

    const auto& prefixA = prefixARes.value();
    const auto& prefixB = prefixBRes.value();
    if (yams::diff::isBinaryContent(asStringView(prefixA)) ||
        yams::diff::isBinaryContent(asStringView(prefixB))) {
        yams::diff::UnifiedDiffResult result;
        result.binary = true;
        if (!hashA.empty() && !hashB.empty()) {
            result.identical = false;
        } else {
            result.identical = (prefixA.size() < kBinaryProbeBytes &&
                                prefixB.size() < kBinaryProbeBytes && prefixA == prefixB);
        }
        if (!result.identical) {
            result.unifiedText =
                "Binary files " + opts.labelA + " and " + opts.labelB + " differ\n";
        }
        return result;
    }

    // Reuse the 8 KiB prefix buffer directly for files smaller than the probe window; for larger
    // text files load full bytes and pass a zero-copy string_view directly to computeUnifiedDiff.
    std::vector<std::byte> fullA;
    std::string_view viewA = asStringView(prefixA);
    if (prefixA.size() >= kBinaryProbeBytes) {
        auto bytesARes = contentStore.retrieveBytes(hashA);
        if (!bytesARes) {
            return Error{ErrorCode::NotFound, fmt::format("Failed to retrieve content for '{}': {}",
                                                          hashA, bytesARes.error().message)};
        }
        fullA = std::move(bytesARes.value());
        viewA = asStringView(fullA);
    }

    std::vector<std::byte> fullB;
    std::string_view viewB = asStringView(prefixB);
    if (prefixB.size() >= kBinaryProbeBytes) {
        auto bytesBRes = contentStore.retrieveBytes(hashB);
        if (!bytesBRes) {
            return Error{ErrorCode::NotFound, fmt::format("Failed to retrieve content for '{}': {}",
                                                          hashB, bytesBRes.error().message)};
        }
        fullB = std::move(bytesBRes.value());
        viewB = asStringView(fullB);
    }

    return yams::diff::computeUnifiedDiff(viewA, viewB, opts);
}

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
                return Error{ErrorCode::NotFound, fmt::format("Snapshot '{}' not found", targetB_)};
            }
            if (!snapshotAMeta && snapshotBMeta) {
                return Error{ErrorCode::NotFound, fmt::format("Snapshot '{}' not found", targetA_)};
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
        std::string mimeType;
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
                             fmt::format("Ambiguous document name '{}' matches multiple paths: "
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
                    return ResolvedDocTarget{doc.sha256Hash,
                                             doc.fileName.empty() ? doc.filePath : doc.fileName,
                                             ver, doc.mimeType};
                }
                // Allow raw CAS lookup even if no metadata row exists
                if (auto exists = contentStore->exists(target); exists && exists.value()) {
                    return ResolvedDocTarget{target, target, 0, {}};
                }
                return Error{ErrorCode::NotFound,
                             fmt::format("Document hash '{}' not found", target)};
            }

            auto hashesRes = metadataRepo->findDistinctHashesByPrefix(target, 2);
            if (!hashesRes) {
                return hashesRes.error();
            }
            const auto& hashes = hashesRes.value();
            if (hashes.empty()) {
                return Error{ErrorCode::NotFound,
                             fmt::format("Document hash prefix '{}' not found", target)};
            }
            if (hashes.size() > 1) {
                return Error{ErrorCode::InvalidArgument,
                             fmt::format("Ambiguous hash prefix '{}'", target)};
            }

            auto docRes = metadataRepo->getDocumentByHash(hashes.front());
            if (!docRes) {
                return docRes.error();
            }
            if (!docRes.value().has_value()) {
                return Error{ErrorCode::NotFound,
                             fmt::format("Document hash prefix '{}' not found", target)};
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
                                     doc.fileName.empty() ? doc.filePath : doc.fileName, ver,
                                     doc.mimeType};
        }

        // Resolve by document name (latest version)
        auto versionsRes = resolveDocumentVersions(metadataRepo, target);
        if (!versionsRes) {
            return versionsRes.error();
        }
        if (versionsRes.value().empty()) {
            return Error{ErrorCode::NotFound, fmt::format("Document '{}' not found", target)};
        }
        const auto& latest = versionsRes.value().back();
        return ResolvedDocTarget{latest.doc.sha256Hash,
                                 latest.doc.fileName.empty() ? latest.doc.filePath
                                                             : latest.doc.fileName,
                                 latest.effectiveVersion, latest.doc.mimeType};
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
            return Error{ErrorCode::NotFound, fmt::format("Document '{}' not found", targetA_)};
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
                    fmt::format("Document '{}' has only {} version(s); at least 2 versions "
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
                                 fmt::format("Version {} not found for document '{}'; "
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
                                 fmt::format("Version {} not found for document '{}'; "
                                             "available versions: {}",
                                             *fromVersion_, targetA_, formatAvailableVersions())};
                }
                fromIdx = *found;
            } else {
                if (toIdx == 0) {
                    return Error{
                        ErrorCode::InvalidArgument,
                        fmt::format("No previous version before version {} for document '{}'",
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
                                     fromEntry.effectiveVersion, fromEntry.doc.mimeType};
        ResolvedDocTarget toTarget{toEntry.doc.sha256Hash,
                                   toEntry.doc.fileName.empty() ? toEntry.doc.filePath
                                                                : toEntry.doc.fileName,
                                   toEntry.effectiveVersion, toEntry.doc.mimeType};

        return executeDocumentPairDiff(contentStore, fromTarget, toTarget, jsonMode);
    }

    Result<void> executeDocumentPairDiff(const std::shared_ptr<api::IContentStore>& contentStore,
                                         const ResolvedDocTarget& fromTarget,
                                         const ResolvedDocTarget& toTarget, bool jsonMode) {
        auto makeLabel = [](const ResolvedDocTarget& t, const char* prefix) {
            std::string base = t.name.empty() ? t.hash.substr(0, 12) : t.name;
            if (t.version > 0) {
                return fmt::format("{}/{}@v{}", prefix, base, t.version);
            }
            return fmt::format("{}/{}", prefix, base);
        };

        yams::diff::UnifiedDiffOptions opts;
        opts.contextLines = contextLines_;
        opts.labelA = makeLabel(fromTarget, "a");
        opts.labelB = makeLabel(toTarget, "b");

        auto diffRes =
            diffDocumentPairFromStore(*contentStore, fromTarget.hash, fromTarget.mimeType,
                                      toTarget.hash, toTarget.mimeType, opts);
        if (!diffRes) {
            return diffRes.error();
        }

        const auto& result = diffRes.value();
        if (jsonMode) {
            outputDocumentDiffJson(fromTarget, toTarget, result);
        } else if (statsOnly_) {
            outputDocumentDiffStats(fromTarget, toTarget, result);
        } else {
            if (!result.unifiedText.empty()) {
                std::cout << result.unifiedText;
            } else if (verbose_ && result.identical) {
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

        std::cout << fmt::format("Document Comparison: {} → {}\n", labelA, labelB);
        if (diffRes.binary) {
            std::cout << (diffRes.identical ? "  Binary files are identical\n"
                                            : "  Binary files differ\n");
            return;
        }
        if (diffRes.identical) {
            std::cout << "  Identical (0 changes)\n";
            return;
        }
        std::cout << fmt::format("  Lines added:   +{}\n", diffRes.additions);
        std::cout << fmt::format("  Lines removed: -{}\n", diffRes.deletions);
        std::cout << fmt::format("  Hunks:         {}\n", diffRes.hunks.size());
        if (diffRes.truncated) {
            std::cout << "  Note: diff was truncated due to size/edit-distance limit\n";
        }
    }

    void emitSnapshotDiffOutput(const std::vector<metadata::TreeChange>& changes,
                                const SnapshotMetadata& snapshotAMeta,
                                const SnapshotMetadata& snapshotBMeta, bool jsonMode) {
        std::string effectiveFormat = format_.empty() ? "tree" : format_;
        if (flatDiff_) {
            effectiveFormat = "flat";
        }

        if (jsonMode || effectiveFormat == "json") {
            outputJson(changes, snapshotAMeta, snapshotBMeta);
        } else if (statsOnly_) {
            outputStats(changes, targetA_, targetB_);
        } else if (effectiveFormat == "flat") {
            outputFlat(changes, targetA_, targetB_);
        } else {
            outputTree(changes, targetA_, targetB_);
        }
    }

    Result<void> executeSnapshotDiff(const std::shared_ptr<api::IContentStore>& contentStore,
                                     const SnapshotMetadata& snapshotAMeta,
                                     const SnapshotMetadata& snapshotBMeta, bool jsonMode) {
        // Load tree roots from metadata
        const auto& treeRootA = snapshotAMeta.tree_root_hash;
        const auto& treeRootB = snapshotBMeta.tree_root_hash;

        if (treeRootA.empty() || treeRootB.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "One or both snapshots are missing tree metadata. Trees may not have been "
                         "built during snapshot creation. Consider re-creating snapshots with "
                         "'yams add --snapshot-id'."};
        }

        // Same-root short-circuit: identical Merkle roots require zero CAS tree reads.
        if (treeRootA == treeRootB) {
            emitSnapshotDiffOutput({}, snapshotAMeta, snapshotBMeta, jsonMode);
            return Result<void>();
        }

        // Load tree nodes from storage
        auto treeA = loadTree(contentStore, treeRootA);
        if (!treeA) {
            return Error{ErrorCode::NotFound,
                         fmt::format("Failed to load tree for snapshot '{}': {}", targetA_,
                                     treeA.error().message)};
        }

        auto treeB = loadTree(contentStore, treeRootB);
        if (!treeB) {
            return Error{ErrorCode::NotFound,
                         fmt::format("Failed to load tree for snapshot '{}': {}", targetB_,
                                     treeB.error().message)};
        }

        // Configure diff options with recursive subtree loader backed by CAS
        metadata::DiffOptions options;
        options.detectRenames = !noRenames_;
        options.excludePatterns = parsePatterns(excludePatterns_);
        options.subtreeLoader =
            [this, &contentStore](std::string_view hash) -> Result<metadata::TreeNode> {
            return loadTree(contentStore, std::string(hash));
        };

        // Compute diff
        metadata::TreeDiffer differ;
        auto diffResult = differ.computeDiff(treeA.value(), treeB.value(), options);

        if (!diffResult) {
            return Error{ErrorCode::Unknown,
                         fmt::format("Failed to compute diff: {}", diffResult.error().message)};
        }

        // Apply include patterns if specified
        auto filteredChanges = applyIncludeFilter(diffResult.value().changes, includePatterns_);

        // Apply change type filter if specified
        if (!changeType_.empty()) {
            filteredChanges = applyTypeFilter(filteredChanges, changeType_);
        }

        emitSnapshotDiffOutput(filteredChanges, snapshotAMeta, snapshotBMeta, jsonMode);

        return Result<void>();
    }

    std::optional<SnapshotMetadata>
    getSnapshotMetadata(const std::shared_ptr<metadata::MetadataRepository>& repo,
                        const std::string& snapshotId) {
        if (!repo) {
            return std::nullopt;
        }
        auto snapRes = repo->getTreeSnapshot(snapshotId);
        if (!snapRes) {
            spdlog::debug("Failed to query snapshot metadata for '{}': {}", snapshotId,
                          snapRes.error().message);
            return std::nullopt;
        }
        if (!snapRes.value().has_value()) {
            return std::nullopt;
        }
        const auto& rec = snapRes.value().value();
        SnapshotMetadata meta;
        meta.snapshot_id = rec.snapshotId;
        if (auto it = rec.metadata.find("snapshot_label"); it != rec.metadata.end()) {
            meta.label = it->second;
        }
        meta.tree_root_hash = rec.rootTreeHash;
        meta.created_at = rec.createdTime;
        return meta;
    }

    Result<metadata::TreeNode> loadTree(const std::shared_ptr<api::IContentStore>& contentStore,
                                        const std::string& hexHash) {
        try {
            auto serializedResult = contentStore->retrieveBytes(hexHash);
            if (!serializedResult) {
                return Error{ErrorCode::NotFound,
                             fmt::format("Tree object not found in storage: {}", hexHash)};
            }

            // Zero-copy deserialize directly over the retrieved std::byte buffer
            auto node = metadata::TreeNode::deserialize(
                std::span<const std::byte>(serializedResult.value()));
            if (!node) {
                return Error{ErrorCode::Unknown,
                             fmt::format("Failed to deserialize tree: {}", node.error().message)};
            }

            return std::move(node.value());

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, fmt::format("Exception loading tree: {}", e.what())};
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
        std::cout << fmt::format("Comparing {} → {}\n\n", snapA, snapB);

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
            std::cout << fmt::format("Added ({} files):\n", added.size());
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
            std::cout << fmt::format("Deleted ({} files):\n", deleted.size());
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
            std::cout << fmt::format("Modified ({} files):\n", modified.size());
            for (const auto& ch : modified) {
                std::cout << "  ~ " << ch.newPath;
                if (verbose_) {
                    std::cout << fmt::format("  ({} → {})", ch.oldHash.substr(0, 8),
                                             ch.newHash.substr(0, 8));
                }
                std::cout << "\n";
            }
            std::cout << "\n";
        }

        if (!renamed.empty()) {
            std::cout << fmt::format("Renamed ({} files):\n", renamed.size());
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
        std::cout << fmt::format("  +{} files added\n", added.size());
        std::cout << fmt::format("  -{} files deleted\n", deleted.size());
        std::cout << fmt::format("  ~{} files modified\n", modified.size());
        std::cout << fmt::format("  →{} files renamed\n", renamed.size());
        std::cout << fmt::format("  Total: {} changes\n", changes.size());
    }

    void outputFlat(const std::vector<metadata::TreeChange>& changes, const std::string& snapA,
                    const std::string& snapB) {
        std::cout << fmt::format("Diff: {} → {}\n\n", snapA, snapB);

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

        std::cout << fmt::format("\nTotal changes: {}\n", changes.size());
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

        std::cout << fmt::format("Snapshot Comparison: {} → {}\n", snapA, snapB);
        std::cout << fmt::format("  Files added:    {}\n", added);
        std::cout << fmt::format("  Files deleted:  {}\n", deleted);
        std::cout << fmt::format("  Files modified: {}\n", modified);
        std::cout << fmt::format("  Files renamed:  {}\n", renamed);
        std::cout << fmt::format("  Total changes:  {}\n", changes.size());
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
