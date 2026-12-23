#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <span>
#include <sstream>
#include <yams/api/content_store.h>
#include <yams/app/services/services.hpp>
#include <yams/common/gitignore.h>
#include <yams/common/pattern_utils.h>
#include <yams/core/magic_numbers.hpp>
#include <yams/core/uuid.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/metadata/kg_write_buffer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/tree_builder.h>
#include <yams/storage/storage_engine.h>

namespace yams::app::services {

namespace {

/// Adapter exposing IContentStore through IStorageEngine so TreeBuilder can store
/// and retrieve canonical Merkle tree nodes directly in the content store.
class ContentStoreStorageAdapter final : public yams::storage::IStorageEngine {
public:
    explicit ContentStoreStorageAdapter(std::shared_ptr<yams::api::IContentStore> store)
        : store_(std::move(store)) {}

    Result<void> store(std::string_view /*hash*/, std::span<const std::byte> data) override {
        auto res = store_->storeBytes(data);
        if (!res) {
            return res.error();
        }
        return Result<void>();
    }

    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override {
        return store_->retrieveBytes(std::string(hash));
    }

    Result<RawObject> retrieveRaw(std::string_view hash) const override {
        auto res = store_->retrieveRaw(std::string(hash));
        if (!res) {
            return res.error();
        }
        RawObject out;
        out.data = std::move(res.value().data);
        out.header = res.value().header;
        return out;
    }

    Result<bool> exists(std::string_view hash) const noexcept override {
        try {
            return store_->exists(std::string(hash));
        } catch (...) {
            return false;
        }
    }

    Result<void> remove(std::string_view hash) override {
        auto res = store_->remove(std::string(hash));
        if (!res) {
            return res.error();
        }
        return Result<void>();
    }

    Result<uint64_t> getBlockSize(std::string_view hash) const override {
        auto res = store_->retrieveBytes(std::string(hash));
        if (!res) {
            return res.error();
        }
        return static_cast<uint64_t>(res.value().size());
    }

    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override {
        std::promise<Result<void>> p;
        p.set_value(store(hash, data));
        return p.get_future();
    }

    std::future<Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view hash) const override {
        std::promise<Result<std::vector<std::byte>>> p;
        p.set_value(retrieve(hash));
        return p.get_future();
    }

    std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const override {
        std::promise<Result<RawObject>> p;
        p.set_value(retrieveRaw(hash));
        return p.get_future();
    }

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override {
        std::vector<Result<void>> out;
        out.reserve(items.size());
        for (const auto& [h, bytes] : items) {
            out.push_back(store(h, bytes));
        }
        return out;
    }

    yams::storage::StorageStats getStats() const noexcept override { return {}; }

    Result<uint64_t> getStorageSize() const override { return store_->getStats().totalBytes; }

    Result<std::vector<std::string>> list(std::string_view /*prefix*/) const override {
        return std::vector<std::string>{};
    }

private:
    std::shared_ptr<yams::api::IContentStore> store_;
};

} // namespace

class IndexingServiceImpl : public IIndexingService {
public:
    explicit IndexingServiceImpl(const AppContext& ctx) : ctx_(ctx) {}

    Result<AddDirectoryResponse> addDirectory(const AddDirectoryRequest& req) override {
        try {
            AddDirectoryResponse response;
            response.directoryPath = req.directoryPath;
            response.collection = req.collection;

            // Check if directory exists
            std::filesystem::path dirPath(req.directoryPath);
            if (!std::filesystem::exists(dirPath) || !std::filesystem::is_directory(dirPath)) {
                return Error{ErrorCode::InvalidArgument,
                             "Directory does not exist: " + req.directoryPath};
            }

            spdlog::info("[IndexingService] addDirectory: root='{}' recursive={} include={} "
                         "exclude={} tags={} collection='{}' noGitignore={}",
                         req.directoryPath, req.recursive, req.includePatterns.size(),
                         req.excludePatterns.size(), req.tags.size(), req.collection,
                         req.noGitignore ? 1 : 0);

            // Load .gitignore patterns unless noGitignore is set
            std::vector<std::string> gitignorePatterns;
            if (!req.noGitignore) {
                gitignorePatterns = yams::common::loadGitignorePatterns(dirPath);
                if (!gitignorePatterns.empty()) {
                    spdlog::info("[IndexingService] Loaded {} .gitignore patterns from '{}'",
                                 gitignorePatterns.size(), dirPath.string());
                }
            }

            // Collect file entries first
            std::vector<std::filesystem::directory_entry> entries;

            // Fast path: allow explicit relative file paths in includePatterns (no wildcards)
            // This lets callers reference specific files even when recursive=false.
            auto hasWildcard = [](const std::string& s) {
                return s.find('*') != std::string::npos || s.find('?') != std::string::npos ||
                       s.find('[') != std::string::npos;
            };
            std::vector<std::filesystem::directory_entry> explicitEntries;
            for (const auto& pat : req.includePatterns) {
                // Treat patterns containing a path separator and no wildcards as explicit paths
                if (!hasWildcard(pat) &&
                    (pat.find('/') != std::string::npos || pat.find('\\') != std::string::npos)) {
                    std::filesystem::path p = dirPath / std::filesystem::path(pat);
                    std::error_code ec2;
                    if (std::filesystem::is_regular_file(p, ec2) && !ec2) {
                        explicitEntries.emplace_back(p);
                    }
                }
            }

            if (!req.explicitFiles.empty()) {
                // The caller named the files: take exactly those, nothing matched by name.
                entries.reserve(req.explicitFiles.size());
                for (const auto& relative : req.explicitFiles) {
                    // Relative to the directory and inside it: an absolute path would
                    // replace the root, and ".." would climb out of it.
                    const auto normal = std::filesystem::path(relative).lexically_normal();
                    // has_root_directory covers "\\x" on Windows: not absolute, yet it
                    // discards the directory part of a drive-qualified root when joined.
                    const bool escapes = normal.is_absolute() || normal.has_root_name() ||
                                         normal.has_root_directory() || normal.empty() ||
                                         *normal.begin() == "..";
                    if (escapes) {
                        ++response.filesProcessed;
                        ++response.filesFailed;
                        IndexedFileResult rejected;
                        rejected.path = relative;
                        rejected.success = false;
                        rejected.error = "explicit file is not inside the directory";
                        response.results.push_back(std::move(rejected));
                        continue;
                    }
                    std::filesystem::path file = dirPath / normal;
                    std::error_code fileError;
                    if (std::filesystem::is_regular_file(file, fileError) && !fileError) {
                        entries.emplace_back(file);
                    }
                }
            } else if (!explicitEntries.empty()) {
                entries = std::move(explicitEntries);
            } else {
                std::error_code ec;
                // Configure directory iteration options to handle problematic files gracefully
                auto options = std::filesystem::directory_options::skip_permission_denied;

                if (req.recursive) {
                    // Use error_code version to avoid exceptions from circular symlinks
                    std::filesystem::recursive_directory_iterator it(dirPath, options, ec);
                    std::filesystem::recursive_directory_iterator end;

                    while (it != end) {
                        std::error_code entry_ec;

                        // Check if entry is accessible before processing
                        try {
                            if (it->is_regular_file(entry_ec) && !entry_ec) {
                                entries.push_back(*it);
                            } else if (entry_ec) {
                                // Log but don't fail - common with broken/circular symlinks
                                spdlog::warn(
                                    "[IndexingService] Skipping inaccessible entry '{}': {}",
                                    it->path().string(), entry_ec.message());
                            }
                        } catch (const std::filesystem::filesystem_error& e) {
                            // Handle circular symlinks and other iteration errors
                            spdlog::warn("[IndexingService] Skipping problematic entry: {}",
                                         e.what());
                        }

                        // Advance iterator with error handling
                        it.increment(ec);
                        if (ec) {
                            spdlog::warn("[IndexingService] Error advancing iterator: {}",
                                         ec.message());
                            ec.clear();
                        }
                    }
                } else {
                    std::filesystem::directory_iterator it(dirPath, options, ec);
                    std::filesystem::directory_iterator end;

                    if (ec) {
                        spdlog::error("[IndexingService] Failed to open directory '{}': {}",
                                      dirPath.string(), ec.message());
                    } else {
                        while (it != end) {
                            std::error_code entry_ec;
                            try {
                                if (it->is_regular_file(entry_ec) && !entry_ec) {
                                    entries.push_back(*it);
                                } else if (entry_ec) {
                                    spdlog::warn(
                                        "[IndexingService] Skipping inaccessible entry '{}': {}",
                                        it->path().string(), entry_ec.message());
                                }
                            } catch (const std::filesystem::filesystem_error& e) {
                                spdlog::warn("[IndexingService] Skipping problematic entry: {}",
                                             e.what());
                            }

                            it.increment(ec);
                            if (ec) {
                                spdlog::warn("[IndexingService] Error advancing iterator: {}",
                                             ec.message());
                                ec.clear();
                            }
                        }
                    }
                }
            }

            spdlog::info("[IndexingService] addDirectory: collected {} candidate files under '{}'",
                         entries.size(), req.directoryPath);

            // Use caller-provided snapshot ID when available; otherwise generate one.
            // Generate before processing files so each stored file is tagged consistently.
            std::string snapshotId =
                req.snapshotId.empty() ? yams::core::generateSnapshotId() : req.snapshotId;
            spdlog::info("[IndexingService] Generated snapshot ID: {}", snapshotId);

            const std::size_t backlog = entries.size();
            if (backlog == 0) {
                publishIngestMetrics(0, 0);
            } else {
                publishIngestMetrics(backlog, 1);
                std::size_t begin = 0;
                while (begin < backlog) {
                    if (req.shouldCancel && req.shouldCancel()) {
                        publishIngestMetrics(0, 0);
                        spdlog::info(
                            "[IndexingService] addDirectory cancelled for '{}' after {}/{} files",
                            req.directoryPath, begin, backlog);
                        return Error{ErrorCode::OperationCancelled, "Directory indexing cancelled"};
                    }
                    const auto count = directoryBatchCount(
                        std::span<const std::filesystem::directory_entry>{entries}.subspan(begin));
                    const auto end = begin + count;
                    AddDirectoryResponse localResponse;
                    processDirectoryBatch(
                        std::span<const std::filesystem::directory_entry>{entries}.subspan(begin,
                                                                                           count),
                        req, localResponse, snapshotId, gitignorePatterns);
                    response.filesProcessed += localResponse.filesProcessed;
                    response.filesIndexed += localResponse.filesIndexed;
                    response.filesSkipped += localResponse.filesSkipped;
                    response.filesFailed += localResponse.filesFailed;
                    for (auto& result : localResponse.results) {
                        response.results.push_back(std::move(result));
                    }
                    publishIngestQueued(backlog - end);
                    begin = end;
                }
                publishIngestMetrics(0, 0);
            }

            spdlog::info("[IndexingService] addDirectory: done. processed={} indexed={} skipped={} "
                         "failed={}",
                         response.filesProcessed, response.filesIndexed, response.filesSkipped,
                         response.filesFailed);

            if (ctx_.metadataRepo && !req.directoryTags.empty()) {
                std::filesystem::path tagDirPath = dirPath;
                std::error_code dirCanonEc;
                if (!tagDirPath.is_absolute() && std::filesystem::exists(tagDirPath, dirCanonEc) &&
                    !dirCanonEc) {
                    auto canonical = std::filesystem::weakly_canonical(tagDirPath, dirCanonEc);
                    if (!dirCanonEc && !canonical.empty()) {
                        tagDirPath = std::move(canonical);
                    }
                }
                auto tagRes = ctx_.metadataRepo->setPathTreeNodeTags(tagDirPath.generic_string(),
                                                                     req.directoryTags);
                if (!tagRes) {
                    spdlog::warn("[IndexingService] Failed to attach {} directory tags to '{}': {}",
                                 req.directoryTags.size(), tagDirPath.generic_string(),
                                 tagRes.error().message);
                }
            }

            // Use the pre-generated snapshot ID
            response.snapshotId = snapshotId;
            response.snapshotLabel = req.snapshotLabel;

            // Detect git metadata
            auto gitMeta = detectGitMetadata(dirPath);

            // Build Merkle tree for the indexed snapshot entries and persist it in CAS
            std::string treeRootHash;
            if (ctx_.store) {
                try {
                    std::vector<metadata::TreeEntry> treeEntries;
                    treeEntries.reserve(response.results.size());
                    for (const auto& r : response.results) {
                        if (!r.success || r.hash.size() != 64 || r.path.empty()) {
                            continue;
                        }
                        std::error_code relEc;
                        std::filesystem::path rel =
                            std::filesystem::relative(r.path, dirPath, relEc);
                        std::string entryName =
                            (!relEc && !rel.empty())
                                ? rel.generic_string()
                                : std::filesystem::path(r.path).filename().string();

                        uint32_t mode = 0100644;
                        std::error_code permEc;
                        auto perms = std::filesystem::status(r.path, permEc).permissions();
                        if (!permEc && (perms & std::filesystem::perms::owner_exec) !=
                                           std::filesystem::perms::none) {
                            mode = 0100755;
                        }

                        metadata::TreeEntry entry;
                        entry.mode = mode;
                        entry.name = std::move(entryName);
                        entry.hash = r.hash;
                        entry.isDirectory = false;
                        entry.size = static_cast<int64_t>(r.sizeBytes);
                        treeEntries.push_back(std::move(entry));
                    }

                    auto storageAdapter = std::make_shared<ContentStoreStorageAdapter>(ctx_.store);
                    metadata::TreeBuilder builder(storageAdapter);
                    auto treeRes = builder.buildFromEntries(treeEntries);
                    if (treeRes) {
                        treeRootHash = treeRes.value();
                    } else {
                        spdlog::warn("[IndexingService] Failed to build snapshot Merkle tree: {}",
                                     treeRes.error().message);
                    }
                } catch (const std::exception& e) {
                    spdlog::warn("[IndexingService] Exception building snapshot Merkle tree: {}",
                                 e.what());
                }
            }

            // Store snapshot metadata in tree_snapshots table
            if (ctx_.metadataRepo && !response.snapshotId.empty()) {
                try {
                    metadata::TreeSnapshotRecord snapshot;
                    snapshot.snapshotId = response.snapshotId;
                    snapshot.rootTreeHash = treeRootHash;
                    snapshot.createdTime = std::chrono::duration_cast<std::chrono::seconds>(
                                               std::chrono::system_clock::now().time_since_epoch())
                                               .count();
                    snapshot.fileCount = static_cast<std::int64_t>(response.filesIndexed);
                    // Accumulate total bytes from successful file results
                    uint64_t totalBytes = 0;
                    for (const auto& r : response.results) {
                        if (r.success) {
                            totalBytes += r.sizeBytes;
                        }
                    }
                    snapshot.totalBytes = static_cast<std::int64_t>(totalBytes);

                    // Store metadata fields
                    snapshot.metadata["directory_path"] = req.directoryPath;
                    if (!req.snapshotLabel.empty()) {
                        snapshot.metadata["snapshot_label"] = req.snapshotLabel;
                    }
                    if (!gitMeta.commitHash.empty()) {
                        snapshot.metadata["git_commit"] = gitMeta.commitHash;
                    }
                    if (!gitMeta.branch.empty()) {
                        snapshot.metadata["git_branch"] = gitMeta.branch;
                    }
                    if (!gitMeta.remoteUrl.empty()) {
                        snapshot.metadata["git_remote"] = gitMeta.remoteUrl;
                    }
                    if (!req.collection.empty()) {
                        snapshot.metadata["collection"] = req.collection;
                    }

                    auto* coord =
                        ctx_.writeCoordinatorProvider ? ctx_.writeCoordinatorProvider() : nullptr;
                    bool snapshotEnqueued = false;
                    if (coord) {
                        auto wb = std::make_unique<yams::daemon::WriteBatch>();
                        wb->source = "IndexingService::upsertTreeSnapshot";
                        wb->ops.emplace_back(yams::daemon::UpsertTreeSnapshotOp{snapshot});
                        coord->enqueue(std::move(wb));
                        snapshotEnqueued = true;
                        spdlog::info("[IndexingService] Enqueued snapshot metadata: id={}",
                                     response.snapshotId);
                    }
                    auto storeResult = snapshotEnqueued
                                           ? Result<void>()
                                           : ctx_.metadataRepo->upsertTreeSnapshot(snapshot);
                    if (!storeResult) {
                        spdlog::warn("[IndexingService] Failed to store snapshot metadata: {}",
                                     storeResult.error().message);
                    } else if (!snapshotEnqueued) {
                        spdlog::info("[IndexingService] Stored snapshot metadata: id={}",
                                     response.snapshotId);
                        // PBI-043: Populate KG with path/blob nodes and relationships
                        if (ctx_.kgStore && !response.results.empty()) {
                            // Initialize KG write buffer on first use.
                            if (!ctx_.kgWriteBuffer && ctx_.kgStore) {
                                ctx_.kgWriteBuffer =
                                    std::make_shared<metadata::KGWriteBuffer>(*ctx_.kgStore);
                            }

                            try {
                                std::size_t kgNodesCreated = 0;
                                std::size_t kgEdgesCreated = 0;

                                for (const auto& result : response.results) {
                                    if (result.hash.empty() || result.path.empty()) {
                                        continue; // Skip incomplete results
                                    }

                                    // Create blob node for content hash
                                    auto blobNodeResult = ctx_.kgStore->ensureBlobNode(result.hash);
                                    if (!blobNodeResult) {
                                        spdlog::debug(
                                            "[IndexingService] KG ensureBlobNode failed for {}: {}",
                                            result.hash.substr(0, 8),
                                            blobNodeResult.error().message);
                                        continue;
                                    }
                                    kgNodesCreated++;

                                    // Keep doc:<sha256> creation on the normal ingest path so
                                    // later graph stages can attach semantic neighbors to the
                                    // canonical document identity used by search.
                                    auto docNodeId =
                                        ctx_.kgStore->ensureDocumentNode(result.hash, result.path);
                                    if (!docNodeId) {
                                        spdlog::debug("[IndexingService] KG ensureDocumentNode "
                                                      "failed for {}: {}",
                                                      result.hash.substr(0, 8),
                                                      docNodeId.error().message);
                                    } else {
                                        kgNodesCreated++;
                                    }

                                    if (docNodeId) {
                                        metadata::KGEdge hasBlob;
                                        hasBlob.srcNodeId = docNodeId.value();
                                        hasBlob.dstNodeId = blobNodeResult.value();
                                        hasBlob.relation = "has_blob";
                                        hasBlob.weight = 1.0f;
                                        if (ctx_.kgWriteBuffer) {
                                            auto r =
                                                ctx_.kgWriteBuffer->addEdge(std::move(hasBlob));
                                            if (!r) {
                                                spdlog::debug("[IndexingService] KG buffer "
                                                              "addEdge failed for {}: {}",
                                                              result.hash.substr(0, 8),
                                                              r.error().message);
                                            }
                                        } else {
                                            auto hasBlobResult =
                                                ctx_.kgStore->addEdgesUnique({hasBlob});
                                            if (!hasBlobResult) {
                                                spdlog::debug("[IndexingService] KG has_blob edge "
                                                              "failed for {}: {}",
                                                              result.hash.substr(0, 8),
                                                              hasBlobResult.error().message);
                                            } else {
                                                kgEdgesCreated++;
                                            }
                                        }
                                    }

                                    // Unchanged content at this path keeps its existing
                                    // version: re-indexing a directory must not mint a new
                                    // snapshot path node per file.
                                    if (auto latest =
                                            ctx_.kgStore->latestPathVersionBlobKey(result.path);
                                        latest && latest.value() &&
                                        // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
                                        *latest.value() == "blob:" + result.hash) {
                                        continue;
                                    }

                                    // Create path node for this file in this snapshot
                                    metadata::PathNodeDescriptor pathDesc;
                                    pathDesc.snapshotId = response.snapshotId;
                                    pathDesc.path = result.path;
                                    pathDesc.rootTreeHash = treeRootHash;
                                    pathDesc.isDirectory = false;

                                    auto pathNodeResult = ctx_.kgStore->ensurePathNode(pathDesc);
                                    if (!pathNodeResult) {
                                        spdlog::debug(
                                            "[IndexingService] KG ensurePathNode failed for {}: {}",
                                            result.path, pathNodeResult.error().message);
                                        continue;
                                    }
                                    kgNodesCreated++;

                                    // Link path version to blob (has_version edge). This is
                                    // best-effort; the canonical doc->blob edge above is written
                                    // first so snapshot path failures cannot skip it.
                                    auto linkResult = ctx_.kgStore->linkPathVersion(
                                        pathNodeResult.value(), blobNodeResult.value(), 0);
                                    if (!linkResult) {
                                        spdlog::debug(
                                            "[IndexingService] KG linkPathVersion failed: {}",
                                            linkResult.error().message);
                                    } else {
                                        kgEdgesCreated++;
                                    }
                                }

                                if (ctx_.kgWriteBuffer) {
                                    const auto edgesFlushedBefore =
                                        ctx_.kgWriteBuffer->totalEdgesFlushed();
                                    auto flushResult = ctx_.kgWriteBuffer->flush();
                                    if (!flushResult) {
                                        spdlog::warn("[IndexingService] KG buffer flush failed: {}",
                                                     flushResult.error().message);
                                    } else {
                                        const auto edgesFlushedAfter =
                                            ctx_.kgWriteBuffer->totalEdgesFlushed();
                                        kgEdgesCreated += edgesFlushedAfter - edgesFlushedBefore;
                                    }
                                }

                                if (kgNodesCreated > 0 || kgEdgesCreated > 0) {
                                    spdlog::info(
                                        "[IndexingService] KG populated: {} nodes, {} edges",
                                        kgNodesCreated, kgEdgesCreated);
                                }
                            } catch (const std::exception& e) {
                                spdlog::warn("[IndexingService] Exception populating KG: {}",
                                             e.what());
                            }
                        }
                    }
                } catch (const std::exception& e) {
                    spdlog::warn("[IndexingService] Exception storing snapshot: {}", e.what());
                }
            }

            // Log summary
            if (!gitMeta.commitHash.empty()) {
                spdlog::info(
                    "[IndexingService] Snapshot {} created for {} files (git: {}, tree: {})",
                    response.snapshotId, response.filesIndexed, gitMeta.commitHash.substr(0, 8),
                    treeRootHash.empty() ? "none" : treeRootHash.substr(0, 8));
            } else {
                spdlog::info("[IndexingService] Snapshot {} created for {} files (tree: {})",
                             response.snapshotId, response.filesIndexed,
                             treeRootHash.empty() ? "none" : treeRootHash.substr(0, 8));
            }

            return response;
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError,
                         std::string("Add directory failed: ") + e.what()};
        }
    }

private:
    AppContext ctx_;

    /**
     * Detect git repository metadata (commit hash, branch, remote URL).
     * Returns empty values if not in a git repository.
     */
    struct GitMetadata {
        std::string commitHash;
        std::string branch;
        std::string remoteUrl;
    };

    GitMetadata detectGitMetadata(const std::filesystem::path& path) const {
        GitMetadata meta;

        // Find git directory by walking up from path
        std::filesystem::path gitDir;
        auto current = std::filesystem::absolute(path);
        while (current.has_parent_path()) {
            auto candidate = current / ".git";
            if (std::filesystem::exists(candidate)) {
                gitDir = candidate;
                break;
            }
            auto parent = current.parent_path();
            if (parent == current)
                break;
            current = parent;
        }

        if (gitDir.empty()) {
            return meta; // Not in a git repository
        }

        // Read HEAD to get branch
        try {
            auto headPath = gitDir / "HEAD";
            if (std::filesystem::exists(headPath)) {
                std::ifstream headFile(headPath);
                std::string line;
                if (std::getline(headFile, line)) {
                    if (line.starts_with("ref: refs/heads/")) {
                        meta.branch = line.substr(16); // Skip "ref: refs/heads/"
                    } else if (line.size() == 40) {
                        meta.commitHash = line; // Detached HEAD
                    }
                }
            }

            // Read commit hash from branch ref
            if (!meta.branch.empty() && meta.commitHash.empty()) {
                auto refPath = gitDir / "refs" / "heads" / meta.branch;
                if (std::filesystem::exists(refPath)) {
                    std::ifstream refFile(refPath);
                    std::getline(refFile, meta.commitHash);
                }
            }

            // Read remote URL from config
            auto configPath = gitDir / "config";
            if (std::filesystem::exists(configPath)) {
                std::ifstream configFile(configPath);
                std::string line;
                bool inRemoteSection = false;
                while (std::getline(configFile, line)) {
                    // Simple parser: look for [remote "origin"] then url =
                    if (line.find("[remote \"origin\"]") != std::string::npos) {
                        inRemoteSection = true;
                    } else if (inRemoteSection && line.find("url = ") != std::string::npos) {
                        auto pos = line.find("url = ");
                        meta.remoteUrl = line.substr(pos + 6);
                        break;
                    } else if (line.starts_with("[") && inRemoteSection) {
                        break; // Left remote section
                    }
                }
            }
        } catch (const std::exception& e) {
            spdlog::debug("Failed to read git metadata: {}", e.what());
        }

        return meta;
    }
    // A batch is held in memory while it is stored, so batches over the usual size are limited to
    // small files.
    static std::size_t
    directoryBatchCount(std::span<const std::filesystem::directory_entry> remaining) {
        constexpr std::size_t kUsualFiles = 32;
        constexpr std::size_t kMaxFiles = 128;
        constexpr std::uintmax_t kMaxBytes = 32ULL * 1024 * 1024;

        std::size_t count = 0;
        std::uintmax_t bytes = 0;
        while (count < std::min(kMaxFiles, remaining.size())) {
            std::error_code ec;
            const auto size = remaining[count].file_size(ec);
            bytes += ec ? 0 : size;
            if (count >= kUsualFiles && bytes > kMaxBytes) {
                break;
            }
            ++count;
        }
        // Do not leave one file over: a single file takes the slower one-document path.
        return remaining.size() == count + 1 && count > 1 ? count - 1 : count;
    }

    void processDirectoryBatch(std::span<const std::filesystem::directory_entry> entries,
                               const AddDirectoryRequest& req, AddDirectoryResponse& response,
                               const std::string& snapshotId,
                               const std::vector<std::string>& gitignorePatterns = {}) {
        std::vector<StoreDocumentRequest> storeRequests;
        std::vector<std::size_t> resultIndices;
        std::vector<std::filesystem::path> sourcePaths;
        storeRequests.reserve(entries.size());
        resultIndices.reserve(entries.size());
        sourcePaths.reserve(entries.size());

        for (const auto& entry : entries) {
            if (!entry.is_regular_file()) {
                continue;
            }

            ++response.filesProcessed;
            const auto filePath = entry.path().string();
            const bool included =
                !req.explicitFiles.empty() ||
                shouldIncludeFile(req.directoryPath, filePath, req.includePatterns,
                                  req.excludePatterns, gitignorePatterns);
            spdlog::debug("[IndexingService] candidate: '{}' -> {}", filePath,
                          included ? "include" : "skip");
            if (!included) {
                ++response.filesSkipped;
                continue;
            }

            IndexedFileResult fileResult;
            fileResult.path = filePath;
            try {
                StoreDocumentRequest storeRequest;
                storeRequest.path = filePath;
                storeRequest.metadata = req.metadata;
                storeRequest.collection = req.collection;
                storeRequest.tags = req.tags;
                storeRequest.noEmbeddings = req.noEmbeddings;
                storeRequest.skipInlineContentIndexing =
                    static_cast<bool>(ctx_.enqueuePostIngestBatch);
                storeRequest.snapshotId = snapshotId;
                storeRequest.sessionId = req.sessionId;
                storeRequest.bypassSession = req.bypassSession;
                if (!req.collection.empty()) {
                    storeRequest.metadata["collection"] = req.collection;
                }

                auto hasher = yams::crypto::createSHA256Hasher();
                storeRequest.precomputedHash = hasher->hashFile(filePath);
                std::error_code fingerprintError;
                const auto fileSize = std::filesystem::file_size(entry.path(), fingerprintError);
                if (!fingerprintError) {
                    storeRequest.precomputedFileSize = fileSize;
                }
                const auto lastWriteTime =
                    std::filesystem::last_write_time(entry.path(), fingerprintError);
                if (!fingerprintError) {
                    storeRequest.precomputedLastWriteTimeNs =
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            lastWriteTime.time_since_epoch())
                            .count();
                }

                resultIndices.push_back(response.results.size());
                sourcePaths.push_back(entry.path());
                storeRequests.push_back(std::move(storeRequest));
            } catch (const std::exception& error) {
                fileResult.error = error.what();
                ++response.filesFailed;
            }
            response.results.push_back(std::move(fileResult));
        }

        if (storeRequests.empty()) {
            return;
        }

        std::vector<Result<StoreDocumentResponse>> storeResults;
        try {
            storeResults = makeDocumentService(ctx_)->storeBatch(storeRequests);
        } catch (const std::exception& error) {
            for (const auto resultIndex : resultIndices) {
                response.results[resultIndex].error = error.what();
                ++response.filesFailed;
            }
            return;
        }

        std::vector<std::string> postIngestHashes;
        postIngestHashes.reserve(storeResults.size());
        for (std::size_t i = 0; i < resultIndices.size(); ++i) {
            auto& fileResult = response.results[resultIndices[i]];
            if (i >= storeResults.size()) {
                fileResult.error = "document batch returned an invalid result count";
                ++response.filesFailed;
                continue;
            }
            if (!storeResults[i]) {
                fileResult.error = storeResults[i].error().message;
                ++response.filesFailed;
                continue;
            }

            fileResult.hash = storeResults[i].value().hash;
            fileResult.sizeBytes = storeResults[i].value().bytesStored;
            fileResult.success = true;
            ++response.filesIndexed;

            if (!fileResult.hash.empty() && ctx_.enqueuePostIngestBatch) {
                postIngestHashes.push_back(fileResult.hash);
            }

            if (!req.verify) {
                continue;
            }

            bool verified = true;
            std::string verificationError;
            try {
                auto hasher = yams::crypto::createSHA256Hasher();
                const auto fileHash = hasher->hashFile(sourcePaths[i]);
                if (!fileHash.empty() && !fileResult.hash.empty() && fileHash != fileResult.hash) {
                    verified = false;
                    verificationError = "hash mismatch (computed vs stored)";
                }
                if (verified && ctx_.store) {
                    auto exists = ctx_.store->exists(fileResult.hash);
                    if (!exists || !exists.value()) {
                        verified = false;
                        verificationError = exists ? std::string("content not found in store")
                                                   : exists.error().message;
                    }
                }
            } catch (const std::exception& error) {
                verified = false;
                verificationError = error.what();
            } catch (...) {
                verified = false;
                verificationError = "unknown verification error";
            }
            if (!verified) {
                fileResult.success = false;
                fileResult.error = std::move(verificationError);
                --response.filesIndexed;
                ++response.filesFailed;
            }
        }

        if (!postIngestHashes.empty()) {
            try {
                ctx_.enqueuePostIngestBatch(postIngestHashes, "");
            } catch (const std::exception& error) {
                spdlog::debug("[IndexingService] Post-ingest batch dispatch failed: {}",
                              error.what());
            } catch (...) {
                spdlog::warn(
                    "[IndexingService] Post-ingest batch dispatch failed with unknown exception");
            }
        }
    }

    bool shouldIncludeFile(const std::string& rootDir, const std::string& absPath,
                           const std::vector<std::string>& includePatterns,
                           const std::vector<std::string>& excludePatterns,
                           const std::vector<std::string>& gitignorePatterns = {}) {
        std::error_code ec;
        std::filesystem::path root(rootDir);
        std::filesystem::path p(absPath);
        std::filesystem::path rel = std::filesystem::relative(p, root, ec);
        std::string relPath = ec ? p.generic_string() : rel.generic_string();
        std::string filename = p.filename().string();

        // Normalize for matching
        relPath = yams::common::normalize_path(relPath);
        std::string nfile = yams::common::normalize_path(filename);

        // Always ignore .git directory contents, regardless of .gitignore
        if (relPath == ".git" || relPath.rfind(".git/", 0) == 0 ||
            relPath.find("/.git/") != std::string::npos) {
            return false;
        }

        // Skip known build artifacts and package deps/caches to avoid noisy indexing
        auto pruneCategory = yams::magic::getPruneCategory(relPath);
        if (yams::magic::matchesPruneGroup(pruneCategory, "build") ||
            yams::magic::matchesPruneGroup(pruneCategory, "packages")) {
            return false;
        }

        // Check gitignore patterns first (if any)
        if (!gitignorePatterns.empty()) {
            if (yams::common::matches_any_path(relPath, gitignorePatterns)) {
                spdlog::debug("[IndexingService] File '{}' excluded by .gitignore pattern",
                              relPath);
                return false;
            }
        }

        // Exclude: if any exclude matches filename or rel path, skip
        if (!excludePatterns.empty()) {
            if (yams::common::matches_any_path(nfile, excludePatterns) ||
                yams::common::matches_any_path(relPath, excludePatterns)) {
                return false;
            }
        }

        // If no include patterns, include by default
        if (includePatterns.empty())
            return true;

        // Include if any include pattern matches filename or rel path
        if (yams::common::matches_any(nfile, includePatterns)) {
            return true;
        }
        if (yams::common::matches_any_path(relPath, includePatterns)) {
            return true;
        }
        return false;
    }

    void publishIngestMetrics(std::size_t queued, std::size_t active) const {
        if (ctx_.service_manager)
            ctx_.service_manager->publishIngestMetrics(queued, active);
    }

    void publishIngestQueued(std::size_t queued) const {
        if (ctx_.service_manager)
            ctx_.service_manager->publishIngestQueued(queued);
    }
};

std::shared_ptr<IIndexingService> makeIndexingService(const AppContext& ctx) {
    return std::make_shared<IndexingServiceImpl>(ctx);
}

} // namespace yams::app::services
