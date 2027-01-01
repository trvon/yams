#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

#include <yams/core/thread_annotations.h>

#include <yams/core/types.h>
#include <yams/daemon/components/knowledge_graph_completion.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>

namespace boost::asio {
template <typename T, typename Executor> class awaitable;
} // namespace boost::asio

namespace yams::metadata {
class MetadataRepository;
class KGWriteBuffer;
} // namespace yams::metadata

namespace yams::daemon {

struct DeferredEdgeOp {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    float weight = 1.0f;
    std::optional<std::string> properties;
};

struct DeferredDocEntityOp {
    std::int64_t documentId;
    std::string entityText;
    std::string nodeKey;
    std::int64_t startOffset = 0;
    std::int64_t endOffset = 0;
    float confidence = 1.0f;
    std::string extractor;
};

// Transitional builder types used by daemon producers while all write execution is centralized
// through WriteCoordinator. These mirror the old KG-only deferred batch shape, but they are only
// intent containers; enqueueing happens through WriteBatch/WriteCoordinator.
using DeferredEdge = DeferredEdgeOp;
using DeferredDocEntity = DeferredDocEntityOp;

struct DeferredKGBatch {
    std::string sourceFile;
    std::vector<metadata::KGNode> nodes;
    std::vector<DeferredEdge> deferredEdges;
    std::vector<metadata::KGEdge> edges;
    std::vector<metadata::KGAlias> aliases;
    std::vector<DeferredDocEntity> deferredDocEntities;
    std::vector<metadata::DocEntity> docEntities;
    std::optional<std::int64_t> documentIdToDelete;
    std::optional<std::string> sourceFileToDelete;

    DeferredKGBatch() = default;
    DeferredKGBatch(DeferredKGBatch&&) = default;
    DeferredKGBatch& operator=(DeferredKGBatch&&) = default;
    DeferredKGBatch(const DeferredKGBatch&) = delete;
    DeferredKGBatch& operator=(const DeferredKGBatch&) = delete;
};

struct UpsertNodesOp {
    std::vector<metadata::KGNode> nodes;
};
struct AddEdgesOp {
    std::vector<metadata::KGEdge> edges;
    bool unique = true;
};
struct AddDeferredEdgesOp {
    std::vector<DeferredEdgeOp> edges;
};
struct AddAliasesOp {
    std::vector<metadata::KGAlias> aliases;
};
struct AddDocEntitiesOp {
    std::vector<metadata::DocEntity> entities;
};
struct AddDeferredDocEntitiesOp {
    std::vector<DeferredDocEntityOp> entities;
};
struct DeleteDocEntitiesForDocumentOp {
    std::int64_t documentId;
};
struct DeleteNodeByIdOp {
    std::int64_t nodeId;
};
struct DeleteNodesForDocumentHashOp {
    std::string documentHash;
};
struct DeleteEdgesForSourceFileOp {
    std::string sourceFile;
};
struct DeleteEdgesByRelationOp {
    std::string relation;
};
struct DeleteOrphanedEdgesOp {};
struct DeleteOrphanedDocEntitiesOp {};
struct UpdateRepairStatusOp {
    std::vector<std::string> hashes;
    metadata::RepairStatus status;
    std::vector<metadata::EmbeddingDerivationToken> derivations{};
};
struct UpsertTreeSnapshotOp {
    metadata::TreeSnapshotRecord record;
};
struct SetMetadataBatchOp {
    std::vector<std::tuple<std::int64_t, std::string, metadata::MetadataValue>> entries;
};
struct UpdateExtractionStatusOp {
    std::int64_t documentId;
    bool contentExtracted = false;
    metadata::ExtractionStatus status;
    std::string error;
};
struct UpdateEmbeddingStatusByHashOp {
    std::string hash;
    bool embedded = false;
    std::string modelName;
};
struct UpdateEmbeddingStatusByHashesOp {
    std::vector<std::string> hashes;
    bool embedded = false;
    std::string modelName;
};
struct EmbeddingCompletionAcknowledgement {
    std::size_t requested{0};
    std::size_t completed{0};
};

using EmbeddingCompletionAcknowledgementCallback =
    std::function<void(Result<EmbeddingCompletionAcknowledgement>)>;

struct CompleteDocumentEmbeddingsByHashesOp {
    std::vector<std::string> hashes;
    std::string modelName;
    // Token-bearing completions are distinct attempts, never coalesced by hash/model alone.
    // Use either legacy hashes or derivations, not both.
    std::vector<metadata::EmbeddingDerivationToken> derivations{};
    // Optional per-attempt acknowledgement. A successful result reports requested and committed
    // counts; callers that require a full commit must compare completed with requested.
    EmbeddingCompletionAcknowledgementCallback acknowledgement{};
};
struct InsertRelationshipOp {
    metadata::DocumentRelationship relationship;
};
struct AddSymSpellTermsOp {
    std::vector<std::string> terms;
};
// Caller-facing graph ingest (KgIngestRequest). Unlike UpsertNodesOp/AddDeferredEdgesOp it
// classifies every row against this transaction's state, enforces namespace ownership, runs in
// its own savepoint (all or nothing), and reports its outcome only after the KG transaction
// that holds it committed.
struct GraphIngestAlias {
    std::string nodeKey;
    std::string alias;
    std::string source;
    float confidence = 1.0f;
};
struct GraphIngestUnresolvedEdge {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    bool srcMissing = false;
    bool dstMissing = false;
};
// A row refused because writing it would change who owns it (or would create an invalid owner).
struct GraphIngestNsConflict {
    std::string kind; // "node" or "edge"
    std::string nodeKey;
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    std::string existingNs; // empty when the stored row has no namespace
    std::string requestedNs;
    // "ns_change": the stored row is owned by a different (or no) namespace.
    // "invalid_ns": properties.ns is present but not a non-empty string.
    // "reserved_key": doc:/blob: nodes belong to YAMS and cannot take a namespace.
    std::string reason;
};
struct GraphIngestOutcome {
    std::uint64_t nodesInserted = 0;
    std::uint64_t nodesUpdated = 0;
    std::uint64_t nodesSkipped = 0;
    std::uint64_t edgesInserted = 0;
    std::uint64_t edgesUpdated = 0;
    std::uint64_t edgesSkipped = 0;
    std::uint64_t aliasesInserted = 0;
    std::uint64_t aliasesUpdated = 0;
    std::uint64_t aliasesSkipped = 0;
    std::vector<GraphIngestUnresolvedEdge> unresolvedEdges;
    std::vector<std::string> unresolvedAliasKeys;
    std::vector<GraphIngestNsConflict> nsConflicts;
};

// One-shot result channel for a graph op. The writer settles it exactly once: with the staged
// value after the KG transaction committed, or with an error when the op failed, the
// transaction was rolled back, or the writer could not apply it. Destroying an unsettled
// completion breaks the promise, which waiters observe as an error.
template <typename T> struct GraphOpCompletion {
    enum class Stage { None, Nodes, Edges, Aliases };
    std::promise<Result<T>> promise;
    T staged{};
    std::optional<Error> opError;
    Stage failedStage = Stage::None;
    // Set by the writer: the op finished its writes (staged is the result).
    bool applied = false;
    // The op failed and its savepoint rollback undid everything it wrote, so the failure is
    // reported here only and does not fail the rest of the apply.
    bool contained = false;
    // The savepoint rollback itself failed; the writer must not commit this apply.
    bool rollbackFailed = false;
    bool settled = false;

    void settle(Result<T> result) {
        if (settled)
            return;
        settled = true;
        promise.set_value(std::move(result));
    }
};
using GraphIngestCompletion = GraphOpCompletion<GraphIngestOutcome>;
using GraphRemoveCompletion = GraphOpCompletion<metadata::NamespaceRemovalResult>;
struct GraphUnlinkOutcome {
    bool matched = false;
    bool removed = false;
    bool refused = false;
    std::string refuseReason;
    bool dryRun = false;
};
using GraphUnlinkCompletion = GraphOpCompletion<GraphUnlinkOutcome>;

struct IngestGraphOp {
    std::vector<metadata::KGNode> nodes;
    std::vector<DeferredEdgeOp> edges;
    std::vector<GraphIngestAlias> aliases;
    bool skipExistingNodes = false;
    bool skipExistingEdges = false;
    // Namespace the request acts for; governs which nodes it may alias. Empty: no namespace.
    std::string ns;
    std::shared_ptr<GraphIngestCompletion> completion;
};
// Scoped removal by properties.ns. There is deliberately no relation-only form.
struct DeleteGraphNamespaceOp {
    std::string ns;
    std::optional<std::string> relation;
    bool dryRun = false;
    bool includeForeignEdges = false;
    std::shared_ptr<GraphRemoveCompletion> completion;
};
// Removes one edge identified by endpoints + relation, only when its properties.ns equals op.ns.
struct DeleteGraphEdgeOp {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    std::string ns;
    bool dryRun = false;
    std::shared_ptr<GraphUnlinkCompletion> completion;
};
struct AcknowledgeKnowledgeGraphOp {
    std::int64_t documentId{0};
    std::string token;
    std::shared_ptr<KnowledgeGraphCompletion> completion;
    KnowledgeGraphCompletionStage stage{KnowledgeGraphCompletionStage::TitleNl};
};

using WriteOp =
    std::variant<UpsertNodesOp, AddEdgesOp, AddDeferredEdgesOp, AddAliasesOp, AddDocEntitiesOp,
                 AddDeferredDocEntitiesOp, DeleteDocEntitiesForDocumentOp, DeleteNodeByIdOp,
                 DeleteNodesForDocumentHashOp, DeleteEdgesForSourceFileOp, DeleteEdgesByRelationOp,
                 DeleteOrphanedEdgesOp, DeleteOrphanedDocEntitiesOp, UpdateRepairStatusOp,
                 UpsertTreeSnapshotOp, SetMetadataBatchOp, UpdateExtractionStatusOp,
                 UpdateEmbeddingStatusByHashOp, UpdateEmbeddingStatusByHashesOp,
                 CompleteDocumentEmbeddingsByHashesOp, InsertRelationshipOp, AddSymSpellTermsOp,
                 AcknowledgeKnowledgeGraphOp, IngestGraphOp, DeleteGraphNamespaceOp,
                 DeleteGraphEdgeOp>;

struct WriteBatch {
    struct KnowledgeGraphCompletionRecord {
        int64_t documentId = 0;
        std::string token;
        KnowledgeGraphCompletionStage stage{KnowledgeGraphCompletionStage::Graph};
        std::shared_ptr<KnowledgeGraphCompletion> completion;
    };

    std::string source;
    std::vector<WriteOp> ops;
    // Acknowledge this admission only after KG operations have committed successfully.
    int64_t knowledgeGraphDocumentId = 0;
    std::string knowledgeGraphToken;
    std::chrono::steady_clock::time_point enqueueTime{std::chrono::steady_clock::now()};
    KnowledgeGraphCompletionStage knowledgeGraphCompletionStage{
        KnowledgeGraphCompletionStage::Graph};
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion;
    std::vector<KnowledgeGraphCompletionRecord> extraKnowledgeGraphCompletions;

    WriteBatch() = default;
    WriteBatch(WriteBatch&&) = default;
    WriteBatch& operator=(WriteBatch&&) = default;
    WriteBatch(const WriteBatch&) = delete;
    WriteBatch& operator=(const WriteBatch&) = delete;
};

inline void appendDeferredKGBatchOps(WriteBatch& wb, std::unique_ptr<DeferredKGBatch> batch) {
    if (!batch)
        return;
    if (!batch->nodes.empty())
        wb.ops.emplace_back(UpsertNodesOp{std::move(batch->nodes)});
    if (!batch->deferredEdges.empty())
        wb.ops.emplace_back(AddDeferredEdgesOp{std::move(batch->deferredEdges)});
    if (!batch->edges.empty())
        wb.ops.emplace_back(AddEdgesOp{std::move(batch->edges), true});
    if (!batch->aliases.empty())
        wb.ops.emplace_back(AddAliasesOp{std::move(batch->aliases)});
    if (!batch->deferredDocEntities.empty())
        wb.ops.emplace_back(AddDeferredDocEntitiesOp{std::move(batch->deferredDocEntities)});
    if (!batch->docEntities.empty())
        wb.ops.emplace_back(AddDocEntitiesOp{std::move(batch->docEntities)});
    if (batch->documentIdToDelete.has_value())
        wb.ops.emplace_back(DeleteDocEntitiesForDocumentOp{*batch->documentIdToDelete});
    if (batch->sourceFileToDelete.has_value())
        wb.ops.emplace_back(DeleteEdgesForSourceFileOp{std::move(*batch->sourceFileToDelete)});
}

inline std::unique_ptr<WriteBatch>
makeWriteBatchFromDeferredKGBatch(std::unique_ptr<DeferredKGBatch> batch, std::string source) {
    if (!batch)
        return nullptr;
    auto wb = std::make_unique<WriteBatch>();
    wb->source = source.empty() ? ("DeferredKGBatch/" + batch->sourceFile) : std::move(source);
    appendDeferredKGBatchOps(*wb, std::move(batch));
    return wb;
}

class WriteCoordinator {
public:
    struct Config {
        std::size_t maxBatchSize = 50;
        std::chrono::milliseconds maxBatchDelayMs{100};
        std::size_t channelCapacity = 1000;
        std::size_t maxCoalescedOpsPerApply = 512;
        bool kgDedupEnabled = true;
        std::size_t kgDedupMaxEdges = 50000;
        std::chrono::milliseconds shutdownTimeout{std::chrono::seconds{30}};
        // How long a graph ingest/remove request waits for its op to be settled before it
        // reports the outcome as unknown.
        std::chrono::milliseconds graphOpResultTimeout{std::chrono::seconds{60}};
        // Upper bound on total items (nodes + edges + aliases) accepted in a single
        // IngestGraphOp transaction so one oversized RPC cannot hold the SQLite writer
        // open indefinitely. 0 disables the cap.
        std::size_t maxGraphIngestItemsPerOp = 10000;
        // Optional pressure provider wired by daemon ServiceManager (keeps
        // libyams_write_coordinator decoupled from libyams_daemon when linked by standalone tools
        // like yams-mcp-server).
        std::function<ResourcePressureLevel()> pressureLevelProvider{};
    };

    struct Stats {
        struct Hotspot {
            std::string source;
            std::uint64_t batches = 0;
            std::uint64_t ops = 0;
            std::uint64_t errors = 0;
            std::uint64_t totalQueueWaitMs = 0;
            std::uint64_t maxQueueWaitMs = 0;
            std::uint64_t maxExcessQueueWaitMs = 0;
            std::uint64_t totalApplyMs = 0;
            std::uint64_t maxApplyMs = 0;
        };

        std::uint64_t batchesEnqueued = 0;
        std::uint64_t batchesCommitted = 0;
        std::uint64_t opsApplied = 0;
        std::uint64_t commitErrors = 0;
        std::uint64_t documentsInserted = 0;
        std::uint64_t repairStatusesUpdated = 0;
        std::uint64_t treeSnapshotsWritten = 0;
        std::uint64_t metadataEntriesSet = 0;
        std::uint64_t extractionStatusesUpdated = 0;
        std::uint64_t embeddingStatusesUpdated = 0;
        std::uint64_t relationshipsInserted = 0;
        std::uint64_t symSpellTermsAdded = 0;
        std::uint64_t nodesUpserted = 0;
        std::uint64_t nodesDeleted = 0;
        std::uint64_t edgesAdded = 0;
        std::uint64_t aliasesAdded = 0;
        std::uint64_t docEntitiesAdded = 0;
        std::uint64_t edgesDeleted = 0;
        std::uint64_t docEntitiesDeleted = 0;
        std::uint64_t edgesCoalesced = 0;
        std::uint64_t nodeKeyLookupsBatched = 0;
        std::uint64_t maxQueueDepth = 0;
        std::uint64_t capacityRejections = 0;
        std::uint64_t forcedEnqueuesOverCapacity = 0;
        std::uint64_t maxBatchApplyMs = 0;
        std::uint64_t maxBatchQueueWaitMs = 0;
        std::uint64_t maxBatchExcessQueueWaitMs = 0;
        std::vector<Hotspot> hotSources;
    };

    WriteCoordinator(boost::asio::io_context& ioc,
                     std::shared_ptr<metadata::KnowledgeGraphStore> kgStore,
                     std::shared_ptr<metadata::MetadataRepository> metadataRepo, Config config);
    WriteCoordinator(boost::asio::io_context& ioc,
                     std::shared_ptr<metadata::KnowledgeGraphStore> kgStore,
                     std::shared_ptr<metadata::MetadataRepository> metadataRepo);
    ~WriteCoordinator();

    WriteCoordinator(const WriteCoordinator&) = delete;
    WriteCoordinator& operator=(const WriteCoordinator&) = delete;

    void enqueue(std::unique_ptr<WriteBatch> batch);

    bool tryEnqueue(std::unique_ptr<WriteBatch>& batch);

    /// Enqueue token-fenced embedding completion and suspend until that exact operation applies.
    /// A successful result reports actual committed counts, including zero or partial completion.
    /// Dependency failures may prevent execution; once metadata execution begins, the result is
    /// isolated to this operation.
    boost::asio::awaitable<Result<EmbeddingCompletionAcknowledgement>, boost::asio::any_io_executor>
    asyncCompleteEmbeddingDerivations(std::vector<metadata::EmbeddingDerivationToken> derivations,
                                      std::string modelName,
                                      std::string source = "WriteCoordinator::embeddingCompletion");

    Result<void> flush(std::chrono::milliseconds timeout = std::chrono::seconds(60));

    void start();
    void shutdown();
    [[nodiscard]] bool isShuttingDown() const noexcept {
        return stop_.load(std::memory_order_acquire);
    }

    std::size_t queuedBatches() const;
    [[nodiscard]] std::size_t channelCapacity() const noexcept { return config_.channelCapacity; }
    [[nodiscard]] std::chrono::milliseconds graphOpResultTimeout() const noexcept {
        return config_.graphOpResultTimeout;
    }
    [[nodiscard]] std::size_t maxGraphIngestItemsPerOp() const noexcept {
        return config_.maxGraphIngestItemsPerOp;
    }
    std::size_t inFlight() const { return inFlight_.load(); }
    Stats getStats() const;

    /// Compute the dequeue batch limit under current ResourceGovernor pressure.
    /// Always preserves forward progress (>= 1) and full drain speed when stopping.
    [[nodiscard]] static std::size_t pressureAdjustedBatchLimit(std::size_t requestedMax,
                                                                ResourcePressureLevel level,
                                                                bool stopping) noexcept;

#if defined(YAMS_TESTING)
    // Runs on the writer right before the KG batch commits; an error is treated exactly like a
    // failed commit (the batch rolls back). Install before work is enqueued.
    void testing_setBeforeKgCommitHook(std::function<Result<void>()> hook) {
        beforeKgCommitForTesting_ = std::move(hook);
    }
#endif

private:
    // Always present so YAMS_TESTING does not change WriteCoordinator's object layout: test
    // binaries define YAMS_TESTING, the daemon library does not (same rule as ConnectionPool's
    // beforeCreateForTesting_). Only the setter is test-gated; in production it stays empty.
    std::function<Result<void>()> beforeKgCommitForTesting_;
    boost::asio::awaitable<void, boost::asio::any_io_executor> writerLoop();
    Result<void> applyBatches(std::vector<std::unique_ptr<WriteBatch>>& batches);
    Result<std::optional<metadata::KGNode>>
    lookupNodeForApply(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, const std::string& key);
    void prefetchDeferredNodeKeys(const std::vector<std::unique_ptr<WriteBatch>>& batches,
                                  std::unordered_map<std::string, std::int64_t>& nodeKeyToId);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, UpsertNodesOp& op,
                         std::unordered_map<std::string, std::int64_t>& nodeKeyToId);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, AddEdgesOp& op,
                         metadata::KGWriteBuffer* edgeBuffer);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, AddDeferredEdgesOp& op,
                         std::unordered_map<std::string, std::int64_t>& nodeKeyToId,
                         metadata::KGWriteBuffer* edgeBuffer);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, AddAliasesOp& op,
                         std::unordered_map<std::string, std::int64_t>& nodeKeyToId);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, AddDocEntitiesOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         AddDeferredDocEntitiesOp& op,
                         std::unordered_map<std::string, std::int64_t>& nodeKeyToId);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteDocEntitiesForDocumentOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, DeleteNodeByIdOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteNodesForDocumentHashOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteEdgesForSourceFileOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteEdgesByRelationOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteOrphanedEdgesOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteOrphanedDocEntitiesOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, IngestGraphOp& op,
                         std::unordered_map<std::string, std::int64_t>& nodeKeyToId);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch,
                         DeleteGraphNamespaceOp& op);
    Result<void> applyOp(metadata::KnowledgeGraphStore::WriteBatch& kgBatch, DeleteGraphEdgeOp& op);
    Result<void> applyMetadataOp(UpdateRepairStatusOp& op);
    Result<void> applyMetadataOp(UpsertTreeSnapshotOp& op);
    Result<void> applyMetadataOp(SetMetadataBatchOp& op);
    Result<void> applyMetadataOp(UpdateEmbeddingStatusByHashesOp& op);
    Result<EmbeddingCompletionAcknowledgement>
    applyMetadataOp(CompleteDocumentEmbeddingsByHashesOp& op);
    Result<void> applyMetadataOp(InsertRelationshipOp& op);
    Result<void> applyMetadataOp(AddSymSpellTermsOp& op);
    Result<void> applyMetadataOp(AcknowledgeKnowledgeGraphOp& op);

    void recordSourceQueueWait(const std::string& source, std::uint64_t queueWaitMs);
    void recordSourceApply(const std::string& source, std::uint64_t opCount, std::uint64_t applyMs,
                           bool error);
    void wakeWriter();

    struct EmbeddingAcknowledgementState;
    void registerEmbeddingAcknowledgementsLocked(WriteBatch& batch);
    void settleOutstandingEmbeddingAcknowledgements(const Error& error) noexcept;

    struct SourceTiming {
        std::uint64_t batches = 0;
        std::uint64_t ops = 0;
        std::uint64_t errors = 0;
        std::uint64_t totalQueueWaitMs = 0;
        std::uint64_t maxQueueWaitMs = 0;
        std::uint64_t maxExcessQueueWaitMs = 0;
        std::uint64_t totalApplyMs = 0;
        std::uint64_t maxApplyMs = 0;
    };

    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    std::shared_ptr<metadata::KnowledgeGraphStore> kg_;
    std::shared_ptr<metadata::MetadataRepository> meta_;
    Config config_;
    std::shared_ptr<boost::asio::steady_timer> wakeTimer_;
    std::shared_ptr<std::atomic<bool>> wakePosted_;

    mutable std::mutex queueMutex_;
    mutable std::condition_variable drainCv_;
    std::deque<std::unique_ptr<WriteBatch>> pendingBatches_;
    std::vector<std::weak_ptr<EmbeddingAcknowledgementState>> embeddingAcknowledgements_;
    std::optional<Error> lastApplyError_;

    std::atomic<bool> stop_{false};
    std::atomic<bool> writerExited_{true};
    std::atomic<std::size_t> inFlight_{0};

    mutable std::mutex statsMutex_;
    Stats stats_ YAMS_GUARDED_BY(statsMutex_);
    std::unordered_map<std::string, SourceTiming> sourceTimings_ YAMS_GUARDED_BY(statsMutex_);
};

} // namespace yams::daemon
