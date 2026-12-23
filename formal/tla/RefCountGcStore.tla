------------------------- MODULE RefCountGcStore -------------------------
\* Formal specification of YAMS ContentStore store/storeBytes/remove,
\* RefCounterWriter coalescing drain, and GarbageCollector collectIfUnreferenced.
\*
\* Mirrors src/api/content_store_impl.cpp, src/storage/reference_counter.cpp,
\* and src/storage/reference_counter_writer.cpp.

EXTENDS Integers, FiniteSets

CONSTANTS
    SkipPostCommitReverify, \* mutation: skip ensureDedupedChunksPresent() after ref commit
    SkipGcRefCheck,         \* mutation: GC deletes block without checking ref_count == 0 atomically
    SkipMetadataSanitize,   \* mutation: storeBytes publishes unsanitized metadata
    SkipWriterDrain         \* mutation: RefCounterWriter::shutdown() returns with queued batches

VARIABLES
    storePhase,       \* "idle" | "probed_exists" | "manifest_written" | "refs_queued" | "refs_committed" | "published"
    blockPresent,     \* BOOLEAN: chunk object exists on CAS disk
    manifestPresent,  \* BOOLEAN: manifest object exists on CAS disk
    blockRefs,        \* 0..3: ref_count in block_references
    manifestRefs,     \* 0..3: ref_count in manifest_references
    metaPublished,    \* BOOLEAN: visible in metadataStore_
    metaSanitized,    \* BOOLEAN: internal hint tags stripped and contentHash/size normalized
    gcEvictedLive,    \* BOOLEAN: TRUE if GC ever deleted a block while blockRefs > 0
    writerState,      \* "running" | "stopping" | "stopped"
    queuedBatches     \* 0..2: pending RefTransactionBatches in RefCounterWriter

vars == <<storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
          metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

TypeOK ==
    /\ storePhase \in {"idle", "probed_exists", "manifest_written", "refs_queued",
                       "refs_committed", "published"}
    /\ blockPresent \in BOOLEAN
    /\ manifestPresent \in BOOLEAN
    /\ blockRefs \in 0..3
    /\ manifestRefs \in 0..3
    /\ metaPublished \in BOOLEAN
    /\ metaSanitized \in BOOLEAN
    /\ gcEvictedLive \in BOOLEAN
    /\ writerState \in {"running", "stopping", "stopped"}
    /\ queuedBatches \in 0..2

\* Start from the hardest legal state: a zero-ref block left on disk awaiting GC!
Init ==
    /\ storePhase = "idle"
    /\ blockPresent = TRUE
    /\ manifestPresent = FALSE
    /\ blockRefs = 0
    /\ manifestRefs = 0
    /\ metaPublished = FALSE
    /\ metaSanitized = TRUE
    /\ gcEvictedLive = FALSE
    /\ writerState = "running"
    /\ queuedBatches = 0

\* Store step 1: probe storage_->exists(chunk.hash) and observe dedup hit.
StoreProbeDedup ==
    /\ storePhase = "idle"
    /\ writerState = "running"
    /\ blockPresent
    /\ storePhase' = "probed_exists"
    /\ UNCHANGED <<blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

\* Store step 2: write manifest object to CAS.
StoreWriteManifest ==
    /\ storePhase = "probed_exists"
    /\ manifestPresent' = TRUE
    /\ storePhase' = "manifest_written"
    /\ UNCHANGED <<blockPresent, blockRefs, manifestRefs, metaPublished, metaSanitized,
                   gcEvictedLive, writerState, queuedBatches>>

\* Store step 3: submit RefTransactionBatch to RefCounterWriter coalescing lane.
StoreQueueRefs ==
    /\ storePhase = "manifest_written"
    /\ writerState = "running"
    /\ queuedBatches < 2
    /\ queuedBatches' = queuedBatches + 1
    /\ storePhase' = "refs_queued"
    /\ UNCHANGED <<blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState>>

\* RefCounterWriter worker commits queued batch atomically into refs.db.
WriterCommitBatch ==
    /\ queuedBatches > 0
    /\ queuedBatches' = queuedBatches - 1
    /\ blockRefs' = IF blockRefs < 3 THEN blockRefs + 1 ELSE blockRefs
    /\ manifestRefs' = IF manifestRefs < 3 THEN manifestRefs + 1 ELSE manifestRefs
    /\ storePhase' = IF storePhase = "refs_queued" THEN "refs_committed" ELSE storePhase
    /\ UNCHANGED <<blockPresent, manifestPresent, metaPublished, metaSanitized,
                   gcEvictedLive, writerState>>

\* Store step 4: post-commit re-verify (restore block if GC deleted zero-ref blob mid-store)
\* and publish sanitized metadata.
StoreReverifyAndPublish ==
    /\ storePhase = "refs_committed"
    /\ blockPresent' = IF SkipPostCommitReverify THEN blockPresent ELSE TRUE
    /\ metaPublished' = TRUE
    /\ metaSanitized' = IF SkipMetadataSanitize THEN FALSE ELSE TRUE
    /\ storePhase' = "published"
    /\ UNCHANGED <<manifestPresent, blockRefs, manifestRefs, gcEvictedLive,
                   writerState, queuedBatches>>

\* Concurrent GarbageCollector::collectIfUnreferenced runs at any time.
GcCollectBlock ==
    /\ blockPresent
    /\ (SkipGcRefCheck \/ blockRefs = 0)
    /\ blockPresent' = FALSE
    /\ gcEvictedLive' = (gcEvictedLive \/ (blockRefs > 0))
    /\ UNCHANGED <<storePhase, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, writerState, queuedBatches>>

\* Remove published document: decrement refs, remove manifest and metadata.
RemovePublished ==
    /\ storePhase = "published"
    /\ metaPublished
    /\ blockRefs > 0
    /\ manifestRefs > 0
    /\ blockRefs' = blockRefs - 1
    /\ manifestRefs' = manifestRefs - 1
    /\ manifestPresent' = IF manifestRefs = 1 THEN FALSE ELSE manifestPresent
    /\ metaPublished' = IF manifestRefs = 1 THEN FALSE ELSE metaPublished
    /\ storePhase' = "idle"
    /\ UNCHANGED <<blockPresent, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

\* Begin RefCounterWriter::shutdown(): stop accepting new submissions.
BeginWriterShutdown ==
    /\ writerState = "running"
    /\ writerState' = "stopping"
    /\ UNCHANGED <<storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, queuedBatches>>

\* RefCounterWriter::shutdown() returns after draining queued batches (unless SkipWriterDrain).
FinishWriterShutdown ==
    /\ writerState = "stopping"
    /\ (SkipWriterDrain \/ queuedBatches = 0)
    /\ writerState' = "stopped"
    /\ UNCHANGED <<storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, queuedBatches>>

TerminalStutter ==
    /\ writerState = "stopped"
    /\ UNCHANGED vars

Next ==
    \/ StoreProbeDedup
    \/ StoreWriteManifest
    \/ StoreQueueRefs
    \/ WriterCommitBatch
    \/ StoreReverifyAndPublish
    \/ GcCollectBlock
    \/ RemovePublished
    \/ BeginWriterShutdown
    \/ FinishWriterShutdown
    \/ TerminalStutter

Fairness ==
    /\ WF_vars(WriterCommitBatch)
    /\ WF_vars(FinishWriterShutdown)

Spec == Init /\ [][Next]_vars /\ Fairness

\* -------------------- Safety Invariants --------------------

NoDanglingPublishedManifest ==
    metaPublished => (manifestPresent /\ blockPresent /\ blockRefs > 0)

NoLiveBlockEvictedByGc ==
    ~gcEvictedLive

NoUnsanitizedMetadata ==
    metaPublished => metaSanitized

NoRefCountUnderflow ==
    blockRefs >= 0 /\ manifestRefs >= 0

WriterDrainComplete ==
    (writerState = "stopped") => (queuedBatches = 0)

\* -------------------- Liveness Properties --------------------

WriterEventuallyDrains ==
    (writerState = "stopping") ~> (writerState = "stopped")

=============================================================================
