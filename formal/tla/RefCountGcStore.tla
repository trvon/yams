------------------------- MODULE RefCountGcStore -------------------------
\* Formal specification of YAMS ContentStore store/storeBytes/remove,
\* RefCounterWriter coalescing drain, and GarbageCollector collectIfUnreferenced.
\*
\* Mirrors src/api/content_store_impl.cpp, src/storage/reference_counter.cpp,
\* and src/storage/reference_counter_writer.cpp.

EXTENDS Integers, FiniteSets

CONSTANTS
    SkipPostCommitReverify, \* mutation: skip ensurePresent() after ref commit
    SkipFreshReverify,      \* mutation: re-verify only chunks that were dedup hits at probe time
    SplitRemoveCheck,       \* mutation: remove() reads ref_count, then deletes without the DB lock
    SkipGcRefCheck,         \* mutation: GC deletes block without checking ref_count == 0 atomically
    SkipMetadataSanitize,   \* mutation: storeBytes publishes unsanitized metadata
    SkipWriterDrain         \* mutation: RefCounterWriter::shutdown() returns with queued batches

VARIABLES
    dedupHit,         \* BOOLEAN: the probe found the chunk already on disk
    remover,          \* remove() of a direct object that is the same block:
                      \* "holding" | "decremented" | "deleting" | "done"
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

vars == <<dedupHit, remover, storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
          metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

TypeOK ==
    /\ dedupHit \in BOOLEAN
    /\ remover \in {"holding", "decremented", "deleting", "done"}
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

\* Start with a zero-ref row whose block is on disk or already gone, or with a live direct
\* object that remove() is about to drop.
Init ==
    /\ dedupHit = FALSE
    /\ storePhase = "idle"
    /\ manifestPresent = FALSE
    /\ \/ /\ remover = "done"
          /\ blockPresent \in BOOLEAN
          /\ blockRefs = 0
       \/ /\ remover = "holding"
          /\ blockPresent = TRUE
          /\ blockRefs = 1
    /\ manifestRefs = 0
    /\ metaPublished = FALSE
    /\ metaSanitized = TRUE
    /\ gcEvictedLive = FALSE
    /\ writerState = "running"
    /\ queuedBatches = 0

\* Store step 1: probe storage_->exists(chunk.hash); write the chunk if it is missing.
StoreProbeOrWrite ==
    /\ storePhase = "idle"
    /\ writerState = "running"
    /\ dedupHit' = blockPresent
    /\ blockPresent' = TRUE
    /\ storePhase' = "probed_exists"
    /\ UNCHANGED <<remover, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

\* Store step 2: write manifest object to CAS.
StoreWriteManifest ==
    /\ storePhase = "probed_exists"
    /\ manifestPresent' = TRUE
    /\ storePhase' = "manifest_written"
    /\ UNCHANGED <<dedupHit, remover, blockPresent, blockRefs, manifestRefs, metaPublished, metaSanitized,
                   gcEvictedLive, writerState, queuedBatches>>

\* Store step 3: submit RefTransactionBatch to RefCounterWriter coalescing lane.
StoreQueueRefs ==
    /\ storePhase = "manifest_written"
    /\ writerState = "running"
    /\ queuedBatches < 2
    /\ queuedBatches' = queuedBatches + 1
    /\ storePhase' = "refs_queued"
    /\ UNCHANGED <<dedupHit, remover, blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState>>

\* RefCounterWriter worker commits queued batch atomically into refs.db.
WriterCommitBatch ==
    /\ queuedBatches > 0
    /\ queuedBatches' = queuedBatches - 1
    /\ blockRefs' = IF blockRefs < 3 THEN blockRefs + 1 ELSE blockRefs
    /\ manifestRefs' = IF manifestRefs < 3 THEN manifestRefs + 1 ELSE manifestRefs
    /\ storePhase' = IF storePhase = "refs_queued" THEN "refs_committed" ELSE storePhase
    /\ UNCHANGED <<dedupHit, remover, blockPresent, manifestPresent, metaPublished, metaSanitized,
                   gcEvictedLive, writerState>>

\* Store step 4: post-commit re-verify (restore block if GC deleted zero-ref blob mid-store)
\* and publish sanitized metadata.
StoreReverifyAndPublish ==
    /\ storePhase = "refs_committed"
    /\ blockPresent' = IF SkipPostCommitReverify \/ (SkipFreshReverify /\ ~dedupHit)
                       THEN blockPresent ELSE TRUE
    /\ metaPublished' = TRUE
    /\ metaSanitized' = IF SkipMetadataSanitize THEN FALSE ELSE TRUE
    /\ storePhase' = "published"
    /\ UNCHANGED <<dedupHit, remover, manifestPresent, blockRefs, manifestRefs, gcEvictedLive,
                   writerState, queuedBatches>>

\* Concurrent GarbageCollector::collectIfUnreferenced runs at any time.
GcCollectBlock ==
    /\ blockPresent
    /\ (SkipGcRefCheck \/ blockRefs = 0)
    /\ blockPresent' = FALSE
    /\ gcEvictedLive' = (gcEvictedLive \/ (blockRefs > 0))
    /\ UNCHANGED <<dedupHit, remover, storePhase, manifestPresent, blockRefs, manifestRefs,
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
    /\ UNCHANGED <<dedupHit, remover, blockPresent, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

\* remove() of a direct object: commit the decrement.
RemoveDirectDecrement ==
    /\ remover = "holding"
    /\ blockRefs > 0
    /\ blockRefs' = blockRefs - 1
    /\ remover' = "decremented"
    /\ UNCHANGED <<dedupHit, storePhase, blockPresent, manifestPresent, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

\* collectIfUnreferenced(): the ref_count = 0 check and the delete are one step under the DB lock.
\* Mutation: only the check happens here and the delete follows later.
RemoveDirectCollect ==
    /\ remover = "decremented"
    /\ remover' = IF SplitRemoveCheck /\ blockRefs = 0 THEN "deleting" ELSE "done"
    /\ blockPresent' = IF ~SplitRemoveCheck /\ blockRefs = 0 THEN FALSE ELSE blockPresent
    /\ UNCHANGED <<dedupHit, storePhase, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, writerState, queuedBatches>>

RemoveDirectLateDelete ==
    /\ remover = "deleting"
    /\ remover' = "done"
    /\ blockPresent' = FALSE
    /\ gcEvictedLive' = (gcEvictedLive \/ (blockRefs > 0))
    /\ UNCHANGED <<dedupHit, storePhase, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, writerState, queuedBatches>>

\* Begin RefCounterWriter::shutdown(): stop accepting new submissions.
BeginWriterShutdown ==
    /\ writerState = "running"
    /\ writerState' = "stopping"
    /\ UNCHANGED <<dedupHit, remover, storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, queuedBatches>>

\* RefCounterWriter::shutdown() returns after draining queued batches (unless SkipWriterDrain).
FinishWriterShutdown ==
    /\ writerState = "stopping"
    /\ (SkipWriterDrain \/ queuedBatches = 0)
    /\ writerState' = "stopped"
    /\ UNCHANGED <<dedupHit, remover, storePhase, blockPresent, manifestPresent, blockRefs, manifestRefs,
                   metaPublished, metaSanitized, gcEvictedLive, queuedBatches>>

TerminalStutter ==
    /\ writerState = "stopped"
    /\ UNCHANGED vars

Next ==
    \/ StoreProbeOrWrite
    \/ StoreWriteManifest
    \/ StoreQueueRefs
    \/ WriterCommitBatch
    \/ StoreReverifyAndPublish
    \/ GcCollectBlock
    \/ RemovePublished
    \/ RemoveDirectDecrement
    \/ RemoveDirectCollect
    \/ RemoveDirectLateDelete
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
