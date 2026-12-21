----------------------- MODULE VectorIndexLinearizability -----------------------
EXTENDS Integers, FiniteSets

(*
 * Models SqliteVecBackend concurrent index lifecycle, linearizable Simeon PQ
 * reads, incremental append safety, and lock-bounded statement finalization:
 *
 *  - DimIndexTracker invariant: a dimension is never simultaneously Ready and Dirty.
 *  - Linearizable PQ reads: a reader that upgrades shared_lock -> unique_lock to
 *    build/refresh the PQ index and scans under shared_lock re-checks dbGen at the
 *    return boundary (falling back to authoritative exact scan if a concurrent
 *    external SQLite writer committed mid-scan).
 *  - Incremental PQ append: only applies when dbStructGen == idxStructGen (insert-
 *    only delta); any update/delete forces a full retrain/rebuild.
 *  - Statement finalization safety: local sqlite3_stmt* handles are finalized
 *    BEFORE releasing shared_lock(mutex_), preventing UAF against close().
 *)

CONSTANTS
    MaxGen,
    CheckGenAtReturn,
    ClearReadyOnDirty,
    FinalizeUnderLock,
    CheckStructGen

VARIABLES
    dbOpen,
    dbGen,
    dbStructGen,
    dimReady,
    dimDirty,
    idxGen,
    idxStructGen,
    readerPhase,       \* "idle" | "scanning_pq" | "holding_stmt_unlocked" | "done"
    readerScanGen,
    readerResultStale,
    uafFinalize,
    badAppend

vars == <<dbOpen, dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
          readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

Init ==
    /\ dbOpen = TRUE
    /\ dbGen = 1
    /\ dbStructGen = 1
    /\ dimReady = TRUE
    /\ dimDirty = FALSE
    /\ idxGen = 1
    /\ idxStructGen = 1
    /\ readerPhase = "idle"
    /\ readerScanGen = 1
    /\ readerResultStale = FALSE
    /\ uafFinalize = FALSE
    /\ badAppend = FALSE

(* Local insert bumps dbGen only and marks dim dirty via DimIndexTracker. *)
LocalInsert ==
    /\ dbOpen
    /\ dbGen < MaxGen
    /\ readerPhase \in {"idle", "done", "holding_stmt_unlocked"}
    /\ dbGen' = dbGen + 1
    /\ dimDirty' = TRUE
    /\ dimReady' = IF ClearReadyOnDirty THEN FALSE ELSE dimReady
    /\ UNCHANGED <<dbOpen, dbStructGen, idxGen, idxStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

(* Local update or delete bumps both dbGen and dbStructGen and marks dim dirty. *)
LocalStructuralWrite ==
    /\ dbOpen
    /\ dbGen < MaxGen
    /\ readerPhase \in {"idle", "done", "holding_stmt_unlocked"}
    /\ dbGen' = dbGen + 1
    /\ dbStructGen' = dbStructGen + 1
    /\ dimDirty' = TRUE
    /\ dimReady' = IF ClearReadyOnDirty THEN FALSE ELSE dimReady
    /\ UNCHANGED <<dbOpen, idxGen, idxStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

(* External SQLite connection commits a write without acquiring this backend's mutex_. *)
ExternalWriterCommit ==
    /\ dbOpen
    /\ dbGen < MaxGen
    /\ dbGen' = dbGen + 1
    /\ dbStructGen' = dbStructGen + 1
    /\ UNCHANGED <<dbOpen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

(* Full rebuild under unique_lock: brings idxGen and idxStructGen up to current db. *)
RebuildIndex ==
    /\ dbOpen
    /\ readerPhase \in {"idle", "done", "holding_stmt_unlocked"}
    /\ dimDirty \/ ~dimReady \/ idxGen # dbGen
    /\ idxGen' = dbGen
    /\ idxStructGen' = dbStructGen
    /\ dimReady' = TRUE
    /\ dimDirty' = FALSE
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

(* Incremental append under unique_lock: only valid when structural gen matches. *)
IncrementalAppend ==
    /\ dbOpen
    /\ readerPhase \in {"idle", "done", "holding_stmt_unlocked"}
    /\ idxGen < dbGen
    /\ IF CheckStructGen
       THEN /\ idxStructGen = dbStructGen
            /\ idxGen' = dbGen
            /\ dimReady' = TRUE
            /\ dimDirty' = FALSE
            /\ UNCHANGED badAppend
       ELSE /\ idxGen' = dbGen
            /\ dimReady' = TRUE
            /\ dimDirty' = FALSE
            /\ badAppend' = (badAppend \/ (idxStructGen # dbStructGen))
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen, idxStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize>>

(* Reader starts PQ scan under shared_lock after verifying ready & current gen. *)
ReaderStartPqScan ==
    /\ dbOpen
    /\ readerPhase \in {"idle", "done"}
    /\ dimReady
    /\ ~dimDirty
    /\ idxGen = dbGen
    /\ readerPhase' = "scanning_pq"
    /\ readerScanGen' = idxGen
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerResultStale, uafFinalize, badAppend>>

(* Reader finishes PQ scan: return-boundary generation check linearizes or falls back. *)
ReaderFinishPqScan ==
    /\ dbOpen
    /\ readerPhase = "scanning_pq"
    /\ IF CheckGenAtReturn
       THEN /\ readerResultStale' = readerResultStale \* exact fallback if readerScanGen # dbGen
            /\ readerPhase' = "done"
       ELSE /\ readerResultStale' = (readerResultStale \/ (readerScanGen # dbGen))
            /\ readerPhase' = "done"
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerScanGen, uafFinalize, badAppend>>

(* Reader runs a local-statement query (e.g., searchEntities / getDocumentLevelVectorsAll). *)
ReaderLocalStmtQuery ==
    /\ dbOpen
    /\ readerPhase \in {"idle", "done"}
    /\ IF FinalizeUnderLock
       THEN readerPhase' = "done"                  \* finalized before releasing shared_lock
       ELSE readerPhase' = "holding_stmt_unlocked" \* buggy: unlocked before sqlite3_finalize
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerScanGen, readerResultStale, uafFinalize, badAppend>>

(* Deferred finalize of an unlocked local statement. *)
ReaderDeferredFinalize ==
    /\ readerPhase = "holding_stmt_unlocked"
    /\ uafFinalize' = (uafFinalize \/ ~dbOpen)
    /\ readerPhase' = "done"
    /\ UNCHANGED <<dbOpen, dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerScanGen, readerResultStale, badAppend>>

(* Backend close() acquires unique_lock (so no active shared_lock reader, i.e. not scanning_pq). *)
CloseBackend ==
    /\ dbOpen
    /\ readerPhase # "scanning_pq"
    /\ dbOpen' = FALSE
    /\ UNCHANGED <<dbGen, dbStructGen, dimReady, dimDirty, idxGen, idxStructGen,
                   readerPhase, readerScanGen, readerResultStale, uafFinalize, badAppend>>

Next ==
    \/ LocalInsert
    \/ LocalStructuralWrite
    \/ ExternalWriterCommit
    \/ RebuildIndex
    \/ IncrementalAppend
    \/ ReaderStartPqScan
    \/ ReaderFinishPqScan
    \/ ReaderLocalStmtQuery
    \/ ReaderDeferredFinalize
    \/ CloseBackend

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ dbOpen \in BOOLEAN
    /\ dbGen \in 1..MaxGen
    /\ dbStructGen \in 1..MaxGen
    /\ dimReady \in BOOLEAN
    /\ dimDirty \in BOOLEAN
    /\ idxGen \in 1..MaxGen
    /\ idxStructGen \in 1..MaxGen
    /\ readerPhase \in {"idle", "scanning_pq", "holding_stmt_unlocked", "done"}
    /\ readerScanGen \in 1..MaxGen
    /\ readerResultStale \in BOOLEAN
    /\ uafFinalize \in BOOLEAN
    /\ badAppend \in BOOLEAN

ReadyDirtyDisjoint == ~(dimReady /\ dimDirty)
NoStalePqResult == ~readerResultStale
NoUseAfterFreeFinalize == ~uafFinalize
NoAppendAfterStructuralMutation == ~badAppend

================================================================================
