-------------------------- MODULE StorageGcReplace --------------------------
(***************************************************************************)
(* Concurrent storage compression replaceIfExists vs GC removal, and       *)
(* ReferenceCounter transaction generation vs restore/rebuild swap.        *)
(*                                                                         *)
(* Line references are to origin/experimental 659a2e4ea (2026-12-14).      *)
(*   SE  src/storage/storage_engine.cpp                                    *)
(*   CSE src/storage/compressed_storage_engine.cpp                         *)
(*   GC  src/storage/garbage_collector.cpp                                 *)
(*   RC  src/storage/reference_counter.cpp                                 *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    AtomicReplaceIfExists, \* TRUE: per-hash write lock guards exists+write (SE:844-865).
                           \* FALSE: separate exists() then replace() allows GC remove in between.
    CheckDbGeneration,     \* TRUE: Transaction::commit checks dbGeneration_ (RC:1297-1300).
                           \* FALSE: stale transaction commits against restored/rebuilt DB.
    CheckSidecarRemoval    \* TRUE: abort swap if stale WAL/SHM sidecar cannot be removed (GC:683-695,
                           \*       RC:1938-1949). FALSE: swap proceeds with stale WAL present.

ASSUME AtomicReplaceIfExists \in BOOLEAN
    /\ CheckDbGeneration \in BOOLEAN
    /\ CheckSidecarRemoval \in BOOLEAN

MaxGen == 2

VARIABLES
    blockOnDisk,      \* BOOLEAN: block currently present on disk
    gcDeleted,        \* BOOLEAN: GC has removed this block
    compState,        \* {"Idle", "CheckedExists", "Done"}: background compression worker
    resurrected,      \* BOOLEAN: history flag if GC-deleted block reappeared on disk
    dbGen,            \* 1..MaxGen: current ReferenceCounter dbGeneration_
    txState,          \* {"None", "Open", "Committed", "Aborted"}: concurrent RC transaction
    txGen,            \* 0..MaxGen: dbGeneration_ captured when tx opened
    staleTxCommitted, \* BOOLEAN: history flag if tx committed with txGen < dbGen
    walPresent,       \* BOOLEAN: stale WAL/SHM sidecar currently exists on disk
    walRemovable,     \* BOOLEAN: whether sidecar unlink succeeds (models lock/perm failure)
    staleWalReplayed  \* BOOLEAN: history flag if DB reopened after swap with stale WAL present

vars == <<blockOnDisk, gcDeleted, compState, resurrected, dbGen, txState, txGen,
          staleTxCommitted, walPresent, walRemovable, staleWalReplayed>>

TypeOK ==
    /\ {blockOnDisk, gcDeleted, resurrected, staleTxCommitted,
        walPresent, walRemovable, staleWalReplayed} \subseteq BOOLEAN
    /\ compState \in {"Idle", "CheckedExists", "Done"}
    /\ dbGen \in 1..MaxGen
    /\ txState \in {"None", "Open", "Committed", "Aborted"}
    /\ txGen \in 0..MaxGen

Init ==
    /\ blockOnDisk = TRUE
    /\ gcDeleted = FALSE
    /\ compState = "Idle"
    /\ resurrected = FALSE
    /\ dbGen = 1
    /\ txState = "None"
    /\ txGen = 0
    /\ staleTxCommitted = FALSE
    /\ walPresent = TRUE
    /\ walRemovable \in BOOLEAN
    /\ staleWalReplayed = FALSE

-----------------------------------------------------------------------------
(* StorageEngine::replaceIfExists vs GarbageCollector::remove (SE:844-865). *)

\* Non-atomic step 1: check exists() without holding per-hash lock across write.
CompressCheckExists ==
    /\ ~AtomicReplaceIfExists
    /\ compState = "Idle"
    /\ blockOnDisk = TRUE
    /\ compState' = "CheckedExists"
    /\ UNCHANGED <<blockOnDisk, gcDeleted, resurrected, dbGen, txState, txGen,
                   staleTxCommitted, walPresent, walRemovable, staleWalReplayed>>

\* Non-atomic step 2: write compressed block after earlier exists() check.
CompressWriteUnchecked ==
    /\ ~AtomicReplaceIfExists
    /\ compState = "CheckedExists"
    /\ blockOnDisk' = TRUE
    /\ compState' = "Done"
    /\ resurrected' = (resurrected \/ gcDeleted)
    /\ UNCHANGED <<gcDeleted, dbGen, txState, txGen, staleTxCommitted,
                   walPresent, walRemovable, staleWalReplayed>>

\* Atomic replaceIfExists under per-hash mutex: checks exists and writes in one step.
CompressAtomicReplace ==
    /\ AtomicReplaceIfExists
    /\ compState = "Idle"
    /\ IF blockOnDisk
       THEN /\ blockOnDisk' = TRUE
            /\ compState' = "Done"
            /\ resurrected' = (resurrected \/ gcDeleted)
       ELSE /\ blockOnDisk' = FALSE
            /\ compState' = "Done"
            /\ resurrected' = resurrected
    /\ UNCHANGED <<gcDeleted, dbGen, txState, txGen, staleTxCommitted,
                   walPresent, walRemovable, staleWalReplayed>>

GcRemoveBlock ==
    /\ blockOnDisk = TRUE
    /\ ~gcDeleted
    /\ blockOnDisk' = FALSE
    /\ gcDeleted' = TRUE
    /\ UNCHANGED <<compState, resurrected, dbGen, txState, txGen,
                   staleTxCommitted, walPresent, walRemovable, staleWalReplayed>>

-----------------------------------------------------------------------------
(* ReferenceCounter Transaction vs restore/rebuild (RC:1281-1305, 1910-1960).*)

BeginTx ==
    /\ txState = "None"
    /\ txState' = "Open"
    /\ txGen' = dbGen
    /\ UNCHANGED <<blockOnDisk, gcDeleted, compState, resurrected, dbGen,
                   staleTxCommitted, walPresent, walRemovable, staleWalReplayed>>

CommitTx ==
    /\ txState = "Open"
    /\ IF CheckDbGeneration /\ txGen # dbGen
       THEN /\ txState' = "Aborted"
            /\ staleTxCommitted' = staleTxCommitted
       ELSE /\ txState' = "Committed"
            /\ staleTxCommitted' = (staleTxCommitted \/ (txGen # dbGen))
    /\ UNCHANGED <<blockOnDisk, gcDeleted, compState, resurrected, dbGen, txGen,
                   walPresent, walRemovable, staleWalReplayed>>

RestoreOrRebuildSwap ==
    /\ dbGen < MaxGen
    /\ LET walAfterUnlink == IF walRemovable THEN FALSE ELSE walPresent
       IN IF CheckSidecarRemoval /\ walAfterUnlink
          THEN \* Sidecar could not be removed: abort swap before renaming/reopening DB.
               UNCHANGED vars
          ELSE /\ dbGen' = dbGen + 1
               /\ walPresent' = walAfterUnlink
               /\ staleWalReplayed' = (staleWalReplayed \/ walAfterUnlink)
               /\ UNCHANGED <<blockOnDisk, gcDeleted, compState, resurrected,
                              txState, txGen, staleTxCommitted, walRemovable>>

\* Terminal stuttering once all modeled operations have completed (or swap aborted).
Quiesce ==
    /\ compState = "Done"
    /\ (gcDeleted \/ ~blockOnDisk)
    /\ txState \in {"Committed", "Aborted"}
    /\ (dbGen = MaxGen \/ (CheckSidecarRemoval /\ walPresent /\ ~walRemovable))
    /\ UNCHANGED vars

Next ==
    \/ CompressCheckExists
    \/ CompressWriteUnchecked
    \/ CompressAtomicReplace
    \/ GcRemoveBlock
    \/ BeginTx
    \/ CommitTx
    \/ RestoreOrRebuildSwap
    \/ Quiesce

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety invariants.                                                       *)

NoBlockResurrection == ~resurrected
NoStaleTxCommit == ~staleTxCommitted
NoStaleWalReplay == ~staleWalReplayed

=============================================================================
