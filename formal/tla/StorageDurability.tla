---- MODULE StorageDurability ----
EXTENDS Naturals, FiniteSets

\* Formal model of YAMS memory-to-disk durability, tick-based compressed pack flushing,
\* crash recovery, and orphan-chunk GC across three storage strategies:
\*   - "group_commit_wal": Option B (compress in RAM -> group-commit fsynced WAL -> refs/meta -> ACK
\*                                   -> background tick seals WAL into immutable pack segment)
\*   - "tick_barrier":     Option C (compress in RAM -> tick flushes slab to pack + fsync
\*                                   -> barrier releases refs/meta commit -> ACK)
\*   - "naive_writeback":  Option A (negative control: compress in RAM -> refs/meta + ACK before
\*                                   tick flush; violates NoSilentLossOfAcked / NoDanglingCommittedMeta)
\*
\* Also models refs.db drift vs RepairService::cleanOrphanedChunks (CheckYamsDbInGc).

CONSTANTS
    Objects,          \* e.g. {1, 2}
    Mode,             \* "group_commit_wal" | "tick_barrier" | "naive_writeback"
    CheckYamsDbInGc   \* TRUE (fixed cleanOrphanedChunks checks yams.db) | FALSE (legacy bug)

VARIABLES
    memSlab,          \* SUBSET Objects: volatile compressed staging buffer in RAM (lost on crash)
    walDisk,          \* SUBSET Objects: fsynced group-commit WAL records on disk
    packDisk,         \* SUBSET Objects: fsynced immutable .pack segments on disk
    refsDisk,         \* SUBSET Objects: durable refs.db ref_count > 0 set
    metaDisk,         \* SUBSET Objects: durable yams.db documents set
    acked,            \* SUBSET Objects: objects acknowledged as stored to caller
    crashed           \* BOOLEAN: TRUE while process is crashed before recovery replay

vars == <<memSlab, walDisk, packDisk, refsDisk, metaDisk, acked, crashed>>

DurableBytes == walDisk \cup packDisk

Init ==
    /\ memSlab = {}
    /\ walDisk = {}
    /\ packDisk = {}
    /\ refsDisk = {}
    /\ metaDisk = {}
    /\ acked = {}
    /\ crashed = FALSE

\* 1. Stage compressed payload into volatile in-memory slab.
StageInMemory(o) ==
    /\ ~crashed
    /\ o \notin memSlab
    /\ o \notin DurableBytes
    /\ memSlab' = memSlab \cup {o}
    /\ UNCHANGED <<walDisk, packDisk, refsDisk, metaDisk, acked, crashed>>

\* 2a. Option B (Group-Commit WAL): coalesced fsync of staged batch to sequential WAL on disk.
GroupCommitWal ==
    /\ ~crashed
    /\ Mode = "group_commit_wal"
    /\ memSlab /= {}
    /\ walDisk' = walDisk \cup memSlab
    /\ memSlab' = {}
    /\ UNCHANGED <<packDisk, refsDisk, metaDisk, acked, crashed>>

\* 2b. Background tick seals durable WAL segment into immutable .pack segment, then truncates WAL.
SealWalToPack ==
    /\ ~crashed
    /\ Mode = "group_commit_wal"
    /\ walDisk /= {}
    /\ packDisk' = packDisk \cup walDisk
    /\ walDisk' = {}
    /\ UNCHANGED <<memSlab, refsDisk, metaDisk, acked, crashed>>

\* 2c. Option C (Tick-Barrier) / Option A (Naive Write-Back): periodic tick flushes memSlab to .pack.
TickFlushSlabToPack ==
    /\ ~crashed
    /\ Mode \in {"tick_barrier", "naive_writeback"}
    /\ memSlab /= {}
    /\ packDisk' = packDisk \cup memSlab
    /\ memSlab' = {}
    /\ UNCHANGED <<walDisk, refsDisk, metaDisk, acked, crashed>>

\* 3. Commit refs.db + yams.db and ACK caller.
\*    - group_commit_wal: requires o \in DurableBytes (already fsynced in WAL or pack).
\*    - tick_barrier:     requires o \in packDisk (barrier waits for tick flush).
\*    - naive_writeback:  allows commit while o is still only in volatile memSlab!
CommitMetaAndAck(o) ==
    /\ ~crashed
    /\ o \notin acked
    /\ CASE Mode = "group_commit_wal" -> o \in DurableBytes
         [] Mode = "tick_barrier"     -> o \in packDisk
         [] Mode = "naive_writeback"  -> (o \in memSlab \/ o \in packDisk)
    /\ refsDisk' = refsDisk \cup {o}
    /\ metaDisk' = metaDisk \cup {o}
    /\ acked' = acked \cup {o}
    /\ UNCHANGED <<memSlab, walDisk, packDisk, crashed>>

\* 4. Simulate refs.db drift (e.g. legacy unmanifested direct blob missing from refs.db).
RefsDrift(o) ==
    /\ ~crashed
    /\ o \in refsDisk
    /\ refsDisk' = refsDisk \ {o}
    /\ UNCHANGED <<memSlab, walDisk, packDisk, metaDisk, acked, crashed>>

\* 5. RepairService::cleanOrphanedChunks deletes durable objects not in the referenced root set.
\*    When CheckYamsDbInGc = TRUE, root set = refsDisk \cup metaDisk.
\*    When CheckYamsDbInGc = FALSE (legacy bug), root set = refsDisk only!
GcCleanOrphan(o) ==
    /\ ~crashed
    /\ o \in packDisk
    /\ o \notin refsDisk
    /\ (CheckYamsDbInGc => (o \notin metaDisk))
    /\ packDisk' = packDisk \ {o}
    /\ UNCHANGED <<memSlab, walDisk, refsDisk, metaDisk, acked, crashed>>

\* 6. Arbitrary SIGKILL / power-loss crash: wipes volatile memSlab, preserves fsynced disk state.
Crash ==
    /\ ~crashed
    /\ crashed' = TRUE
    /\ memSlab' = {}
    /\ UNCHANGED <<walDisk, packDisk, refsDisk, metaDisk, acked>>

\* 7. Recovery on restart: replays unsealed walDisk into packDisk and resumes operation.
Recover ==
    /\ crashed
    /\ crashed' = FALSE
    /\ packDisk' = packDisk \cup walDisk
    /\ walDisk' = {}
    /\ UNCHANGED <<memSlab, refsDisk, metaDisk, acked>>

Next ==
    \/ \E o \in Objects : StageInMemory(o)
    \/ GroupCommitWal
    \/ SealWalToPack
    \/ TickFlushSlabToPack
    \/ \E o \in Objects : CommitMetaAndAck(o)
    \/ \E o \in Objects : RefsDrift(o)
    \/ \E o \in Objects : GcCleanOrphan(o)
    \/ Crash
    \/ Recover

\* Safety Invariant 1 (RPO = 0): Every ACKed object has durable bytes on disk (even after crash).
NoSilentLossOfAcked ==
    \A o \in acked : o \in DurableBytes

\* Safety Invariant 2 (Cross-store consistency): Every committed yams.db row has durable bytes.
NoDanglingCommittedMeta ==
    \A o \in metaDisk : o \in DurableBytes

Spec == Init /\ [][Next]_vars

====
