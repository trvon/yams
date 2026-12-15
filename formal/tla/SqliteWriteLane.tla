--------------------------- MODULE SqliteWriteLane ---------------------------
\* Copyright (c) 2025 YAMS Contributors
\* SPDX-License-Identifier: GPL-3.0-or-later
\*
\* Formal model of YAMS's clean-room metadata write path:
\*   - CoalescedBatchLane<ReqT, ResT> (single-owner dedicated worker thread,
\*     adaptive batch coalescing, per-item fallback, bounded shutdown drain)
\*   - Single-transaction DocumentCommitPipeline (atomic commit of document row,
\*     metadata, document_path_heads, and inline content/FTS5 under BEGIN IMMEDIATE,
\*     with linearizable CAS expectHash checks).

EXTENDS Integers, FiniteSets

CONSTANTS
    Callers,            \* Set of concurrent caller IDs (e.g. {"c1", "c2"})
    CheckCas,           \* TRUE in new design; FALSE in nocascheck mutant
    AtomicCommit,       \* TRUE in new design; FALSE in partialcommit mutant
    WaitForDrainOnStop  \* TRUE in new design; FALSE in nostopdrain mutant

VARIABLES
    callerState,        \* [Callers -> {"idle", "queued", "committed", "conflict", "rejected"}]
    queue,              \* Subset of Callers currently queued in CoalescedBatchLane
    inFlight,           \* Subset of Callers currently executing inside BEGIN IMMEDIATE
    stopping,           \* TRUE once shutdown() has been invoked
    stopped,            \* TRUE once shutdown() has returned
    headOwner,          \* "none" or caller ID that won the CAS path head
    docVisible,         \* Subset of Callers with visible document rows
    pathHeadVisible,    \* Subset of Callers with visible document_path_heads rows
    ftsVisible          \* Subset of Callers with visible inline content/FTS5 rows

vars == <<callerState, queue, inFlight, stopping, stopped, headOwner,
          docVisible, pathHeadVisible, ftsVisible>>

Init ==
    /\ callerState = [c \in Callers |-> "idle"]
    /\ queue = {}
    /\ inFlight = {}
    /\ stopping = FALSE
    /\ stopped = FALSE
    /\ headOwner = "none"
    /\ docVisible = {}
    /\ pathHeadVisible = {}
    /\ ftsVisible = {}

\* Caller submits a CAS-none create request into CoalescedBatchLane.
Submit(c) ==
    /\ callerState[c] = "idle"
    /\ IF stopping
       THEN /\ callerState' = [callerState EXCEPT ![c] = "rejected"]
            /\ UNCHANGED <<queue, inFlight, stopping, stopped, headOwner,
                           docVisible, pathHeadVisible, ftsVisible>>
       ELSE /\ callerState' = [callerState EXCEPT ![c] = "queued"]
            /\ queue' = queue \cup {c}
            /\ UNCHANGED <<inFlight, stopping, stopped, headOwner,
                           docVisible, pathHeadVisible, ftsVisible>>

\* Single-owner lane pops a non-empty coalesced batch (only when no batch is in-flight).
TakeBatch(B) ==
    /\ inFlight = {}
    /\ B \subseteq queue
    /\ B /= {}
    /\ queue' = queue \ B
    /\ inFlight' = B
    /\ UNCHANGED <<callerState, stopping, stopped, headOwner,
                   docVisible, pathHeadVisible, ftsVisible>>

\* Single BEGIN IMMEDIATE transaction commits one winner (if CAS enabled) or all (if mutant).
CommitBatch(winner) ==
    /\ winner \in inFlight
    /\ IF CheckCas /\ headOwner /= "none"
       THEN \* All items in batch see conflict against existing head.
            /\ callerState' = [c \in Callers |->
                                IF c \in inFlight THEN "conflict" ELSE callerState[c]]
            /\ inFlight' = {}
            /\ UNCHANGED <<queue, stopping, stopped, headOwner,
                           docVisible, pathHeadVisible, ftsVisible>>
       ELSE IF AtomicCommit
            THEN \* Single atomic BEGIN IMMEDIATE commit: winner persists doc+head+FTS5 together;
                 \* other batch-mates on the same CAS=none path fail with Conflict.
                 /\ headOwner' = IF CheckCas THEN winner ELSE headOwner
                 /\ docVisible' = docVisible \cup (IF CheckCas THEN {winner} ELSE inFlight)
                 /\ pathHeadVisible' = pathHeadVisible \cup (IF CheckCas THEN {winner} ELSE inFlight)
                 /\ ftsVisible' = ftsVisible \cup (IF CheckCas THEN {winner} ELSE inFlight)
                 /\ callerState' = [c \in Callers |->
                                     IF c = winner THEN "committed"
                                     ELSE IF c \in inFlight
                                          THEN (IF CheckCas THEN "conflict" ELSE "committed")
                                          ELSE callerState[c]]
                 /\ inFlight' = {}
                 /\ UNCHANGED <<queue, stopping, stopped>>
            ELSE \* Mutant: non-atomic commit writes document row without path head / FTS5.
                 /\ headOwner' = winner
                 /\ docVisible' = docVisible \cup {winner}
                 /\ callerState' = [c \in Callers |->
                                     IF c = winner THEN "committed"
                                     ELSE IF c \in inFlight THEN "conflict"
                                     ELSE callerState[c]]
                 /\ inFlight' = {}
                 /\ UNCHANGED <<queue, stopping, stopped, pathHeadVisible, ftsVisible>>

\* Request shutdown() on CoalescedBatchLane.
RequestStop ==
    /\ ~stopping
    /\ stopping' = TRUE
    /\ UNCHANGED <<callerState, queue, inFlight, stopped, headOwner,
                   docVisible, pathHeadVisible, ftsVisible>>

\* Complete shutdown() return.
CompleteStop ==
    /\ stopping
    /\ ~stopped
    /\ (WaitForDrainOnStop => (queue = {} /\ inFlight = {}))
    /\ stopped' = TRUE
    /\ UNCHANGED <<callerState, queue, inFlight, stopping, headOwner,
                   docVisible, pathHeadVisible, ftsVisible>>

\* Terminal stuttering once stopped and all callers have finished.
Done ==
    /\ stopped
    /\ \A c \in Callers : callerState[c] \in {"committed", "conflict", "rejected"}
    /\ UNCHANGED vars

Next ==
    \/ \E c \in Callers : Submit(c)
    \/ \E B \in SUBSET Callers : TakeBatch(B)
    \/ \E w \in Callers : CommitBatch(w)
    \/ RequestStop
    \/ CompleteStop
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---

\* At most one caller wins a CAS expectHash="none" create on the same path.
CasLinearizability ==
    Cardinality({c \in Callers : callerState[c] = "committed"}) <= 1

\* Document row, path head, and inline FTS5 visibility always commit atomically together.
BatchAtomicity ==
    docVisible = pathHeadVisible /\ pathHeadVisible = ftsVisible

\* Bounded shutdown drain: shutdown() never returns while queued or in-flight work remains.
NoActiveWorkAfterStop ==
    stopped => (queue = {} /\ inFlight = {})

=============================================================================
