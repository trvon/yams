---------------------- MODULE TuneAdvisorEnvSnapshot ----------------------
EXTENDS Naturals, FiniteSets

(*
 * Formal model for lock-free TuneAdvisor compatibility-environment snapshot
 * publication and concurrent lock-free reads.
 *
 * State encoding:
 *   state = 0 (UNINIT)    : snapshot not yet initialized
 *   state = 1 (EMPTY)     : published snapshot is empty (fast-path return nullptr)
 *   state = 2 (POPULATED) : published snapshot has >= 1 YAMS_* entries
 *
 * Publication protocol (release-acquire):
 *   1. Build immutable snapshot (gen', nonEmpty')
 *   2. AtomicSharedPtr::store(snap')          (release)
 *   3. state.store(nonEmpty' ? 2 : 1)         (release)
 *
 * Reader protocol (lock-free):
 *   1. s <- state.load(acquire)
 *   2. If s = 0: slow-path init under mutex
 *   3. If s = 1: return nullptr (fast path, 0 locks, 0 refcount ops)
 *   4. If s = 2: snap <- AtomicSharedPtr::load(acquire); read snap (refcounted)
 *)

CONSTANTS
    Readers,         \* Finite set of concurrent reader threads (e.g. {"r1", "r2"})
    MaxGen,          \* Maximum refresh generation (e.g. 3)
    StoreSnapFirst,  \* TRUE: publish AtomicSharedPtr before state; FALSE: state before snap
    SyncEmptyFlag,   \* TRUE: state=1 only when snap is empty; FALSE: stale state=1 after populated refresh
    UseRefCount,     \* TRUE: reader holds shared_ptr ref while reading; FALSE: raw ptr UAF on refresh
    MonotonicRefresh \* TRUE: refresh strictly advances generation; FALSE: stale overwrite regresses gen

VARIABLES
    state,           \* 0=UNINIT, 1=EMPTY, 2=POPULATED
    pubGen,          \* 0=none, 1..MaxGen
    pubNonEmpty,     \* BOOLEAN: whether published snapshot has entries
    liveGens,        \* Subset of 1..MaxGen whose snapshot memory is still alive
    rState,          \* Function Readers -> {"IDLE", "OBSERVED_STATE", "READING", "DONE"}
    rObservedState,  \* Function Readers -> 0..2
    rHeldGen,        \* Function Readers -> 0..MaxGen (0 = none)
    rUsedFreed,      \* BOOLEAN: reader dereferenced a freed snapshot
    rObservedNull,   \* BOOLEAN: reader saw pubGen=0 after observing state != 0
    rMissedPop,      \* BOOLEAN: reader took EMPTY fast-path while latest published snap was non-empty
                     \*          AND refresh had already completed before reader loaded state
    lastCompletedGen,\* Highest generation whose refresh completed
    genRegressed     \* BOOLEAN: pubGen decreased below lastCompletedGen

vars == <<state, pubGen, pubNonEmpty, liveGens, rState, rObservedState, rHeldGen,
          rUsedFreed, rObservedNull, rMissedPop, lastCompletedGen, genRegressed>>

Init ==
    /\ state = 0
    /\ pubGen = 0
    /\ pubNonEmpty = FALSE
    /\ liveGens = {}
    /\ rState = [r \in Readers |-> "IDLE"]
    /\ rObservedState = [r \in Readers |-> 0]
    /\ rHeldGen = [r \in Readers |-> 0]
    /\ rUsedFreed = FALSE
    /\ rObservedNull = FALSE
    /\ rMissedPop = FALSE
    /\ lastCompletedGen = 0
    /\ genRegressed = FALSE

\* Helper: generations currently pinned by any reader holding a shared_ptr
PinnedGens ==
    IF UseRefCount
    THEN { rHeldGen[r] : r \in { x \in Readers : rHeldGen[x] > 0 } }
    ELSE {}

\* Publish a new immutable snapshot (either lazy init or refreshCompatibilityEnvironmentSnapshot)
Publish(nonEmpty) ==
    /\ lastCompletedGen < MaxGen
    /\ LET nextGen == IF MonotonicRefresh \/ lastCompletedGen < 2
                      THEN lastCompletedGen + 1
                      ELSE lastCompletedGen - 1
           newPubGen == IF StoreSnapFirst THEN nextGen
                        ELSE IF pubGen = 0 THEN 0 ELSE nextGen
           newState == IF nonEmpty THEN 2 ELSE 1
       IN
       /\ pubGen' = newPubGen
       /\ pubNonEmpty' = nonEmpty
       /\ state' = IF StoreSnapFirst
                   THEN IF SyncEmptyFlag THEN newState
                        ELSE IF state = 1 THEN 1 ELSE newState
                   ELSE newState
       /\ liveGens' = ({newPubGen} \ {0}) \cup PinnedGens
       /\ lastCompletedGen' = IF nextGen > lastCompletedGen THEN nextGen ELSE lastCompletedGen
       /\ genRegressed' = (genRegressed \/ (newPubGen > 0 /\ newPubGen < lastCompletedGen))
       /\ UNCHANGED <<rState, rObservedState, rHeldGen, rUsedFreed, rObservedNull, rMissedPop>>

\* Reader step 1: acquire-load state
ReaderLoadState(r) ==
    /\ rState[r] = "IDLE"
    /\ state /= 0
    /\ rState' = [rState EXCEPT ![r] = "OBSERVED_STATE"]
    /\ rObservedState' = [rObservedState EXCEPT ![r] = state]
    /\ IF state = 1 /\ pubNonEmpty THEN
           rMissedPop' = TRUE
       ELSE
           rMissedPop' = rMissedPop
    /\ UNCHANGED <<state, pubGen, pubNonEmpty, liveGens, rHeldGen,
                   rUsedFreed, rObservedNull, lastCompletedGen, genRegressed>>

\* Reader step 2a: EMPTY fast path (no lock, no shared_ptr load)
ReaderFastEmpty(r) ==
    /\ rState[r] = "OBSERVED_STATE"
    /\ rObservedState[r] = 1
    /\ rState' = [rState EXCEPT ![r] = "IDLE"]
    /\ UNCHANGED <<state, pubGen, pubNonEmpty, liveGens, rObservedState, rHeldGen,
                   rUsedFreed, rObservedNull, rMissedPop, lastCompletedGen, genRegressed>>

\* Reader step 2b: POPULATED path: load AtomicSharedPtr
ReaderLoadSnap(r) ==
    /\ rState[r] = "OBSERVED_STATE"
    /\ rObservedState[r] = 2
    /\ IF pubGen = 0 THEN
           /\ rObservedNull' = TRUE
           /\ rState' = [rState EXCEPT ![r] = "IDLE"]
           /\ rHeldGen' = rHeldGen
       ELSE
           /\ rObservedNull' = rObservedNull
           /\ rState' = [rState EXCEPT ![r] = "READING"]
           /\ rHeldGen' = [rHeldGen EXCEPT ![r] = pubGen]
    /\ UNCHANGED <<state, pubGen, pubNonEmpty, liveGens, rObservedState,
                   rUsedFreed, rMissedPop, lastCompletedGen, genRegressed>>

\* Reader step 3: dereference loaded snapshot and release ref
ReaderFinishRead(r) ==
    /\ rState[r] = "READING"
    /\ rUsedFreed' = (rUsedFreed \/ ~(rHeldGen[r] \in liveGens))
    /\ rState' = [rState EXCEPT ![r] = "IDLE"]
    /\ rHeldGen' = [rHeldGen EXCEPT ![r] = 0]
    /\ UNCHANGED <<state, pubGen, pubNonEmpty, liveGens, rObservedState,
                   rObservedNull, rMissedPop, lastCompletedGen, genRegressed>>

Done ==
    /\ lastCompletedGen = MaxGen
    /\ \A r \in Readers : rState[r] = "IDLE"
    /\ UNCHANGED vars

Next ==
    \/ Publish(FALSE)
    \/ Publish(TRUE)
    \/ \E r \in Readers : ReaderLoadState(r)
    \/ \E r \in Readers : ReaderFastEmpty(r)
    \/ \E r \in Readers : ReaderLoadSnap(r)
    \/ \E r \in Readers : ReaderFinishRead(r)
    \/ Done

Spec == Init /\ [][Next]_vars

(* --- Safety Invariants --- *)

NoUseAfterFreeRead == ~rUsedFreed
NoUninitializedRead == ~rObservedNull
NoStaleEmptyFlag == ~rMissedPop
MonotonicRefreshGeneration == ~genRegressed

=============================================================================
