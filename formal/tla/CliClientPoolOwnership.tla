----------------------- MODULE CliClientPoolOwnership -----------------------
\* Formal safety model for YAMS DaemonClientPool & Lease ownership:
\*   1. Shared State ownership prevents UAF when pool is replaced/shut down while a Lease is live
\*   2. Pruner never evicts an in-use entry and never shrinks below min_clients
\*   3. Lease move/release is single-shot (no double release or negative busy count)
\*   4. Pruner blocks on cv.wait when entries <= min_clients (no idle 10 Hz busy-spin)

EXTENDS Naturals

CONSTANTS
    SharedStatePtr,   \* TRUE: Lease holds shared_ptr<State>; FALSE: raw DaemonClientPool*
    GuardInUsePrune,  \* TRUE: pruner checks ~in_use before evicting
    ClearOnRelease,   \* TRUE: Lease clears ownership on release/move
    EventDrivenPrune  \* TRUE: pruner blocks when entries <= min_clients

VARIABLES
    poolAlive,        \* TRUE while owning DaemonClientPool exists
    stateAlive,       \* TRUE while State object is alive (poolAlive \/ leaseCount > 0 if SharedStatePtr)
    entries,          \* number of entries in pool (0..2)
    inUse,            \* number of entries marked in_use (0..2)
    leaseAlive,       \* number of live Lease handles (0..2)
    uafFault,         \* TRUE if Lease::release touched destroyed State
    prunedInUse,      \* TRUE if pruner evicted an in-use entry
    doubleRelease,    \* TRUE if release ran with inUse = 0
    idleWakeCount     \* number of idle pruner wakeups when entries <= 1

vars == <<poolAlive, stateAlive, entries, inUse, leaseAlive,
          uafFault, prunedInUse, doubleRelease, idleWakeCount>>

MinClients == 1
MaxClients == 2

Init ==
    /\ poolAlive = TRUE
    /\ stateAlive = TRUE
    /\ entries = 1
    /\ inUse = 0
    /\ leaseAlive = 0
    /\ uafFault = FALSE
    /\ prunedInUse = FALSE
    /\ doubleRelease = FALSE
    /\ idleWakeCount = 0

Acquire ==
    /\ poolAlive
    /\ leaseAlive < MaxClients
    /\ IF inUse < entries THEN
           /\ inUse' = inUse + 1
           /\ entries' = entries
       ELSE IF entries < MaxClients THEN
           /\ entries' = entries + 1
           /\ inUse' = inUse + 1
       ELSE FALSE
    /\ leaseAlive' = leaseAlive + 1
    /\ UNCHANGED <<poolAlive, stateAlive, uafFault, prunedInUse, doubleRelease, idleWakeCount>>

ReleaseLease ==
    /\ leaseAlive > 0
    /\ IF ~stateAlive THEN
           /\ uafFault' = TRUE
           /\ inUse' = inUse
           /\ leaseAlive' = leaseAlive - 1
           /\ stateAlive' = stateAlive
           /\ doubleRelease' = doubleRelease
       ELSE IF inUse = 0 THEN
           /\ doubleRelease' = TRUE
           /\ uafFault' = uafFault
           /\ inUse' = 0
           /\ leaseAlive' = leaseAlive - 1
           /\ stateAlive' = IF SharedStatePtr THEN (poolAlive \/ (leaseAlive - 1 > 0)) ELSE poolAlive
       ELSE
           /\ uafFault' = uafFault
           /\ doubleRelease' = doubleRelease
           /\ inUse' = inUse - 1
           /\ leaseAlive' = IF ClearOnRelease THEN leaseAlive - 1 ELSE leaseAlive
           /\ stateAlive' = IF SharedStatePtr
                            THEN (poolAlive \/ ((IF ClearOnRelease THEN leaseAlive - 1 ELSE leaseAlive) > 0))
                            ELSE poolAlive
    /\ UNCHANGED <<poolAlive, entries, prunedInUse, idleWakeCount>>

ShutdownOrReplacePool ==
    /\ poolAlive
    /\ poolAlive' = FALSE
    /\ stateAlive' = IF SharedStatePtr THEN (leaseAlive > 0) ELSE FALSE
    /\ UNCHANGED <<entries, inUse, leaseAlive, uafFault, prunedInUse, doubleRelease, idleWakeCount>>

PruneStep ==
    /\ poolAlive
    /\ IF entries > MinClients THEN
           IF GuardInUsePrune THEN
               /\ entries > inUse
               /\ entries' = entries - 1
               /\ prunedInUse' = prunedInUse
               /\ idleWakeCount' = idleWakeCount
           ELSE
               /\ entries' = entries - 1
               /\ prunedInUse' = (prunedInUse \/ (entries - 1 < inUse))
               /\ idleWakeCount' = idleWakeCount
       ELSE
           /\ ~EventDrivenPrune
           /\ idleWakeCount < 2
           /\ idleWakeCount' = idleWakeCount + 1
           /\ entries' = entries
           /\ prunedInUse' = prunedInUse
    /\ UNCHANGED <<poolAlive, stateAlive, inUse, leaseAlive, uafFault, doubleRelease>>

Done == UNCHANGED vars

Next ==
    \/ Acquire
    \/ ReleaseLease
    \/ ShutdownOrReplacePool
    \/ PruneStep
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---
NoUseAfterFreeOnPoolReplace == ~uafFault
NoPruneWhileInUse == ~prunedInUse
NoDoubleReleaseOrNegativeBusy == ~doubleRelease
NoIdleBusySpin == idleWakeCount = 0

=============================================================================
