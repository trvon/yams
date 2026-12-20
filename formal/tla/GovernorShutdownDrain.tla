----------------------- MODULE GovernorShutdownDrain -----------------------
(***************************************************************************)
(* ResourceGovernor admission, pressure-yielding background batches, and   *)
(* bounded shutdown drain.                                                 *)
(*                                                                         *)
(* Models a daemon background worker (e.g. TopologyManager::runRebuild or  *)
(* periodic maintenance) that checks ResourceGovernor admission before     *)
(* starting, re-checks pressure between batches, and drains cleanly before *)
(* stop() returns.                                                         *)
(*                                                                         *)
(* Line references are to origin/experimental 659a2e4ea (2026-12-14).      *)
(*   RG  src/daemon/components/ResourceGovernor.cpp                        *)
(*   TM  src/daemon/components/TopologyManager.cpp                         *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    CheckBetweenBatches, \* TRUE: long job re-checks pressure between batches and yields.
                         \* FALSE: runs remaining batches to completion under Critical pressure.
    BoundedStopDrain     \* TRUE: stop() waits until activeWorkers = 0 before returning.
                         \* FALSE: stop() returns immediately while workers are still active.

ASSUME CheckBetweenBatches \in BOOLEAN /\ BoundedStopDrain \in BOOLEAN

PressureLevels == {"Normal", "Warning", "Critical"}
MaxBatches == 2

VARIABLES
    pressure,          \* PressureLevels: current host memory/CPU pressure
    stopRequested,     \* BOOLEAN: stop() has been invoked
    stopReturned,      \* BOOLEAN: stop() has returned to caller
    workerState,       \* {"Idle", "Running", "Yielded", "Stopped"}
    batchesDone,       \* 0..MaxBatches
    ranUnderCritical,  \* BOOLEAN: history flag if a batch ran under Critical pressure
    activeAfterStop    \* BOOLEAN: history flag if worker ran after stop() returned

vars == <<pressure, stopRequested, stopReturned, workerState, batchesDone,
          ranUnderCritical, activeAfterStop>>

TypeOK ==
    /\ pressure \in PressureLevels
    /\ {stopRequested, stopReturned, ranUnderCritical, activeAfterStop} \subseteq BOOLEAN
    /\ workerState \in {"Idle", "Running", "Yielded", "Stopped"}
    /\ batchesDone \in 0..MaxBatches

Init ==
    /\ pressure = "Normal"
    /\ stopRequested = FALSE
    /\ stopReturned = FALSE
    /\ workerState = "Idle"
    /\ batchesDone = 0
    /\ ranUnderCritical = FALSE
    /\ activeAfterStop = FALSE

-----------------------------------------------------------------------------
(* Host pressure changes (CPU/RAM load spikes and recovers).                *)

SetPressure(p) ==
    /\ p \in PressureLevels
    /\ p # pressure
    /\ ~stopReturned
    /\ pressure' = p
    /\ UNCHANGED <<stopRequested, stopReturned, workerState, batchesDone,
                   ranUnderCritical, activeAfterStop>>

-----------------------------------------------------------------------------
(* Background job admission via ResourceGovernor::admitDeferrable.          *)

AdmitJob ==
    /\ workerState \in {"Idle", "Yielded"}
    /\ ~stopRequested
    /\ batchesDone < MaxBatches
    /\ pressure = "Normal"
    /\ workerState' = "Running"
    /\ UNCHANGED <<pressure, stopRequested, stopReturned, batchesDone,
                   ranUnderCritical, activeAfterStop>>

\* Execute one batch of a multi-batch background job.
RunBatch ==
    /\ workerState = "Running"
    /\ batchesDone < MaxBatches
    /\ IF CheckBetweenBatches /\ (pressure = "Critical" \/ stopRequested)
       THEN /\ workerState' = IF stopRequested THEN "Stopped" ELSE "Yielded"
            /\ UNCHANGED <<pressure, stopRequested, stopReturned, batchesDone,
                           ranUnderCritical, activeAfterStop>>
       ELSE /\ batchesDone' = batchesDone + 1
            /\ ranUnderCritical' = (ranUnderCritical \/ (pressure = "Critical"))
            /\ activeAfterStop' = (activeAfterStop \/ stopReturned)
            /\ workerState' = IF batchesDone + 1 = MaxBatches THEN "Stopped" ELSE "Running"
            /\ UNCHANGED <<pressure, stopRequested, stopReturned>>

-----------------------------------------------------------------------------
(* Shutdown: request stop and wait for bounded drain before returning.      *)

RequestStop ==
    /\ ~stopRequested
    /\ stopRequested' = TRUE
    /\ UNCHANGED <<pressure, stopReturned, workerState, batchesDone,
                   ranUnderCritical, activeAfterStop>>

WorkerExitOnStop ==
    /\ stopRequested
    /\ workerState \in {"Idle", "Yielded"}
    /\ workerState' = "Stopped"
    /\ UNCHANGED <<pressure, stopRequested, stopReturned, batchesDone,
                   ranUnderCritical, activeAfterStop>>

FinishStop ==
    /\ stopRequested
    /\ ~stopReturned
    /\ (workerState = "Stopped" \/ ~BoundedStopDrain)
    /\ stopReturned' = TRUE
    /\ activeAfterStop' = (activeAfterStop \/ (workerState = "Running"))
    /\ UNCHANGED <<pressure, stopRequested, workerState, batchesDone, ranUnderCritical>>

Quiesce ==
    /\ stopReturned
    /\ workerState = "Stopped"
    /\ UNCHANGED vars

Next ==
    \/ \E p \in PressureLevels : SetPressure(p)
    \/ AdmitJob
    \/ RunBatch
    \/ RequestStop
    \/ WorkerExitOnStop
    \/ FinishStop
    \/ Quiesce

Fairness ==
    /\ WF_vars(RunBatch)
    /\ WF_vars(WorkerExitOnStop)
    /\ WF_vars(FinishStop)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Safety and liveness properties.                                          *)

NoBatchUnderCriticalPressure == ~ranUnderCritical
NoWorkAfterStopReturns == ~activeAfterStop
StopEventuallyCompletes == stopRequested ~> (stopReturned /\ workerState = "Stopped")

=============================================================================
