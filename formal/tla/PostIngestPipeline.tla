----------------------- MODULE PostIngestPipeline -----------------------
(***************************************************************************)
(* Clean-room PostIngestQueue + RCU ExtractionRouter concurrency model.    *)
(*                                                                         *)
(* Models:                                                                 *)
(*   1. Event-driven stage loop with cancellable wake signal (replaces     *)
(*      pressure_limited_poller.h fixed-interval polling).                 *)
(*   2. Copy-on-write (RCU) ExtractionRouter table snapshots: workers      *)
(*      acquire an immutable tableVersion without locks while writers      *)
(*      atomically swap a new version on runtime route modification.       *)
(*   3. ResourceGovernor admission + bounded in-flight concurrency cap.    *)
(*   4. Bounded shutdown drain: stop() wakes parked stages, waits until    *)
(*      inFlight = 0, and only then returns.                               *)
(*                                                                         *)
(* Source files:                                                           *)
(*   include/yams/daemon/components/PostIngestQueue.h                      *)
(*   src/daemon/components/PostIngestQueue.cpp                             *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    AtomicRouteSnapshot,    \* TRUE: RCU shared_ptr<const Table> snapshot per dispatch.
                            \* FALSE: worker reads mutable table across two steps (torn read).
    WakeOnEnqueue,          \* TRUE: enqueue cancels/signals parked stage wake timer.
                            \* FALSE: parked stage misses enqueue (lost wakeup).
    CheckGovernorAdmission, \* TRUE: stage checks ResourceGovernor before dispatching batch.
                            \* FALSE: dispatches even under Critical pressure.
    BoundedStopDrain        \* TRUE: stop() drains inFlight = 0 before returning.
                            \* FALSE: stop() returns immediately while work is in flight.

ASSUME /\ AtomicRouteSnapshot \in BOOLEAN
       /\ WakeOnEnqueue \in BOOLEAN
       /\ CheckGovernorAdmission \in BOOLEAN
       /\ BoundedStopDrain \in BOOLEAN

PressureLevels == {"Normal", "Critical"}
MaxTasks == 2
MaxInFlight == 1
MaxRouteVer == 2

VARIABLES
    pressure,               \* PressureLevels: host resource pressure
    queued,                 \* 0..MaxTasks: pending tasks in channel
    enqueuedTotal,          \* 0..MaxTasks: total tasks ever enqueued (bounds state space)
    inFlight,               \* 0..MaxInFlight: currently executing batches
    stageParked,            \* BOOLEAN: stage coroutine is waiting on wake timer
    wakePending,            \* BOOLEAN: wake signal latched for stage coroutine
    routeVersion,           \* 1..MaxRouteVer: current published ExtractionRouter version
    workerRouteVer,         \* 0..MaxRouteVer: version pinned by active worker (0 = none)
    workerStep,             \* {"Idle", "Match", "Execute"}
    stopRequested,          \* BOOLEAN: stop() called
    stopReturned,           \* BOOLEAN: stop() returned to caller
    tornRouteRead,          \* BOOLEAN: history flag if Match and Execute saw different versions
    dispatchedUnderCritical,\* BOOLEAN: history flag if batch started under Critical pressure
    workAfterStop           \* BOOLEAN: history flag if worker ran after stop() returned

vars == <<pressure, queued, enqueuedTotal, inFlight, stageParked, wakePending,
          routeVersion, workerRouteVer, workerStep, stopRequested, stopReturned,
          tornRouteRead, dispatchedUnderCritical, workAfterStop>>

TypeOK ==
    /\ pressure \in PressureLevels
    /\ queued \in 0..MaxTasks
    /\ enqueuedTotal \in 0..MaxTasks
    /\ inFlight \in 0..MaxInFlight
    /\ {stageParked, wakePending, stopRequested, stopReturned,
        tornRouteRead, dispatchedUnderCritical, workAfterStop} \subseteq BOOLEAN
    /\ routeVersion \in 1..MaxRouteVer
    /\ workerRouteVer \in 0..MaxRouteVer
    /\ workerStep \in {"Idle", "Match", "Execute"}

Init ==
    /\ pressure = "Normal"
    /\ queued = 0
    /\ enqueuedTotal = 0
    /\ inFlight = 0
    /\ stageParked = TRUE
    /\ wakePending = FALSE
    /\ routeVersion = 1
    /\ workerRouteVer = 0
    /\ workerStep = "Idle"
    /\ stopRequested = FALSE
    /\ stopReturned = FALSE
    /\ tornRouteRead = FALSE
    /\ dispatchedUnderCritical = FALSE
    /\ workAfterStop = FALSE

-----------------------------------------------------------------------------
(* Environment: host pressure changes & runtime ExtractionRouter updates.   *)

SetPressure(p) ==
    /\ p \in PressureLevels
    /\ p # pressure
    /\ ~stopReturned
    /\ pressure' = p
    \* Recovery from Critical wakes parked stages so queued work resumes.
    /\ wakePending' = IF p = "Normal" /\ queued > 0 THEN TRUE ELSE wakePending
    /\ UNCHANGED <<queued, enqueuedTotal, inFlight, stageParked,
                   routeVersion, workerRouteVer, workerStep, stopRequested,
                   stopReturned, tornRouteRead, dispatchedUnderCritical, workAfterStop>>

UpdateRouteTable ==
    /\ routeVersion < MaxRouteVer
    /\ ~stopReturned
    /\ routeVersion' = routeVersion + 1
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, stageParked, wakePending,
                   workerRouteVer, workerStep, stopRequested, stopReturned,
                   tornRouteRead, dispatchedUnderCritical, workAfterStop>>

-----------------------------------------------------------------------------
(* Producer: enqueue task and signal wake timer.                            *)

Enqueue ==
    /\ enqueuedTotal < MaxTasks
    /\ ~stopRequested
    /\ queued' = queued + 1
    /\ enqueuedTotal' = enqueuedTotal + 1
    /\ wakePending' = IF WakeOnEnqueue THEN TRUE ELSE wakePending
    /\ UNCHANGED <<pressure, inFlight, stageParked, routeVersion, workerRouteVer,
                   workerStep, stopRequested, stopReturned, tornRouteRead,
                   dispatchedUnderCritical, workAfterStop>>

-----------------------------------------------------------------------------
(* Stage coroutine: wake -> check governor -> match routes -> execute.      *)

WakeStage ==
    /\ stageParked
    /\ wakePending
    /\ stageParked' = FALSE
    /\ wakePending' = FALSE
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, routeVersion,
                   workerRouteVer, workerStep, stopRequested, stopReturned,
                   tornRouteRead, dispatchedUnderCritical, workAfterStop>>

ParkStage ==
    /\ ~stageParked
    /\ workerStep = "Idle"
    /\ (queued = 0 \/ (CheckGovernorAdmission /\ pressure = "Critical"))
    /\ ~stopRequested
    /\ stageParked' = TRUE
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, wakePending,
                   routeVersion, workerRouteVer, workerStep, stopRequested,
                   stopReturned, tornRouteRead, dispatchedUnderCritical, workAfterStop>>

DispatchStart ==
    /\ ~stageParked
    /\ ~stopRequested
    /\ workerStep = "Idle"
    /\ queued > 0
    /\ inFlight < MaxInFlight
    /\ (~CheckGovernorAdmission \/ pressure = "Normal")
    /\ queued' = queued - 1
    /\ inFlight' = inFlight + 1
    /\ workerRouteVer' = routeVersion
    /\ workerStep' = "Match"
    /\ dispatchedUnderCritical' = (dispatchedUnderCritical \/ (pressure = "Critical"))
    /\ workAfterStop' = (workAfterStop \/ stopReturned)
    /\ UNCHANGED <<pressure, enqueuedTotal, stageParked, wakePending, routeVersion,
                   stopRequested, stopReturned, tornRouteRead>>

RouteExecute ==
    /\ workerStep = "Match"
    /\ LET observedVer == IF AtomicRouteSnapshot THEN workerRouteVer ELSE routeVersion
       IN  /\ tornRouteRead' = (tornRouteRead \/ (observedVer # workerRouteVer))
           /\ workAfterStop' = (workAfterStop \/ stopReturned)
           /\ workerStep' = "Execute"
           /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, stageParked,
                          wakePending, routeVersion, workerRouteVer, stopRequested,
                          stopReturned, dispatchedUnderCritical>>

CompleteBatch ==
    /\ workerStep = "Execute"
    /\ inFlight' = inFlight - 1
    /\ workerRouteVer' = 0
    /\ workerStep' = "Idle"
    /\ workAfterStop' = (workAfterStop \/ stopReturned)
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, stageParked, wakePending,
                   routeVersion, stopRequested, stopReturned, tornRouteRead,
                   dispatchedUnderCritical>>

-----------------------------------------------------------------------------
(* Shutdown: cancel wake timers, drain in-flight batches, then return.      *)

RequestStop ==
    /\ ~stopRequested
    /\ stopRequested' = TRUE
    /\ wakePending' = TRUE
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, stageParked,
                   routeVersion, workerRouteVer, workerStep, stopReturned,
                   tornRouteRead, dispatchedUnderCritical, workAfterStop>>

FinishStop ==
    /\ stopRequested
    /\ ~stopReturned
    /\ (inFlight = 0 \/ ~BoundedStopDrain)
    /\ stopReturned' = TRUE
    /\ workAfterStop' = (workAfterStop \/ (inFlight > 0))
    /\ UNCHANGED <<pressure, queued, enqueuedTotal, inFlight, stageParked, wakePending,
                   routeVersion, workerRouteVer, workerStep, stopRequested,
                   tornRouteRead, dispatchedUnderCritical>>

Quiesce ==
    /\ stopReturned
    /\ inFlight = 0
    /\ UNCHANGED vars

Next ==
    \/ \E p \in PressureLevels : SetPressure(p)
    \/ UpdateRouteTable
    \/ Enqueue
    \/ WakeStage
    \/ ParkStage
    \/ DispatchStart
    \/ RouteExecute
    \/ CompleteBatch
    \/ RequestStop
    \/ FinishStop
    \/ Quiesce

Fairness ==
    /\ WF_vars(WakeStage)
    /\ WF_vars(DispatchStart)
    /\ WF_vars(RouteExecute)
    /\ WF_vars(CompleteBatch)
    /\ WF_vars(FinishStop)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Safety and liveness properties.                                          *)

InFlightWithinCap == inFlight <= MaxInFlight
NoTornRouteRead == ~tornRouteRead
NoDispatchUnderCritical == ~dispatchedUnderCritical
NoWorkAfterStopReturns == ~workAfterStop

\* Under sustained Normal pressure without stop, every enqueued task drains.
EnqueuedEventuallyDrained ==
    ([](pressure = "Normal" /\ ~stopRequested)) => (queued > 0 ~> queued = 0)

StopEventuallyCompletes ==
    stopRequested ~> (stopReturned /\ inFlight = 0)

=============================================================================
