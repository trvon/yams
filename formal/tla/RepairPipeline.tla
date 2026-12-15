---------------------------- MODULE RepairPipeline ----------------------------
(*
 * Formal model of YAMS RepairService concurrency, admission, scan cursor, and
 * bounded shutdown drain.
 *
 * Models:
 *   1. Exclusive repair gate (`repairInProgress_`) shared between on-demand
 *      RPC repairs (`executeRepair` / `executeRepairAsync`) and background
 *      maintenance batches (`pathTreeRepair` / `vectorVacuum`).
 *   2. ResourceGovernor pressure admission for deferrable background work.
 *   3. RepairScanCursor bounded retry sweeps (`retries <= MaxRetries`).
 *   4. Bounded shutdown drain (`stop()` returns only when active repairs,
 *      background maintenance, and startup scans have all drained).
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxRetries,          \* RepairScanCursor::kMaxRetrySweeps (e.g. 2)
    SkipGateCheck,       \* Mutation: maintenance ignores repairInProgress_ gate
    SkipPressureCheck,   \* Mutation: maintenance ignores ResourceGovernor pressure
    SkipStopDrain        \* Mutation: stop() returns while active work remains

VARIABLES
    gateHolder,          \* "none" | "rpc" | "maint"
    rpcActive,           \* 0..1 active on-demand repair execution
    maintActive,         \* 0..1 active background maintenance batch
    scanActive,          \* 0..1 active startup repair scan
    pressure,            \* "normal" | "critical"
    retries,             \* 0..MaxRetries retry sweeps performed
    stopRequested,       \* BOOLEAN: stop() called
    stopReturned,        \* BOOLEAN: stop() returned to caller
    maintStartedCritical \* BOOLEAN: maintenance started under critical pressure

vars == <<gateHolder, rpcActive, maintActive, scanActive,
          pressure, retries, stopRequested, stopReturned, maintStartedCritical>>

TypeInvariant ==
    /\ gateHolder \in {"none", "rpc", "maint"}
    /\ rpcActive \in 0..1
    /\ maintActive \in 0..1
    /\ scanActive \in 0..1
    /\ pressure \in {"normal", "critical"}
    /\ retries \in 0..MaxRetries
    /\ stopRequested \in BOOLEAN
    /\ stopReturned \in BOOLEAN
    /\ maintStartedCritical \in BOOLEAN

Init ==
    /\ gateHolder = "none"
    /\ rpcActive = 0
    /\ maintActive = 0
    /\ scanActive = 0
    /\ pressure = "normal"
    /\ retries = 0
    /\ stopRequested = FALSE
    /\ stopReturned = FALSE
    /\ maintStartedCritical = FALSE

SetPressure(p) ==
    /\ pressure' = p
    /\ UNCHANGED <<gateHolder, rpcActive, maintActive, scanActive,
                   retries, stopRequested, stopReturned, maintStartedCritical>>

StartRpcRepair ==
    /\ ~stopRequested
    /\ rpcActive = 0
    /\ gateHolder = "none"
    /\ gateHolder' = "rpc"
    /\ rpcActive' = 1
    /\ UNCHANGED <<maintActive, scanActive, pressure, retries,
                   stopRequested, stopReturned, maintStartedCritical>>

FinishRpcRepair ==
    /\ rpcActive = 1
    /\ rpcActive' = 0
    /\ gateHolder' = IF gateHolder = "rpc" THEN "none" ELSE gateHolder
    /\ UNCHANGED <<maintActive, scanActive, pressure, retries,
                   stopRequested, stopReturned, maintStartedCritical>>

StartMaintenance ==
    /\ ~stopRequested
    /\ maintActive = 0
    /\ (SkipPressureCheck \/ pressure = "normal")
    /\ (SkipGateCheck \/ gateHolder = "none")
    /\ maintActive' = 1
    /\ gateHolder' = IF SkipGateCheck /\ gateHolder = "rpc" THEN "rpc" ELSE "maint"
    /\ maintStartedCritical' = (maintStartedCritical \/ pressure = "critical")
    /\ UNCHANGED <<rpcActive, scanActive, pressure, retries, stopRequested, stopReturned>>

FinishMaintenance ==
    /\ maintActive = 1
    /\ maintActive' = 0
    /\ gateHolder' = IF gateHolder = "maint" THEN "none" ELSE gateHolder
    /\ UNCHANGED <<rpcActive, scanActive, pressure, retries,
                   stopRequested, stopReturned, maintStartedCritical>>

StartScan ==
    /\ ~stopRequested
    /\ scanActive = 0
    /\ retries < MaxRetries
    /\ (SkipPressureCheck \/ pressure = "normal")
    /\ scanActive' = 1
    /\ UNCHANGED <<gateHolder, rpcActive, maintActive, pressure, retries,
                   stopRequested, stopReturned, maintStartedCritical>>

FinishScan ==
    /\ scanActive = 1
    /\ scanActive' = 0
    /\ retries' = IF retries < MaxRetries THEN retries + 1 ELSE retries
    /\ UNCHANGED <<gateHolder, rpcActive, maintActive, pressure,
                   stopRequested, stopReturned, maintStartedCritical>>

RequestStop ==
    /\ ~stopRequested
    /\ stopRequested' = TRUE
    /\ UNCHANGED <<gateHolder, rpcActive, maintActive, scanActive,
                   pressure, retries, stopReturned, maintStartedCritical>>

CompleteStop ==
    /\ stopRequested
    /\ ~stopReturned
    /\ (SkipStopDrain \/ (rpcActive = 0 /\ maintActive = 0 /\ scanActive = 0))
    /\ stopReturned' = TRUE
    /\ UNCHANGED <<gateHolder, rpcActive, maintActive, scanActive,
                   pressure, retries, stopRequested, maintStartedCritical>>

Next ==
    \/ \E p \in {"normal", "critical"} : SetPressure(p)
    \/ StartRpcRepair
    \/ FinishRpcRepair
    \/ StartMaintenance
    \/ FinishMaintenance
    \/ StartScan
    \/ FinishScan
    \/ RequestStop
    \/ CompleteStop

Spec == Init /\ [][Next]_vars

(* ── Safety Invariants ── *)

GateMutex ==
    ~(rpcActive = 1 /\ maintActive = 1)

NoMaintenanceUnderPressure ==
    ~maintStartedCritical

BoundedRetrySweeps ==
    retries <= MaxRetries

NoWorkAfterStopReturns ==
    stopReturned => (rpcActive = 0 /\ maintActive = 0 /\ scanActive = 0)

=============================================================================
