----------------------- MODULE RepairGovernedScan -----------------------
(*
 * Formal safety specification for YAMS RepairService GovernedCorpusScan:
 * - Single-pass host deferral gate conservation per RepairRun
 * - No work or mutation without admission
 * - Bounded mid-scan preemption latency (at most Stride items after halt condition)
 * - Non-silent halt accounting (failed >= 1 and non-empty message on defer/cancel)
 * - Monotonic keyset cursor progress and flush conservation on all exits
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    NumOps,             \* Number of governed operations in a RepairRun (e.g. 2)
    TotalDocs,          \* Corpus size per op (e.g. 4)
    Stride,             \* Governance check stride (e.g. 2)
    BugMultiHostGate,   \* TRUE: allow calling admitDeferrable(RepairScan) per op instead of once
    BugWorkUnadmitted,  \* TRUE: allow processing a doc before admission
    BugSilentHalt,      \* TRUE: allow halting with failed = 0
    BugUnflushedExit    \* TRUE: allow exiting an op with pendingWrites > 0

VARIABLES
    foreground,         \* Whether request is foreground (bypasses host deferral)
    hostAdmitOutcome,   \* 0 = unqueried, 1 = admitted, 2 = deferred
    hostGateCalls,      \* Count of admitDeferrable(RepairScan) calls in this RepairRun
    pressureCritical,   \* Dynamic ResourceGovernor critical/shutdown/cancel trigger
    opIndex,            \* Current op (1..NumOps+1, NumOps+1 = run finished)
    opState,            \* "Idle" | "Running" | "Completed" | "Halted"
    admitted,           \* Whether current op was admitted at entry
    cursorId,           \* Monotonic last doc ID processed (0..TotalDocs)
    processed,          \* Docs processed in current op
    itemsSinceTrigger,  \* Docs processed since pressureCritical became TRUE
    pendingWrites,      \* Unflushed MetadataWriteFacade writes
    failed,             \* Result failed count for current op
    hasMessage,         \* Whether Result message is non-empty
    exitedWithUnflushed \* TRUE if an op exited while pendingWrites > 0

vars == <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
          opIndex, opState, admitted, cursorId, processed, itemsSinceTrigger,
          pendingWrites, failed, hasMessage, exitedWithUnflushed>>

Init ==
    /\ foreground \in {TRUE, FALSE}
    /\ hostAdmitOutcome = 0
    /\ hostGateCalls = 0
    /\ pressureCritical \in {TRUE, FALSE}
    /\ opIndex = 1
    /\ opState = "Idle"
    /\ admitted = FALSE
    /\ cursorId = 0
    /\ processed = 0
    /\ itemsSinceTrigger = 0
    /\ pendingWrites = 0
    /\ failed = 0
    /\ hasMessage = FALSE
    /\ exitedWithUnflushed = FALSE

\* Entry admission gate for current op.
AdmitEntry ==
    /\ opIndex <= NumOps
    /\ opState = "Idle"
    /\ IF pressureCritical
       THEN \* Pressure/shutdown/cancel refuses entry immediately.
            /\ opState' = "Halted"
            /\ admitted' = FALSE
            /\ failed' = IF BugSilentHalt THEN 0 ELSE 1
            /\ hasMessage' = TRUE
            /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                           opIndex, cursorId, processed, itemsSinceTrigger,
                           pendingWrites, exitedWithUnflushed>>
       ELSE IF foreground
       THEN \* Foreground bypasses host deferral gate (0 hostGateCalls).
            /\ opState' = "Running"
            /\ admitted' = TRUE
            /\ failed' = 0
            /\ hasMessage' = FALSE
            /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                           opIndex, cursorId, processed, itemsSinceTrigger,
                           pendingWrites, exitedWithUnflushed>>
       ELSE \* Background: consult hostAdmitOutcome cache (or re-query if BugMultiHostGate).
            \E outcome \in {1, 2} :
                LET needCall == (hostAdmitOutcome = 0) \/ BugMultiHostGate
                    effOutcome == IF needCall THEN outcome ELSE hostAdmitOutcome
                IN /\ hostGateCalls' = IF needCall THEN hostGateCalls + 1 ELSE hostGateCalls
                   /\ hostAdmitOutcome' = effOutcome
                   /\ IF effOutcome = 1
                      THEN /\ opState' = "Running"
                           /\ admitted' = TRUE
                           /\ failed' = 0
                           /\ hasMessage' = FALSE
                      ELSE /\ opState' = "Halted"
                           /\ admitted' = FALSE
                           /\ failed' = IF BugSilentHalt THEN 0 ELSE 1
                           /\ hasMessage' = TRUE
                   /\ UNCHANGED <<foreground, pressureCritical, opIndex, cursorId, processed,
                                  itemsSinceTrigger, pendingWrites, exitedWithUnflushed>>

\* Buggy transition: process an item without entry admission.
ProcessUnadmittedBug ==
    /\ BugWorkUnadmitted
    /\ opIndex <= NumOps
    /\ opState = "Idle"
    /\ processed' = processed + 1
    /\ cursorId' = cursorId + 1
    /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                   opIndex, opState, admitted, itemsSinceTrigger, pendingWrites,
                   failed, hasMessage, exitedWithUnflushed>>

\* Dynamic pressure/cancel/shutdown spike during an active scan.
TriggerMidScanPressure ==
    /\ opState = "Running"
    /\ ~pressureCritical
    /\ pressureCritical' = TRUE
    /\ itemsSinceTrigger' = 0
    /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, opIndex, opState,
                   admitted, cursorId, processed, pendingWrites, failed, hasMessage,
                   exitedWithUnflushed>>

\* Process next keyset document (checking stride boundary).
ProcessNextDoc ==
    /\ opState = "Running"
    /\ cursorId < TotalDocs
    /\ LET atStride == (processed > 0) /\ ((processed % Stride) = 0)
       IN IF atStride /\ pressureCritical
          THEN \* Mid-scan halt: flush pending writes (unless BugUnflushedExit).
               /\ opState' = "Halted"
               /\ failed' = IF BugSilentHalt THEN 0 ELSE (IF failed > 0 THEN failed ELSE 1)
               /\ hasMessage' = TRUE
               /\ exitedWithUnflushed' = (exitedWithUnflushed \/ (BugUnflushedExit /\ pendingWrites > 0))
               /\ pendingWrites' = IF BugUnflushedExit THEN pendingWrites ELSE 0
               /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                              opIndex, admitted, cursorId, processed, itemsSinceTrigger>>
          ELSE \* Visit next doc strictly increasing cursorId.
               /\ cursorId' = cursorId + 1
               /\ processed' = processed + 1
               /\ pendingWrites' = pendingWrites + 1
               /\ itemsSinceTrigger' = IF pressureCritical THEN itemsSinceTrigger + 1 ELSE 0
               /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                              opIndex, opState, admitted, failed, hasMessage, exitedWithUnflushed>>

\* Complete op cleanly when all docs visited.
CompleteOp ==
    /\ opState = "Running"
    /\ cursorId = TotalDocs
    /\ opState' = "Completed"
    /\ exitedWithUnflushed' = (exitedWithUnflushed \/ (BugUnflushedExit /\ pendingWrites > 0))
    /\ pendingWrites' = IF BugUnflushedExit THEN pendingWrites ELSE 0
    /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                   opIndex, admitted, cursorId, processed, itemsSinceTrigger,
                   failed, hasMessage>>

\* Advance RepairRun to next operation.
AdvanceOp ==
    /\ opIndex <= NumOps
    /\ opState \in {"Completed", "Halted"}
    /\ opIndex' = opIndex + 1
    /\ opState' = "Idle"
    /\ admitted' = FALSE
    /\ cursorId' = 0
    /\ processed' = 0
    /\ itemsSinceTrigger' = 0
    /\ pendingWrites' = 0
    /\ failed' = 0
    /\ hasMessage' = FALSE
    /\ UNCHANGED <<foreground, hostAdmitOutcome, hostGateCalls, pressureCritical,
                   exitedWithUnflushed>>

Done ==
    /\ opIndex > NumOps
    /\ UNCHANGED vars

Next ==
    \/ AdmitEntry
    \/ ProcessUnadmittedBug
    \/ TriggerMidScanPressure
    \/ ProcessNextDoc
    \/ CompleteOp
    \/ AdvanceOp
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---

\* 1. Host deferral gate invoked at most once per RepairRun (0 if foreground).
HostGateOncePerRun == IF foreground THEN hostGateCalls = 0 ELSE hostGateCalls <= 1

\* 2. No document is processed without entry admission.
AdmittedBeforeWork == (processed > 0) => admitted

\* 3. Bounded mid-scan preemption latency (at most Stride items after trigger).
BoundedMidScanPreemption == itemsSinceTrigger <= Stride

\* 4. Non-silent halt accounting: Halted implies failed >= 1 and non-empty message.
HaltImpliesFailure == (opState = "Halted") => (failed >= 1 /\ hasMessage)

\* 5. Monotonic keyset cursor and flush conservation on all exits.
FlushConservation == ~exitedWithUnflushed /\ (opState \in {"Completed", "Halted"} => pendingWrites = 0)

=============================================================================
