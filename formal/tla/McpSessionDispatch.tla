------------------------ MODULE McpSessionDispatch ------------------------
\* Formal specification of YAMS MCPServer async tool dispatch, cancellation,
\* deadline timer lifecycle, request-scoped progress isolation, outbound
\* drain, and bounded stop() shutdown.
\*
\* Mirrors the C++20 clean-room McpRequestSupervisor + outbound drain seam in
\* src/mcp/mcp_server_transport.cpp and src/mcp/mcp_cancellation.cpp.

EXTENDS Integers, FiniteSets

CONSTANTS
    Requests,               \* e.g. {"r1", "r2"}
    Workers,                \* e.g. {"w1", "w2"}
    SkipSettleCas,          \* mutation: allow duplicate JSON-RPC responses
    SkipTimerCancel,        \* mutation: leave 30s deadline timer armed after tool finishes
    UseThreadLocalProgress, \* mutation: store progressToken in thread_local across co_await
    SkipStopDrain           \* mutation: stop() returns before active requests & outbound drain

VARIABLES
    serverState,        \* "running" | "stopping" | "stopped"
    reqState,           \* [Requests -> {"idle", "running", "suspended", "done"}]
    reqWorker,          \* [Requests -> Workers \cup {"none"}]
    reqSettled,         \* [Requests -> BOOLEAN]
    reqCanceled,        \* [Requests -> BOOLEAN]
    timerState,         \* [Requests -> {"inactive", "armed", "cancelled", "fired"}]
    responsesSent,      \* [Requests -> 0..2]
    tlsToken,           \* [Workers -> Requests \cup {"none"}]
    progressLeak,       \* BOOLEAN: TRUE if a request emitted progress with wrong/stale token
    outboundPending,    \* 0..4 queued outbound frames
    outboundDraining    \* BOOLEAN: outboundDrainAsync active

vars == <<serverState, reqState, reqWorker, reqSettled, reqCanceled,
          timerState, responsesSent, tlsToken, progressLeak,
          outboundPending, outboundDraining>>

TypeOK ==
    /\ serverState \in {"running", "stopping", "stopped"}
    /\ reqState \in [Requests -> {"idle", "running", "suspended", "done"}]
    /\ reqWorker \in [Requests -> Workers \cup {"none"}]
    /\ reqSettled \in [Requests -> BOOLEAN]
    /\ reqCanceled \in [Requests -> BOOLEAN]
    /\ timerState \in [Requests -> {"inactive", "armed", "cancelled", "fired"}]
    /\ responsesSent \in [Requests -> 0..2]
    /\ tlsToken \in [Workers -> Requests \cup {"none"}]
    /\ progressLeak \in BOOLEAN
    /\ outboundPending \in 0..4
    /\ outboundDraining \in BOOLEAN

Init ==
    /\ serverState = "running"
    /\ reqState = [r \in Requests |-> "idle"]
    /\ reqWorker = [r \in Requests |-> "none"]
    /\ reqSettled = [r \in Requests |-> FALSE]
    /\ reqCanceled = [r \in Requests |-> FALSE]
    /\ timerState = [r \in Requests |-> "inactive"]
    /\ responsesSent = [r \in Requests |-> 0]
    /\ tlsToken = [w \in Workers |-> "none"]
    /\ progressLeak = FALSE
    /\ outboundPending = 0
    /\ outboundDraining = FALSE

EnqueueOutbound ==
    /\ outboundPending' = IF outboundPending < 4 THEN outboundPending + 1 ELSE outboundPending
    /\ outboundDraining' = TRUE

\* Accept a new tools/call request on worker w while server is running.
AcceptRequest(r, w) ==
    /\ serverState = "running"
    /\ reqState[r] = "idle"
    /\ reqState' = [reqState EXCEPT ![r] = "running"]
    /\ reqWorker' = [reqWorker EXCEPT ![r] = w]
    /\ timerState' = [timerState EXCEPT ![r] = "armed"]
    /\ tlsToken' = IF UseThreadLocalProgress
                   THEN [tlsToken EXCEPT ![w] = r]
                   ELSE tlsToken
    /\ UNCHANGED <<serverState, reqSettled, reqCanceled, responsesSent,
                   progressLeak, outboundPending, outboundDraining>>

\* Coroutine suspends at co_await (e.g. DaemonClient RPC) and leaves worker thread.
SuspendRequest(r) ==
    /\ reqState[r] = "running"
    /\ reqState' = [reqState EXCEPT ![r] = "suspended"]
    /\ reqWorker' = [reqWorker EXCEPT ![r] = "none"]
    \* Note: under UseThreadLocalProgress, tlsToken[oldWorker] stays dirty while suspended!
    /\ UNCHANGED <<serverState, reqSettled, reqCanceled, timerState, responsesSent,
                   tlsToken, progressLeak, outboundPending, outboundDraining>>

\* Coroutine resumes on arbitrary worker w2 after co_await and emits a progress notification.
ResumeAndProgress(r, w2) ==
    /\ reqState[r] = "suspended"
    /\ reqState' = [reqState EXCEPT ![r] = "running"]
    /\ reqWorker' = [reqWorker EXCEPT ![r] = w2]
    /\ progressLeak' =
        IF UseThreadLocalProgress
        THEN (progressLeak \/ tlsToken[w2] # r)
        ELSE progressLeak
    /\ UNCHANGED <<serverState, reqSettled, reqCanceled, timerState, responsesSent,
                   tlsToken, outboundPending, outboundDraining>>

\* Tool completes normally; wins settle CAS unless already settled/cancelled.
CompleteRequest(r) ==
    /\ reqState[r] = "running"
    /\ LET canSend == IF SkipSettleCas
                      THEN TRUE
                      ELSE (~reqSettled[r] /\ ~reqCanceled[r])
           w == reqWorker[r]
       IN /\ reqState' = [reqState EXCEPT ![r] = "done"]
          /\ reqWorker' = [reqWorker EXCEPT ![r] = "none"]
          /\ reqSettled' = [reqSettled EXCEPT ![r] = TRUE]
          /\ timerState' =
                IF SkipTimerCancel
                THEN timerState
                ELSE [timerState EXCEPT ![r] =
                        IF timerState[r] = "armed" THEN "cancelled" ELSE timerState[r]]
          /\ responsesSent' =
                IF canSend /\ responsesSent[r] < 2
                THEN [responsesSent EXCEPT ![r] = @ + 1]
                ELSE responsesSent
          /\ IF canSend
             THEN EnqueueOutbound
             ELSE UNCHANGED <<outboundPending, outboundDraining>>
          /\ tlsToken' = IF UseThreadLocalProgress /\ w \in Workers
                         THEN [tlsToken EXCEPT ![w] = "none"]
                         ELSE tlsToken
    /\ UNCHANGED <<serverState, reqCanceled, progressLeak>>

\* Deadline timer fires while armed: cancels tool slot and emits timeout error if unsettled.
TimeoutRequest(r) ==
    /\ timerState[r] = "armed"
    /\ LET canSend == IF SkipSettleCas
                      THEN TRUE
                      ELSE (~reqSettled[r] /\ ~reqCanceled[r])
       IN /\ timerState' = [timerState EXCEPT ![r] = "fired"]
          /\ reqSettled' = [reqSettled EXCEPT ![r] = TRUE]
          /\ reqCanceled' = [reqCanceled EXCEPT ![r] = TRUE]
          /\ responsesSent' =
                IF canSend /\ responsesSent[r] < 2
                THEN [responsesSent EXCEPT ![r] = @ + 1]
                ELSE responsesSent
          /\ IF canSend
             THEN EnqueueOutbound
             ELSE UNCHANGED <<outboundPending, outboundDraining>>
    /\ UNCHANGED <<serverState, reqState, reqWorker, tlsToken, progressLeak>>

\* Client sends notifications/cancelled for an active request.
ClientCancelRequest(r) ==
    /\ reqState[r] \in {"running", "suspended"}
    /\ ~reqCanceled[r]
    /\ reqCanceled' = [reqCanceled EXCEPT ![r] = TRUE]
    /\ reqSettled' = [reqSettled EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<serverState, reqState, reqWorker, timerState, responsesSent,
                   tlsToken, progressLeak, outboundPending, outboundDraining>>

\* Cancelled suspended/running coroutine unwinds and cleans up its timer slot.
UnwindCanceledRequest(r) ==
    /\ reqState[r] \in {"running", "suspended"}
    /\ reqCanceled[r]
    /\ reqState' = [reqState EXCEPT ![r] = "done"]
    /\ reqWorker' = [reqWorker EXCEPT ![r] = "none"]
    /\ timerState' =
        IF SkipTimerCancel
        THEN timerState
        ELSE [timerState EXCEPT ![r] =
                IF timerState[r] = "armed" THEN "cancelled" ELSE timerState[r]]
    /\ UNCHANGED <<serverState, reqSettled, reqCanceled, responsesSent,
                   tlsToken, progressLeak, outboundPending, outboundDraining>>

\* Outbound drain coroutine pops and writes one queued frame.
DrainOutboundStep ==
    /\ outboundDraining
    /\ IF outboundPending > 0
       THEN /\ outboundPending' = outboundPending - 1
            /\ outboundDraining' = TRUE
       ELSE /\ outboundPending' = 0
            /\ outboundDraining' = FALSE
    /\ UNCHANGED <<serverState, reqState, reqWorker, reqSettled, reqCanceled,
                   timerState, responsesSent, tlsToken, progressLeak>>

\* Begin MCPServer::stop(): stop accepting new requests and cancel active ones.
BeginStop ==
    /\ serverState = "running"
    /\ serverState' = "stopping"
    /\ reqCanceled' = [r \in Requests |->
            IF reqState[r] \in {"running", "suspended"} THEN TRUE ELSE reqCanceled[r]]
    /\ reqSettled' = [r \in Requests |->
            IF reqState[r] \in {"running", "suspended"} THEN TRUE ELSE reqSettled[r]]
    /\ UNCHANGED <<reqState, reqWorker, timerState, responsesSent,
                   tlsToken, progressLeak, outboundPending, outboundDraining>>

\* MCPServer::stop() returns once active requests and outbound drain settle (unless SkipStopDrain).
FinishStop ==
    /\ serverState = "stopping"
    /\ (SkipStopDrain \/
        ((\A r \in Requests : reqState[r] \in {"idle", "done"})
         /\ outboundPending = 0
         /\ ~outboundDraining))
    /\ serverState' = "stopped"
    /\ UNCHANGED <<reqState, reqWorker, reqSettled, reqCanceled, timerState,
                   responsesSent, tlsToken, progressLeak, outboundPending, outboundDraining>>

TerminalStutter ==
    /\ serverState = "stopped"
    /\ UNCHANGED vars

Next ==
    \/ \E r \in Requests, w \in Workers : AcceptRequest(r, w)
    \/ \E r \in Requests : SuspendRequest(r)
    \/ \E r \in Requests, w \in Workers : ResumeAndProgress(r, w)
    \/ \E r \in Requests : CompleteRequest(r)
    \/ \E r \in Requests : TimeoutRequest(r)
    \/ \E r \in Requests : ClientCancelRequest(r)
    \/ \E r \in Requests : UnwindCanceledRequest(r)
    \/ DrainOutboundStep
    \/ BeginStop
    \/ FinishStop
    \/ TerminalStutter

Fairness ==
    /\ \A r \in Requests : WF_vars(CompleteRequest(r))
    /\ \A r \in Requests : WF_vars(UnwindCanceledRequest(r))
    /\ WF_vars(DrainOutboundStep)
    /\ WF_vars(FinishStop)

Spec == Init /\ [][Next]_vars /\ Fairness

\* -------------------- Safety Invariants --------------------

AtMostOneResponse ==
    \A r \in Requests : responsesSent[r] <= 1

NoLeakedTimer ==
    \A r \in Requests :
        (reqState[r] = "done") => (timerState[r] \in {"inactive", "cancelled", "fired"})

NoProgressCrossTalk ==
    ~progressLeak

NoWorkAfterStopReturns ==
    (serverState = "stopped") =>
        ((\A r \in Requests : reqState[r] \in {"idle", "done"})
         /\ outboundPending = 0
         /\ ~outboundDraining)

\* -------------------- Liveness Properties --------------------

StoppingEventuallyStops ==
    (serverState = "stopping") ~> (serverState = "stopped")

=============================================================================
