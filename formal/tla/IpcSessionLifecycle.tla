---- MODULE IpcSessionLifecycle ----
EXTENDS Naturals

CONSTANTS
    MaxInflight,
    TotalCap,
    PriorityCap,
    StreamCap,
    SkipLeaseCleanup,
    SkipCloseGuard,
    SkipCancelAbort

VARIABLES
    connState,
    inflight,
    activeCtx,
    queuedNormal,
    queuedPriority,
    streamState,
    streamCanceled,
    streamQueued,
    wroteAfterClose,
    emittedAfterAbort

vars == <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
          streamState, streamCanceled, streamQueued, wroteAfterClose, emittedAfterAbort>>

Init ==
    /\ connState = "Open"
    /\ inflight = 0
    /\ activeCtx = 0
    /\ queuedNormal = 0
    /\ queuedPriority = 0
    /\ streamState = "Idle"
    /\ streamCanceled = FALSE
    /\ streamQueued = 0
    /\ wroteAfterClose = FALSE
    /\ emittedAfterAbort = FALSE

\* Accept a multiplexed request and acquire a RequestContextLease.
SpawnRequest ==
    /\ connState = "Open"
    /\ inflight < MaxInflight
    /\ activeCtx < MaxInflight
    /\ inflight' = inflight + 1
    /\ activeCtx' = activeCtx + 1
    /\ UNCHANGED <<connState, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Complete a multiplexed request cleanly (RAII lease releases both inflight_ and contexts_).
CompleteRequest ==
    /\ inflight > 0
    /\ inflight' = inflight - 1
    /\ activeCtx' = IF SkipLeaseCleanup THEN activeCtx
                    ELSE IF activeCtx > 0 THEN activeCtx - 1 ELSE 0
    /\ UNCHANGED <<connState, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Enqueue a normal response frame through FairWriter (respects TotalCap and connection_closing_).
EnqueueNormalFrame ==
    /\ (inflight > 0 \/ SkipCloseGuard)
    /\ queuedNormal < TotalCap
    /\ (connState = "Open" \/ SkipCloseGuard)
    /\ queuedNormal' = queuedNormal + 1
    /\ wroteAfterClose' = (wroteAfterClose \/ connState = "Closed")
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedPriority,
                   streamState, streamCanceled, streamQueued, emittedAfterAbort>>

\* Priority error bypass: allowed even when queuedNormal = TotalCap, but never after close.
EnqueuePriorityError ==
    /\ (inflight > 0 \/ SkipCloseGuard)
    /\ queuedPriority < PriorityCap
    /\ (connState = "Open" \/ SkipCloseGuard)
    /\ queuedPriority' = queuedPriority + 1
    /\ wroteAfterClose' = (wroteAfterClose \/ connState = "Closed")
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal,
                   streamState, streamCanceled, streamQueued, emittedAfterAbort>>

\* FairWriter drains priority frames first, then normal frames.
DrainFrame ==
    /\ \/ /\ queuedPriority > 0
          /\ queuedPriority' = queuedPriority - 1
          /\ UNCHANGED queuedNormal
       \/ /\ queuedPriority = 0
          /\ queuedNormal > 0
          /\ queuedNormal' = queuedNormal - 1
          /\ UNCHANGED queuedPriority
    /\ UNCHANGED <<connState, inflight, activeCtx,
                   streamState, streamCanceled, streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Start a blocking producer-thread stream (RepairRequest / EmbedDocumentsRequest).
StartProducerStream ==
    /\ connState = "Open"
    /\ inflight > 0
    /\ streamState = "Idle"
    /\ streamState' = "Running"
    /\ streamCanceled' = FALSE
    /\ streamQueued' = 0
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
                   wroteAfterClose, emittedAfterAbort>>

\* Producer emits a progress event into ProducerEventStream (bounded drop-oldest at StreamCap).
ProducerEmit ==
    /\ streamState = "Running"
    /\ streamQueued' = IF streamQueued < StreamCap THEN streamQueued + 1 ELSE StreamCap
    /\ emittedAfterAbort' = (emittedAfterAbort \/ streamCanceled)
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
                   streamState, streamCanceled, wroteAfterClose>>

\* Consumer pops one event and writes it to the socket.
ConsumerDrainEvent ==
    /\ streamState = "Running"
    /\ streamQueued > 0
    /\ streamQueued' = streamQueued - 1
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
                   streamState, streamCanceled, wroteAfterClose, emittedAfterAbort>>

\* Producer finishes normally.
ProducerFinish ==
    /\ streamState = "Running"
    /\ streamState' = "Done"
    /\ streamQueued' = 0
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
                   streamCanceled, wroteAfterClose, emittedAfterAbort>>

\* Client cancels or write error occurs: abort() sets canceled and clears queued events.
CancelOrAbortStream ==
    /\ streamState = "Running"
    /\ streamCanceled' = TRUE
    /\ streamState' = IF SkipCancelAbort THEN "Running" ELSE "Aborted"
    /\ streamQueued' = IF SkipCancelAbort THEN streamQueued ELSE 0
    /\ UNCHANGED <<connState, inflight, activeCtx, queuedNormal, queuedPriority,
                   wroteAfterClose, emittedAfterAbort>>

\* Begin closing connection (latches connection_closing_ and cancels outstanding requests).
BeginClose ==
    /\ connState = "Open"
    /\ connState' = "Closing"
    /\ streamCanceled' = (streamState = "Running" \/ streamCanceled)
    /\ streamState' = IF streamState = "Running" /\ ~SkipCancelAbort THEN "Aborted" ELSE streamState
    /\ streamQueued' = IF streamState = "Running" /\ ~SkipCancelAbort THEN 0 ELSE streamQueued
    /\ UNCHANGED <<inflight, activeCtx, queuedNormal, queuedPriority,
                   wroteAfterClose, emittedAfterAbort>>

\* Transition to Closed once all in-flight handlers and queued frames have drained.
FinishClose ==
    /\ connState = "Closing"
    /\ inflight = 0
    /\ queuedNormal = 0
    /\ queuedPriority = 0
    /\ connState' = "Closed"
    /\ UNCHANGED <<inflight, activeCtx, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Terminal stuttering step once connection is closed.
ClosedIdle ==
    /\ connState = "Closed"
    /\ UNCHANGED vars

Next ==
    \/ SpawnRequest
    \/ CompleteRequest
    \/ EnqueueNormalFrame
    \/ EnqueuePriorityError
    \/ DrainFrame
    \/ StartProducerStream
    \/ ProducerEmit
    \/ ConsumerDrainEvent
    \/ ProducerFinish
    \/ CancelOrAbortStream
    \/ BeginClose
    \/ FinishClose
    \/ ClosedIdle

Spec == Init /\ [][Next]_vars

TypeInvariant ==
    /\ connState \in {"Open", "Closing", "Closed"}
    /\ inflight \in 0..MaxInflight
    /\ activeCtx \in 0..MaxInflight
    /\ queuedNormal \in 0..TotalCap
    /\ queuedPriority \in 0..PriorityCap
    /\ streamState \in {"Idle", "Running", "Aborted", "Done"}
    /\ streamCanceled \in BOOLEAN
    /\ streamQueued \in 0..StreamCap
    /\ wroteAfterClose \in BOOLEAN
    /\ emittedAfterAbort \in BOOLEAN

ContextMatchesInflight == activeCtx = inflight

BoundedQueues ==
    /\ queuedNormal <= TotalCap
    /\ queuedPriority <= PriorityCap
    /\ streamQueued <= StreamCap

NoWriteAfterClose == ~wroteAfterClose

NoEmitAfterAbort == ~emittedAfterAbort

NoWorkAfterClosed ==
    connState = "Closed" => (inflight = 0 /\ activeCtx = 0 /\ queuedNormal = 0 /\ queuedPriority = 0)

====
