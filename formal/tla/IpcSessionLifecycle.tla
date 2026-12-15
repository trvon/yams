---- MODULE IpcSessionLifecycle ----
EXTENDS Naturals, FiniteSets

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
    activeIds,
    queuedNormal,
    queuedPriority,
    streamState,
    streamCanceled,
    streamAborted,
    streamFinalReady,
    streamQueued,
    wroteAfterClose,
    emittedAfterAbort

vars == <<connState, inflight, activeIds, queuedNormal, queuedPriority,
          streamState, streamCanceled, streamAborted, streamFinalReady,
          streamQueued, wroteAfterClose, emittedAfterAbort>>

Ids == 1..MaxInflight

Init ==
    /\ connState = "Open"
    /\ inflight = 0
    /\ activeIds = {}
    /\ queuedNormal = 0
    /\ queuedPriority = 0
    /\ streamState = "Idle"
    /\ streamCanceled = FALSE
    /\ streamAborted = FALSE
    /\ streamFinalReady = FALSE
    /\ streamQueued = 0
    /\ wroteAfterClose = FALSE
    /\ emittedAfterAbort = FALSE

\* Accept a multiplexed request with a unique live request_id and acquire a RequestContextLease.
SpawnRequest ==
    /\ connState = "Open"
    /\ inflight < MaxInflight
    /\ \E id \in Ids \ activeIds :
        /\ inflight' = inflight + 1
        /\ activeIds' = activeIds \cup {id}
    /\ UNCHANGED <<connState, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Complete a multiplexed request cleanly (RAII lease releases both inflight_ and contexts_[id]).
CompleteRequest ==
    /\ inflight > 0
    /\ activeIds /= {}
    /\ \E id \in activeIds :
        /\ inflight' = inflight - 1
        /\ activeIds' = IF SkipLeaseCleanup THEN activeIds ELSE activeIds \ {id}
    /\ UNCHANGED <<connState, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Enqueue a normal response frame through FairWriter (respects TotalCap and connection_closing_).
EnqueueNormalFrame ==
    /\ inflight > 0
    /\ queuedNormal < TotalCap
    /\ (connState = "Open" \/ SkipCloseGuard)
    /\ queuedNormal' = queuedNormal + 1
    /\ wroteAfterClose' = (wroteAfterClose \/ connState /= "Open")
    /\ UNCHANGED <<connState, inflight, activeIds, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, emittedAfterAbort>>

\* Priority error bypass: allowed even when queuedNormal = TotalCap, but never after close latch.
EnqueuePriorityError ==
    /\ inflight > 0
    /\ queuedPriority < PriorityCap
    /\ (connState = "Open" \/ SkipCloseGuard)
    /\ queuedPriority' = queuedPriority + 1
    /\ wroteAfterClose' = (wroteAfterClose \/ connState /= "Open")
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, emittedAfterAbort>>

\* FairWriter socket write: drains priority frames first, then normal frames; guarded by close latch.
DrainFrame ==
    /\ (connState = "Open" \/ SkipCloseGuard)
    /\ \/ /\ queuedPriority > 0
          /\ queuedPriority' = queuedPriority - 1
          /\ UNCHANGED queuedNormal
       \/ /\ queuedPriority = 0
          /\ queuedNormal > 0
          /\ queuedNormal' = queuedNormal - 1
          /\ UNCHANGED queuedPriority
    /\ wroteAfterClose' = (wroteAfterClose \/ connState /= "Open")
    /\ UNCHANGED <<connState, inflight, activeIds,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, emittedAfterAbort>>

\* On connection close, FairWriter drops remaining queued frames without writing to the socket.
DropQueuesOnClose ==
    /\ connState = "Closing"
    /\ (queuedNormal > 0 \/ queuedPriority > 0)
    /\ queuedNormal' = 0
    /\ queuedPriority' = 0
    /\ UNCHANGED <<connState, inflight, activeIds,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Start a blocking producer-thread stream (RepairRequest / EmbedDocumentsRequest).
StartProducerStream ==
    /\ connState = "Open"
    /\ inflight > 0
    /\ streamState = "Idle"
    /\ streamState' = "Running"
    /\ streamCanceled' = FALSE
    /\ streamAborted' = FALSE
    /\ streamFinalReady' = FALSE
    /\ streamQueued' = 0
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   wroteAfterClose, emittedAfterAbort>>

\* Producer emits a progress event into ProducerEventStream (bounded drop-oldest at StreamCap).
\* Valid emits between RequestCancel and ConsumerAbortStream are permitted; emits after abort() are not.
ProducerEmit ==
    /\ streamState = "Running"
    /\ ~streamFinalReady
    /\ (~streamAborted \/ SkipCancelAbort)
    /\ streamQueued' = IF streamQueued < StreamCap THEN streamQueued + 1 ELSE StreamCap
    /\ emittedAfterAbort' = (emittedAfterAbort \/ streamAborted)
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady, wroteAfterClose>>

\* Consumer pops one event and writes it to the socket.
ConsumerDrainEvent ==
    /\ streamState = "Running"
    /\ streamQueued > 0
    /\ streamQueued' = streamQueued - 1
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   wroteAfterClose, emittedAfterAbort>>

\* Producer finishes normally: stores final response while preserving queued progress for poll().
ProducerFinish ==
    /\ streamState = "Running"
    /\ ~streamFinalReady
    /\ ~streamAborted
    /\ streamFinalReady' = TRUE
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamQueued,
                   wroteAfterClose, emittedAfterAbort>>

\* Consumer delivers the final response once all earlier queued events have drained.
ConsumerConsumeFinal ==
    /\ streamState = "Running"
    /\ streamFinalReady
    /\ streamQueued = 0
    /\ streamState' = "Done"
    /\ streamFinalReady' = FALSE
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamCanceled, streamAborted, streamQueued, wroteAfterClose, emittedAfterAbort>>

\* Registry cancellation sets RequestContext::canceled asynchronously before consumer observes it.
RequestCancel ==
    /\ streamState = "Running"
    /\ ~streamCanceled
    /\ streamCanceled' = TRUE
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamAborted, streamFinalReady, streamQueued,
                   wroteAfterClose, emittedAfterAbort>>

\* Consumer observes cancellation (or write error) and invokes ProducerEventStream::abort().
ConsumerAbortStream ==
    /\ streamState = "Running"
    /\ streamCanceled
    /\ ~streamAborted
    /\ streamAborted' = TRUE
    /\ streamState' = IF SkipCancelAbort THEN "Running" ELSE "Aborted"
    /\ streamQueued' = IF SkipCancelAbort THEN streamQueued ELSE 0
    /\ streamFinalReady' = IF SkipCancelAbort THEN streamFinalReady ELSE FALSE
    /\ UNCHANGED <<connState, inflight, activeIds, queuedNormal, queuedPriority,
                   streamCanceled, wroteAfterClose, emittedAfterAbort>>

\* Begin closing connection (latches connection_closing_ and requests cancellation of active streams).
BeginClose ==
    /\ connState = "Open"
    /\ connState' = "Closing"
    /\ streamCanceled' = (streamState = "Running" \/ streamCanceled)
    /\ UNCHANGED <<inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamAborted, streamFinalReady, streamQueued,
                   wroteAfterClose, emittedAfterAbort>>

\* Transition to Closed once all in-flight handlers and queued frames have drained/dropped.
FinishClose ==
    /\ connState = "Closing"
    /\ inflight = 0
    /\ queuedNormal = 0
    /\ queuedPriority = 0
    /\ connState' = "Closed"
    /\ UNCHANGED <<inflight, activeIds, queuedNormal, queuedPriority,
                   streamState, streamCanceled, streamAborted, streamFinalReady,
                   streamQueued, wroteAfterClose, emittedAfterAbort>>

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
    \/ DropQueuesOnClose
    \/ StartProducerStream
    \/ ProducerEmit
    \/ ConsumerDrainEvent
    \/ ProducerFinish
    \/ ConsumerConsumeFinal
    \/ RequestCancel
    \/ ConsumerAbortStream
    \/ BeginClose
    \/ FinishClose
    \/ ClosedIdle

Spec == Init /\ [][Next]_vars

TypeInvariant ==
    /\ connState \in {"Open", "Closing", "Closed"}
    /\ inflight \in 0..MaxInflight
    /\ activeIds \subseteq Ids
    /\ queuedNormal \in 0..TotalCap
    /\ queuedPriority \in 0..PriorityCap
    /\ streamState \in {"Idle", "Running", "Aborted", "Done"}
    /\ streamCanceled \in BOOLEAN
    /\ streamAborted \in BOOLEAN
    /\ streamFinalReady \in BOOLEAN
    /\ streamQueued \in 0..StreamCap
    /\ wroteAfterClose \in BOOLEAN
    /\ emittedAfterAbort \in BOOLEAN

ContextMatchesInflight == Cardinality(activeIds) = inflight

BoundedQueues ==
    /\ queuedNormal <= TotalCap
    /\ queuedPriority <= PriorityCap
    /\ streamQueued <= StreamCap

NoWriteAfterClose == ~wroteAfterClose

NoEmitAfterAbort == ~emittedAfterAbort

NoWorkAfterClosed ==
    connState = "Closed" => (inflight = 0 /\ activeIds = {} /\ queuedNormal = 0 /\ queuedPriority = 0)

====
