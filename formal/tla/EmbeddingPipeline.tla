--------------------------- MODULE EmbeddingPipeline ---------------------------
(*
 * Formal model of YAMS EmbeddingService bounded job dispatch, ResourceGovernor
 * admission, semantic-neighbor graph writer mutual exclusion, and shutdown drain.
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxConcurrent,       \* Effective maxConcurrentJobs (e.g. 2)
    MaxQueued,           \* Bounded channel/pending depth (e.g. 2)
    SkipConcurrencyCap,  \* Mutation: dispatcher ignores MaxConcurrent
    SkipGovernorCheck,   \* Mutation: dispatcher ignores Critical pressure
    SkipShutdownDrain    \* Mutation: shutdown() returns while jobs/writers remain

VARIABLES
    queued,              \* 0..MaxQueued jobs waiting in embed_jobs / pendingJobs_
    inFlight,            \* 0..(MaxConcurrent + 1) active processEmbedJob coroutines
    pollerRunning,       \* BOOLEAN: channelPoller coroutine alive
    semanticWriter,      \* "none" | "rebuild" | "backfill"
    pressure,            \* "normal" | "critical"
    dispatchedCritical,  \* BOOLEAN: job dispatched under critical pressure
    stopRequested,       \* BOOLEAN: shutdown() requested
    shutdownReturned     \* BOOLEAN: shutdown() returned to caller

vars == <<queued, inFlight, pollerRunning, semanticWriter,
          pressure, dispatchedCritical, stopRequested, shutdownReturned>>

TypeInvariant ==
    /\ queued \in 0..MaxQueued
    /\ inFlight \in 0..(MaxConcurrent + 1)
    /\ pollerRunning \in BOOLEAN
    /\ semanticWriter \in {"none", "rebuild", "backfill"}
    /\ pressure \in {"normal", "critical"}
    /\ dispatchedCritical \in BOOLEAN
    /\ stopRequested \in BOOLEAN
    /\ shutdownReturned \in BOOLEAN

Init ==
    /\ queued = 0
    /\ inFlight = 0
    /\ pollerRunning = TRUE
    /\ semanticWriter = "none"
    /\ pressure = "normal"
    /\ dispatchedCritical = FALSE
    /\ stopRequested = FALSE
    /\ shutdownReturned = FALSE

SetPressure(p) ==
    /\ pressure' = p
    /\ UNCHANGED <<queued, inFlight, pollerRunning, semanticWriter,
                   dispatchedCritical, stopRequested, shutdownReturned>>

EnqueueJob ==
    /\ ~stopRequested
    /\ queued < MaxQueued
    /\ queued' = queued + 1
    /\ UNCHANGED <<inFlight, pollerRunning, semanticWriter,
                   pressure, dispatchedCritical, stopRequested, shutdownReturned>>

DispatchJob ==
    /\ pollerRunning
    /\ ~stopRequested
    /\ queued > 0
    /\ (SkipConcurrencyCap \/ inFlight < MaxConcurrent)
    /\ (SkipGovernorCheck \/ pressure = "normal")
    /\ inFlight < MaxConcurrent + 1
    /\ queued' = queued - 1
    /\ inFlight' = inFlight + 1
    /\ dispatchedCritical' = (dispatchedCritical \/ pressure = "critical")
    /\ UNCHANGED <<pollerRunning, semanticWriter, pressure, stopRequested, shutdownReturned>>

CompleteJob ==
    /\ inFlight > 0
    /\ inFlight' = inFlight - 1
    /\ UNCHANGED <<queued, pollerRunning, semanticWriter,
                   pressure, dispatchedCritical, stopRequested, shutdownReturned>>

StartSemanticWriter(kind) ==
    /\ ~stopRequested
    /\ semanticWriter = "none"
    /\ (kind = "rebuild" \/ (pollerRunning /\ pressure = "normal"))
    /\ semanticWriter' = kind
    /\ UNCHANGED <<queued, inFlight, pollerRunning, pressure,
                   dispatchedCritical, stopRequested, shutdownReturned>>

FinishSemanticWriter ==
    /\ semanticWriter # "none"
    /\ semanticWriter' = "none"
    /\ UNCHANGED <<queued, inFlight, pollerRunning, pressure,
                   dispatchedCritical, stopRequested, shutdownReturned>>

RequestShutdown ==
    /\ ~stopRequested
    /\ stopRequested' = TRUE
    /\ UNCHANGED <<queued, inFlight, pollerRunning, semanticWriter,
                   pressure, dispatchedCritical, shutdownReturned>>

PollerExit ==
    /\ stopRequested
    /\ pollerRunning
    /\ pollerRunning' = FALSE
    /\ UNCHANGED <<queued, inFlight, semanticWriter, pressure,
                   dispatchedCritical, stopRequested, shutdownReturned>>

DrainQueuedOnShutdown ==
    /\ stopRequested
    /\ ~pollerRunning
    /\ queued > 0
    /\ queued' = 0
    /\ UNCHANGED <<inFlight, pollerRunning, semanticWriter, pressure,
                   dispatchedCritical, stopRequested, shutdownReturned>>

CompleteShutdown ==
    /\ stopRequested
    /\ ~shutdownReturned
    /\ (SkipShutdownDrain \/ (~pollerRunning /\ inFlight = 0 /\ queued = 0 /\ semanticWriter = "none"))
    /\ shutdownReturned' = TRUE
    /\ UNCHANGED <<queued, inFlight, pollerRunning, semanticWriter,
                   pressure, dispatchedCritical, stopRequested>>

Next ==
    \/ \E p \in {"normal", "critical"} : SetPressure(p)
    \/ EnqueueJob
    \/ DispatchJob
    \/ CompleteJob
    \/ \E k \in {"rebuild", "backfill"} : StartSemanticWriter(k)
    \/ FinishSemanticWriter
    \/ RequestShutdown
    \/ PollerExit
    \/ DrainQueuedOnShutdown
    \/ CompleteShutdown

Spec == Init /\ [][Next]_vars

(* ── Safety Invariants ── *)

BoundedInFlight ==
    inFlight <= MaxConcurrent

NoDispatchUnderCritical ==
    ~dispatchedCritical

NoWorkAfterShutdownReturns ==
    shutdownReturned => (~pollerRunning /\ inFlight = 0 /\ queued = 0 /\ semanticWriter = "none")

=============================================================================
