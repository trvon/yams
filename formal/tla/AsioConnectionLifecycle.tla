---- MODULE AsioConnectionLifecycle ----
EXTENDS Naturals, FiniteSets

CONSTANTS
    StreamIds,              \* e.g. {1, 2}
    UseStreamRefcount,      \* TRUE in new code (uint32_t active_streams), FALSE in legacy bool
    GuardReadLoopFuture     \* TRUE in new code (read_loop_mutex + atomic ReadLoopState), FALSE in legacy

VARIABLES
    alive,                  \* BOOLEAN
    activeStreams,          \* SUBSET StreamIds (actual streams currently in body phase)
    streamCounter,          \* 0..Cardinality(StreamIds) when UseStreamRefcount, else 0..1
    readLoopState,          \* "Stopped" | "Running" | "Exited"
    futureReaders,          \* Nat: concurrent off-strand readers touching read_loop_future
    futureWriters,          \* Nat: concurrent strand writers assigning read_loop_future
    futureRaceDetected      \* BOOLEAN: latched if futureReaders > 0 /\ futureWriters > 0

vars == <<alive, activeStreams, streamCounter, readLoopState,
          futureReaders, futureWriters, futureRaceDetected>>

Init ==
    /\ alive = TRUE
    /\ activeStreams = {}
    /\ streamCounter = 0
    /\ readLoopState = "Stopped"
    /\ futureReaders = 0
    /\ futureWriters = 0
    /\ futureRaceDetected = FALSE

\* A streaming request receives its header-only frame and enters body phase.
StreamHeaderReceived(s) ==
    /\ alive = TRUE
    /\ readLoopState = "Running"
    /\ s \notin activeStreams
    /\ activeStreams' = activeStreams \cup {s}
    /\ streamCounter' = IF UseStreamRefcount THEN streamCounter + 1 ELSE 1
    /\ UNCHANGED <<alive, readLoopState, futureReaders, futureWriters, futureRaceDetected>>

\* A streaming request completes (last chunk / !cont) or times out / cancels.
StreamFinished(s) ==
    /\ s \in activeStreams
    /\ activeStreams' = activeStreams \ {s}
    /\ streamCounter' = IF UseStreamRefcount THEN streamCounter - 1 ELSE 0
    /\ UNCHANGED <<alive, readLoopState, futureReaders, futureWriters, futureRaceDetected>>

\* Connection is retired or fails: all pending handlers are drained atomically.
RetireConnection ==
    /\ alive = TRUE
    /\ alive' = FALSE
    /\ activeStreams' = {}
    /\ streamCounter' = 0
    /\ readLoopState' = IF readLoopState = "Running" THEN "Exited" ELSE readLoopState
    /\ UNCHANGED <<futureReaders, futureWriters, futureRaceDetected>>

\* ensure_read_loop_started begins assigning read_loop_future on strand.
BeginStartReadLoop ==
    /\ alive = TRUE
    /\ readLoopState \in {"Stopped", "Exited"}
    /\ futureWriters = 0
    /\ IF GuardReadLoopFuture THEN futureReaders = 0 ELSE TRUE
    /\ futureWriters' = 1
    /\ futureRaceDetected' = (futureRaceDetected \/ (futureReaders > 0))
    /\ UNCHANGED <<alive, activeStreams, streamCounter, readLoopState, futureReaders>>

\* ensure_read_loop_started finishes assigning read_loop_future.
FinishStartReadLoop ==
    /\ futureWriters = 1
    /\ futureWriters' = 0
    /\ readLoopState' = "Running"
    /\ UNCHANGED <<alive, activeStreams, streamCounter, futureReaders, futureRaceDetected>>

\* acquire() or shutdown() inspects read_loop_future.
BeginInspectFuture ==
    /\ IF GuardReadLoopFuture THEN (futureWriters = 0 /\ futureReaders = 0) ELSE TRUE
    /\ futureReaders < 2
    /\ futureReaders' = futureReaders + 1
    /\ futureRaceDetected' = (futureRaceDetected \/ (futureWriters > 0))
    /\ UNCHANGED <<alive, activeStreams, streamCounter, readLoopState, futureWriters>>

FinishInspectFuture ==
    /\ futureReaders > 0
    /\ futureReaders' = futureReaders - 1
    /\ UNCHANGED <<alive, activeStreams, streamCounter, readLoopState, futureWriters, futureRaceDetected>>

Next ==
    \/ \E s \in StreamIds : StreamHeaderReceived(s)
    \/ \E s \in StreamIds : StreamFinished(s)
    \/ RetireConnection
    \/ BeginStartReadLoop
    \/ FinishStartReadLoop
    \/ BeginInspectFuture
    \/ FinishInspectFuture

\* Safety invariants:
\* 1. Whenever any stream is in body phase, the connection reports active streams (> 0)
\*    so the read loop uses bodyTimeout instead of headerTimeout.
StreamTimeoutPreserved ==
    (activeStreams /= {}) => (streamCounter > 0)

\* 2. Stream counter never exceeds active streams or drifts after drain.
StreamCounterConserved ==
    IF UseStreamRefcount
    THEN streamCounter = Cardinality(activeStreams)
    ELSE (activeStreams = {} => streamCounter = 0)

\* 3. No concurrent read/write data race on read_loop_future.
NoReadLoopFutureRace ==
    ~futureRaceDetected

\* 4. Dead connections never hold active streams.
RetiredHasNoActiveStreams ==
    ~alive => (activeStreams = {} /\ streamCounter = 0)

Spec == Init /\ [][Next]_vars

====
