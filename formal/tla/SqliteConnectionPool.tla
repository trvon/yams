----------------------- MODULE SqliteConnectionPool -----------------------
\* Formal specification of YAMS ConnectionPool capacity reservation,
\* generation refresh, lock-free creation/disposal, maintenance-thread
\* shutdown drain, and Database statement-cache close guard.
\*
\* Mirrors include/yams/metadata/connection_pool.h, src/metadata/connection_pool.cpp,
\* and Database::returnToCache/close in src/metadata/database.cpp.

EXTENDS Integers, FiniteSets

CONSTANTS
    Clients,                  \* e.g. {"c1", "c2", "c3"}
    MaxConns,                 \* e.g. 2
    MaxGen,                   \* e.g. 2
    SkipPendingReserve,       \* mutation: create outside lock without reserving pendingCreates
    SkipStaleGenCheck,        \* mutation: publish created conn even if refreshAll bumped gen
    SkipMaintJoinOnShutdown,  \* mutation: shutdown() returns while maintenance thread still runs
    SkipCloseCacheGuard       \* mutation: returnToCache inserts into statementCache_ after close()

VARIABLES
    poolState,          \* "running" | "shutting_down" | "shutdown"
    currentGen,         \* 0..MaxGen
    available,          \* 0..MaxConns+1
    leased,             \* 0..MaxConns+1
    pendingCreates,     \* 0..Cardinality(Clients)+1
    totalConns,         \* 0..MaxConns+2
    clientState,        \* [Clients -> {"idle", "waiting", "creating", "holding", "done"}]
    clientCreateGen,    \* [Clients -> 0..MaxGen]
    stalePublished,     \* BOOLEAN
    maintRunning,       \* BOOLEAN
    dbClosed,           \* BOOLEAN (models Database::close vs CachedStatement::returnToCache)
    returnToClosedCache \* BOOLEAN

vars == <<poolState, currentGen, available, leased, pendingCreates, totalConns,
          clientState, clientCreateGen, stalePublished, maintRunning,
          dbClosed, returnToClosedCache>>

TypeOK ==
    /\ poolState \in {"running", "shutting_down", "shutdown"}
    /\ currentGen \in 0..MaxGen
    /\ available \in 0..(MaxConns + 3)
    /\ leased \in 0..(MaxConns + 3)
    /\ pendingCreates \in 0..(Cardinality(Clients) + 1)
    /\ totalConns \in 0..(MaxConns + 3)
    /\ clientState \in [Clients -> {"idle", "waiting", "creating", "holding", "done"}]
    /\ clientCreateGen \in [Clients -> 0..MaxGen]
    /\ stalePublished \in BOOLEAN
    /\ maintRunning \in BOOLEAN
    /\ dbClosed \in BOOLEAN
    /\ returnToClosedCache \in BOOLEAN

Init ==
    /\ poolState = "running"
    /\ currentGen = 0
    /\ available = 1
    /\ leased = 0
    /\ pendingCreates = 0
    /\ totalConns = 1
    /\ clientState = [c \in Clients |-> "idle"]
    /\ clientCreateGen = [c \in Clients |-> 0]
    /\ stalePublished = FALSE
    /\ maintRunning = TRUE
    /\ dbClosed = FALSE
    /\ returnToClosedCache = FALSE

\* Client acquires an immediately available connection.
AcquireFromAvailable(c) ==
    /\ poolState = "running"
    /\ clientState[c] \in {"idle", "waiting"}
    /\ available > 0
    /\ available' = available - 1
    /\ leased' = leased + 1
    /\ clientState' = [clientState EXCEPT ![c] = "holding"]
    /\ UNCHANGED <<poolState, currentGen, pendingCreates, totalConns,
                   clientCreateGen, stalePublished, maintRunning,
                   dbClosed, returnToClosedCache>>

\* Client finds available = 0 and reserves capacity to create a new connection outside lock.
StartCreateOutsideLock(c) ==
    /\ poolState = "running"
    /\ clientState[c] \in {"idle", "waiting"}
    /\ available = 0
    /\ IF SkipPendingReserve
       THEN totalConns < MaxConns
       ELSE totalConns + pendingCreates < MaxConns
    /\ pendingCreates' = pendingCreates + 1
    /\ clientState' = [clientState EXCEPT ![c] = "creating"]
    /\ clientCreateGen' = [clientCreateGen EXCEPT ![c] = currentGen]
    /\ UNCHANGED <<poolState, currentGen, available, leased, totalConns,
                   stalePublished, maintRunning, dbClosed, returnToClosedCache>>

\* Client finishes out-of-lock creation and re-acquires pool mutex.
FinishCreateOutsideLock(c) ==
    /\ clientState[c] = "creating"
    /\ pendingCreates > 0
    /\ pendingCreates' = pendingCreates - 1
    /\ IF poolState # "running"
       THEN /\ clientState' = [clientState EXCEPT ![c] = "done"]
            /\ UNCHANGED <<leased, totalConns, stalePublished>>
       ELSE IF clientCreateGen[c] # currentGen /\ ~SkipStaleGenCheck
            THEN \* Stale generation discarded outside mutex; client retries.
                 /\ clientState' = [clientState EXCEPT ![c] = "waiting"]
                 /\ UNCHANGED <<leased, totalConns, stalePublished>>
            ELSE /\ clientState' = [clientState EXCEPT ![c] = "holding"]
                 /\ leased' = leased + 1
                 /\ totalConns' = totalConns + 1
                 /\ stalePublished' = (stalePublished \/ (clientCreateGen[c] # currentGen))
    /\ UNCHANGED <<poolState, currentGen, available, clientCreateGen,
                   maintRunning, dbClosed, returnToClosedCache>>

\* Client waits when pool is at capacity.
EnterWait(c) ==
    /\ poolState = "running"
    /\ clientState[c] = "idle"
    /\ available = 0
    /\ totalConns + pendingCreates >= MaxConns
    /\ clientState' = [clientState EXCEPT ![c] = "waiting"]
    /\ UNCHANGED <<poolState, currentGen, available, leased, pendingCreates, totalConns,
                   clientCreateGen, stalePublished, maintRunning,
                   dbClosed, returnToClosedCache>>

\* Waiting client wakes and fails fast once pool enters shutting_down/shutdown.
WaitFailOnShutdown(c) ==
    /\ clientState[c] = "waiting"
    /\ poolState # "running"
    /\ clientState' = [clientState EXCEPT ![c] = "done"]
    /\ UNCHANGED <<poolState, currentGen, available, leased, pendingCreates, totalConns,
                   clientCreateGen, stalePublished, maintRunning,
                   dbClosed, returnToClosedCache>>

\* Holding client returns connection (plus CachedStatement returnToCache check).
ReleaseConnection(c) ==
    /\ clientState[c] = "holding"
    /\ clientState' = [clientState EXCEPT ![c] = "done"]
    /\ returnToClosedCache' =
        IF SkipCloseCacheGuard /\ dbClosed THEN TRUE ELSE returnToClosedCache
    /\ IF poolState = "running"
       THEN /\ leased' = leased - 1
            /\ available' = available + 1
            /\ UNCHANGED totalConns
       ELSE \* Pool shutting down: connection discarded, counters already zeroed on BeginShutdown.
            UNCHANGED <<available, leased, totalConns>>
    /\ UNCHANGED <<poolState, currentGen, pendingCreates, clientCreateGen,
                   stalePublished, maintRunning, dbClosed>>

\* refreshAll bumps generation and discards idle connections outside mutex.
RefreshAll ==
    /\ poolState = "running"
    /\ currentGen < MaxGen
    /\ currentGen' = currentGen + 1
    /\ totalConns' = totalConns - available
    /\ available' = 0
    /\ UNCHANGED <<poolState, leased, pendingCreates, clientState, clientCreateGen,
                   stalePublished, maintRunning, dbClosed, returnToClosedCache>>

\* Maintenance thread prunes an excess idle connection outside mutex.
MaintPruneIdle ==
    /\ poolState = "running"
    /\ maintRunning
    /\ available > 1
    /\ available' = available - 1
    /\ totalConns' = totalConns - 1
    /\ UNCHANGED <<poolState, currentGen, leased, pendingCreates, clientState,
                   clientCreateGen, stalePublished, maintRunning,
                   dbClosed, returnToClosedCache>>

\* Begin ConnectionPool::shutdown(): mark shutting_down, drain available, request maint stop.
BeginShutdown ==
    /\ poolState = "running"
    /\ poolState' = "shutting_down"
    /\ available' = 0
    /\ leased' = 0
    /\ totalConns' = 0
    /\ dbClosed' = TRUE
    /\ UNCHANGED <<currentGen, pendingCreates, clientState, clientCreateGen,
                   stalePublished, maintRunning, returnToClosedCache>>

\* Maintenance thread observes stop_requested() and exits.
MaintStop ==
    /\ poolState = "shutting_down"
    /\ maintRunning
    /\ maintRunning' = FALSE
    /\ UNCHANGED <<poolState, currentGen, available, leased, pendingCreates, totalConns,
                   clientState, clientCreateGen, stalePublished,
                   dbClosed, returnToClosedCache>>

\* shutdown() returns after joining maintenance thread (unless SkipMaintJoinOnShutdown).
FinishShutdown ==
    /\ poolState = "shutting_down"
    /\ (SkipMaintJoinOnShutdown \/ ~maintRunning)
    /\ poolState' = "shutdown"
    /\ UNCHANGED <<currentGen, available, leased, pendingCreates, totalConns,
                   clientState, clientCreateGen, stalePublished, maintRunning,
                   dbClosed, returnToClosedCache>>

TerminalStutter ==
    /\ poolState = "shutdown"
    /\ \A c \in Clients : clientState[c] \in {"idle", "done"}
    /\ UNCHANGED vars

Next ==
    \/ \E c \in Clients : AcquireFromAvailable(c)
    \/ \E c \in Clients : StartCreateOutsideLock(c)
    \/ \E c \in Clients : FinishCreateOutsideLock(c)
    \/ \E c \in Clients : EnterWait(c)
    \/ \E c \in Clients : WaitFailOnShutdown(c)
    \/ \E c \in Clients : ReleaseConnection(c)
    \/ RefreshAll
    \/ MaintPruneIdle
    \/ BeginShutdown
    \/ MaintStop
    \/ FinishShutdown
    \/ TerminalStutter

Fairness ==
    /\ \A c \in Clients : WF_vars(FinishCreateOutsideLock(c))
    /\ \A c \in Clients : WF_vars(ReleaseConnection(c))
    /\ \A c \in Clients : WF_vars(WaitFailOnShutdown(c))
    /\ WF_vars(MaintStop)
    /\ WF_vars(FinishShutdown)

Spec == Init /\ [][Next]_vars /\ Fairness

\* -------------------- Safety Invariants --------------------

CapacityBound ==
    (poolState = "running") => (totalConns + pendingCreates <= MaxConns)

AccountingConsistent ==
    (poolState = "running") => (available + leased = totalConns)

NoStalePublished ==
    ~stalePublished

NoWorkAfterShutdownReturns ==
    (poolState = "shutdown") => (available = 0 /\ ~maintRunning)

NoReturnToClosedCache ==
    ~returnToClosedCache

\* -------------------- Liveness Properties --------------------

ShutdownEventuallyCompletes ==
    (poolState = "shutting_down") ~> (poolState = "shutdown")

=============================================================================
