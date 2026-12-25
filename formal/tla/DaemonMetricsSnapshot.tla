----------------------- MODULE DaemonMetricsSnapshot -----------------------
(*
 * Formal safety specification for YAMS DaemonMetrics lock-free snapshot
 * publication, LifetimeCounters monotonic accumulation, freshness/retryAfterMs
 * contract, and bounded stopPolling/off-strand drain.
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    CacheMs,            \* Freshness budget in ticks (e.g. 2)
    MaxTime,            \* Maximum logical clock tick (e.g. 4)
    MaxRawCounter,      \* Maximum raw counter value (e.g. 3)
    BugTornRead,        \* TRUE: allow publishing fast/detailed timestamps non-atomically
    BugLifetimeRegress, \* TRUE: allow stale reader to observe old raw value out-of-order
    BugStaleRetry,      \* TRUE: allow retryAfterMs = 0 when snapshot is stale
    BugDanglingDrain    \* TRUE: allow stopPolling to return while off-strand work is active

VARIABLES
    now,                \* Logical clock (0..MaxTime)
    fastGen,            \* Published fast snapshot generation (0 = none)
    fastAt,             \* Timestamp of published fast snapshot
    detailGen,          \* Published detailed snapshot generation (0 = none)
    detailAt,           \* Timestamp of published detailed snapshot
    pubFastPending,     \* Non-atomic intermediate state when BugTornRead = TRUE
    rawCounter,         \* Live monotonic counter (may reset to 0 on engine rebuild)
    lastObservedRaw,    \* Last raw counter observed by LifetimeCounters
    lifetimeTotal,      \* Monotonic accumulated lifetime total
    prevLifetimeTotal,  \* Previous lifetime total seen by any reader
    readerStale,        \* Last reader's observed stale flag
    readerRetryMs,      \* Last reader's observed retryAfterMs
    pollingActive,      \* Whether background polling loop is active
    offStrandActive,    \* Count of in-flight off-strand collectors
    stopped,            \* TRUE once stopPolling() has returned
    destroyed,          \* TRUE once ~DaemonMetrics() has run
    danglingAccess      \* TRUE if off-strand collector touched destroyed object

vars == <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
          rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
          readerStale, readerRetryMs, pollingActive, offStrandActive,
          stopped, destroyed, danglingAccess>>

Init ==
    /\ now = 0
    /\ fastGen = 0
    /\ fastAt = 0
    /\ detailGen = 0
    /\ detailAt = 0
    /\ pubFastPending = FALSE
    /\ rawCounter = 0
    /\ lastObservedRaw = 0
    /\ lifetimeTotal = 0
    /\ prevLifetimeTotal = 0
    /\ readerStale = FALSE
    /\ readerRetryMs = 0
    /\ pollingActive = TRUE
    /\ offStrandActive = 0
    /\ stopped = FALSE
    /\ destroyed = FALSE
    /\ danglingAccess = FALSE

TickClock ==
    /\ ~destroyed
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, offStrandActive,
                   stopped, destroyed, danglingAccess>>

\* Atomic publication of a new (fast, optional detailed) snapshot bundle.
PublishAtomic ==
    /\ pollingActive
    /\ ~stopped
    /\ ~destroyed
    /\ ~pubFastPending
    /\ fastGen < MaxTime + 1
    /\ fastGen' = fastGen + 1
    /\ fastAt' = now
    /\ detailGen' = detailGen + 1
    /\ detailAt' = now
    /\ UNCHANGED <<now, pubFastPending, rawCounter, lastObservedRaw,
                   lifetimeTotal, prevLifetimeTotal, readerStale, readerRetryMs,
                   pollingActive, offStrandActive, stopped, destroyed, danglingAccess>>

\* Buggy non-atomic publication: fastGen advances before fastAt is updated.
PublishTornStep1 ==
    /\ BugTornRead
    /\ pollingActive
    /\ ~stopped
    /\ ~destroyed
    /\ ~pubFastPending
    /\ now > fastAt
    /\ fastGen' = fastGen + 1
    /\ pubFastPending' = TRUE
    /\ UNCHANGED <<now, fastAt, detailGen, detailAt, rawCounter, lastObservedRaw,
                   lifetimeTotal, prevLifetimeTotal, readerStale, readerRetryMs,
                   pollingActive, offStrandActive, stopped, destroyed, danglingAccess>>

\* Raw counter increments or resets (simulating search engine rebuild).
IncRawCounter ==
    /\ ~destroyed
    /\ rawCounter < MaxRawCounter
    /\ rawCounter' = rawCounter + 1
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, offStrandActive,
                   stopped, destroyed, danglingAccess>>

ResetRawCounter ==
    /\ ~destroyed
    /\ rawCounter > 0
    /\ rawCounter' = 0
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, offStrandActive,
                   stopped, destroyed, danglingAccess>>

\* Serialized LifetimeCounters observation (correct: delta = current - last if >= else current).
ObserveLifetime ==
    /\ ~destroyed
    /\ lifetimeTotal < MaxRawCounter * 2
    /\ LET delta == IF rawCounter >= lastObservedRaw
                    THEN rawCounter - lastObservedRaw
                    ELSE rawCounter
       IN /\ prevLifetimeTotal' = lifetimeTotal
          /\ lifetimeTotal' = lifetimeTotal + delta
          /\ lastObservedRaw' = rawCounter
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, readerStale, readerRetryMs, pollingActive,
                   offStrandActive, stopped, destroyed, danglingAccess>>

\* Buggy out-of-order lifetime observation that overwrites lifetimeTotal downward.
ObserveLifetimeBug ==
    /\ BugLifetimeRegress
    /\ ~destroyed
    /\ lifetimeTotal > 0
    /\ prevLifetimeTotal' = lifetimeTotal
    /\ lifetimeTotal' = lifetimeTotal - 1
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, readerStale, readerRetryMs,
                   pollingActive, offStrandActive, stopped, destroyed, danglingAccess>>

\* Reader evaluates freshness and retryAfterMs on published snapshot.
ReadSnapshot ==
    /\ ~destroyed
    /\ LET age == IF fastGen = 0 THEN CacheMs ELSE now - fastAt
           isStale == (fastGen = 0) \/ (age >= CacheMs)
           retry == IF ~isStale THEN 0
                    ELSE IF BugStaleRetry THEN 0
                    ELSE IF age < 1 THEN 1 ELSE age
       IN /\ readerStale' = isStale
          /\ readerRetryMs' = retry
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   pollingActive, offStrandActive, stopped, destroyed, danglingAccess>>

\* Off-strand collector lifecycle.
StartOffStrand ==
    /\ pollingActive
    /\ ~stopped
    /\ ~destroyed
    /\ offStrandActive = 0
    /\ offStrandActive' = 1
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, stopped,
                   destroyed, danglingAccess>>

FinishOffStrand ==
    /\ offStrandActive > 0
    /\ offStrandActive' = offStrandActive - 1
    /\ danglingAccess' = (danglingAccess \/ destroyed)
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, stopped, destroyed>>

\* stopPolling() drains off-strand work before returning (unless BugDanglingDrain).
StopPolling ==
    /\ ~stopped
    /\ ~destroyed
    /\ (BugDanglingDrain \/ offStrandActive = 0)
    /\ pollingActive' = FALSE
    /\ stopped' = TRUE
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, offStrandActive, destroyed, danglingAccess>>

Destroy ==
    /\ stopped
    /\ ~destroyed
    /\ destroyed' = TRUE
    /\ UNCHANGED <<now, fastGen, fastAt, detailGen, detailAt, pubFastPending,
                   rawCounter, lastObservedRaw, lifetimeTotal, prevLifetimeTotal,
                   readerStale, readerRetryMs, pollingActive, offStrandActive,
                   stopped, danglingAccess>>

Done ==
    /\ destroyed
    /\ offStrandActive = 0
    /\ UNCHANGED vars

Next ==
    \/ TickClock
    \/ PublishAtomic
    \/ PublishTornStep1
    \/ IncRawCounter
    \/ ResetRawCounter
    \/ ObserveLifetime
    \/ ObserveLifetimeBug
    \/ ReadSnapshot
    \/ StartOffStrand
    \/ FinishOffStrand
    \/ StopPolling
    \/ Destroy
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---

\* 1. No torn snapshot publication (fastGen and fastAt advance atomically).
NoTornSnapshot == ~pubFastPending /\ (fastGen > 0 => fastAt <= now) /\ (detailGen > 0 => detailAt <= now)

\* 2. Lifetime totals are strictly non-decreasing even across raw counter resets.
LifetimeMonotonic == lifetimeTotal >= prevLifetimeTotal

\* 3. Freshness / retryAfterMs contract: stale iff retryAfterMs > 0.
RetryAfterMatchesStale == (readerStale <=> (readerRetryMs > 0))

\* 4. Bounded shutdown: off-strand collectors never dereference destroyed DaemonMetrics.
NoDanglingOffStrand == ~danglingAccess

=============================================================================
