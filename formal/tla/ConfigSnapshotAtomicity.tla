--------------------- MODULE ConfigSnapshotAtomicity ---------------------
EXTENDS Naturals, FiniteSets

(*
 * Formal model for atomic TOML config writes (temp + rename) and
 * (size, mtime)-validated TOML snapshot caching with write invalidation.
 *
 * Models:
 *   - AtomicWrite: temp-file + atomic rename vs truncate-in-place
 *   - StatAfterRead: verify (size, mtime) matches after reading file content
 *                    (prevents caching new content under stale stat metadata)
 *   - InvalidateOnWrite: explicitly invalidate cache on every committed write
 *   - CrashRecovery: crash during write leaves disk at complete prev or next version
 *)

CONSTANTS
    MaxVersion,        \* Maximum config version (e.g. 3)
    AtomicWrite,       \* TRUE: temp+rename; FALSE: truncate-in-place (visible partial state)
    ValidatePostStat,  \* TRUE: re-stat after read; FALSE: stat-before-read skew
    InvalidateOnWrite  \* TRUE: write invalidates cache; FALSE: stale cache after same-tick write

VARIABLES
    diskVer,           \* Current committed config version on disk (1..MaxVersion)
    diskPartial,       \* BOOLEAN: TRUE if disk file is currently truncated/half-written
    diskTick,          \* Monotonic mtime/size fingerprint (1..MaxVersion)
    cacheValid,        \* BOOLEAN: whether TOML cache holds an entry
    cacheVer,          \* Content version stored in cache
    cacheTick,         \* Fingerprint stored in cache
    readerSawPartial,  \* BOOLEAN: reader observed truncated/partial file
    readerSawStale,    \* BOOLEAN: reader observed stale cached content after write committed
    cacheSkewed,       \* BOOLEAN: cache holds content != version for its recorded tick
    writePhase,        \* "IDLE" | "WRITING"
    pendingVer,        \* Target version of in-flight write
    readPhase,         \* "IDLE" | "STATED"
    readStatTick       \* Fingerprint observed before read

vars == <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
          readerSawPartial, readerSawStale, cacheSkewed, writePhase, pendingVer,
          readPhase, readStatTick>>

Init ==
    /\ diskVer = 1
    /\ diskPartial = FALSE
    /\ diskTick = 1
    /\ cacheValid = FALSE
    /\ cacheVer = 0
    /\ cacheTick = 0
    /\ readerSawPartial = FALSE
    /\ readerSawStale = FALSE
    /\ cacheSkewed = FALSE
    /\ writePhase = "IDLE"
    /\ pendingVer = 0
    /\ readPhase = "IDLE"
    /\ readStatTick = 0

\* Begin writing next version
BeginWrite ==
    /\ writePhase = "IDLE"
    /\ diskVer < MaxVersion
    /\ writePhase' = "WRITING"
    /\ pendingVer' = diskVer + 1
    /\ diskPartial' = ~AtomicWrite
    /\ UNCHANGED <<diskVer, diskTick, cacheValid, cacheVer, cacheTick,
                   readerSawPartial, readerSawStale, cacheSkewed, readPhase, readStatTick>>

\* Commit write (atomic rename or finish in-place write)
CommitWrite ==
    /\ writePhase = "WRITING"
    /\ diskVer' = pendingVer
    /\ diskPartial' = FALSE
    \* Same-second mtime collision possible when diskTick doesn't advance
    /\ diskTick' = IF InvalidateOnWrite THEN diskTick + 1 ELSE diskTick
    /\ cacheValid' = IF InvalidateOnWrite THEN FALSE ELSE cacheValid
    /\ writePhase' = "IDLE"
    /\ pendingVer' = 0
    /\ UNCHANGED <<cacheVer, cacheTick, readerSawPartial, readerSawStale, cacheSkewed,
                   readPhase, readStatTick>>

\* Crash mid-write: with AtomicWrite temp file is discarded; without it disk stays partial
CrashMidWrite ==
    /\ writePhase = "WRITING"
    /\ writePhase' = "IDLE"
    /\ pendingVer' = 0
    /\ UNCHANGED <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
                   readerSawPartial, readerSawStale, cacheSkewed, readPhase, readStatTick>>

\* Reader step 1: check cache or stat disk
ReaderStart ==
    /\ readPhase = "IDLE"
    /\ IF diskPartial THEN
           /\ readerSawPartial' = TRUE
           /\ UNCHANGED <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
                          readerSawStale, cacheSkewed, writePhase, pendingVer, readPhase, readStatTick>>
       ELSE IF cacheValid /\ cacheTick = diskTick THEN
           /\ readerSawStale' = (readerSawStale \/ (cacheVer /= diskVer))
           /\ UNCHANGED <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
                          readerSawPartial, cacheSkewed, writePhase, pendingVer, readPhase, readStatTick>>
       ELSE
           /\ readPhase' = "STATED"
           /\ readStatTick' = diskTick
           /\ UNCHANGED <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
                          readerSawPartial, readerSawStale, cacheSkewed, writePhase, pendingVer>>

\* Reader step 2: read disk content and populate cache (if post-stat agrees)
ReaderComplete ==
    /\ readPhase = "STATED"
    /\ readPhase' = "IDLE"
    /\ readStatTick' = 0
    /\ IF diskPartial THEN
           /\ readerSawPartial' = TRUE
           /\ UNCHANGED <<diskVer, diskPartial, diskTick, cacheValid, cacheVer, cacheTick,
                          readerSawStale, cacheSkewed, writePhase, pendingVer>>
       ELSE
           /\ LET storeInCache == (~ValidatePostStat) \/ (diskTick = readStatTick)
              IN
              /\ IF storeInCache THEN
                     /\ cacheValid' = TRUE
                     /\ cacheVer' = diskVer
                     /\ cacheTick' = readStatTick
                     /\ cacheSkewed' = (cacheSkewed \/ (diskTick /= readStatTick))
                 ELSE
                     /\ UNCHANGED <<cacheValid, cacheVer, cacheTick, cacheSkewed>>
              /\ UNCHANGED <<diskVer, diskPartial, diskTick, readerSawPartial,
                             readerSawStale, writePhase, pendingVer>>

Done ==
    /\ diskVer = MaxVersion
    /\ writePhase = "IDLE"
    /\ readPhase = "IDLE"
    /\ ~diskPartial
    /\ UNCHANGED vars

Next ==
    \/ BeginWrite
    \/ CommitWrite
    \/ CrashMidWrite
    \/ ReaderStart
    \/ ReaderComplete
    \/ Done

Spec == Init /\ [][Next]_vars

(* --- Safety Invariants --- *)

AtomicVisibility == ~readerSawPartial
NoStaleCacheAfterWrite == ~readerSawStale
NoStatReadCacheSkew == ~cacheSkewed
CrashSafeDisk == (writePhase = "IDLE") => (~diskPartial)

=============================================================================
