---- MODULE P2pSessionProtocol ----
EXTENDS Naturals

CONSTANTS
    MaxAdvance,
    MaxQueryOps,
    SkipDeferredTofuCommit,
    AllowQueryTofu,
    SkipBootstrapOperatorGate,
    SkipHistoryCheck

VARIABLES
    sessionMode,       \* "sync" | "query"
    initialTrust,      \* "unknown" | "tofu" | "operator"
    peerTrust,         \* "unknown" | "tofu" | "operator"
    allowFirstContact, \* BOOLEAN
    peerQuarantined,   \* BOOLEAN
    historyForked,     \* BOOLEAN
    localFrontier,     \* 0..2 (local durable counter for peer writer)
    peerFrontier,      \* 0..2 (peer's advertised counter for its writer)
    windowCounter,     \* 0..2 (negotiated bounded frontier)
    phase,             \* "init" | "hello_ok" | "window_ok" | "proof_ok" | "trusted" |
                       \* "bootstrap_done" | "delta_done" | "query_active" | "closed" | "rejected"
    prefixVerified,    \* BOOLEAN
    prefixMatches,     \* BOOLEAN
    pinCommitted,      \* BOOLEAN
    bootstrapUsed,     \* BOOLEAN
    deltaApplied,      \* BOOLEAN
    queryOpsServed     \* 0..MaxQueryOps

vars == <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
          historyForked, localFrontier, peerFrontier, windowCounter, phase,
          prefixVerified, prefixMatches, pinCommitted, bootstrapUsed,
          deltaApplied, queryOpsServed>>

Init ==
    /\ sessionMode \in {"sync", "query"}
    /\ initialTrust \in {"unknown", "tofu", "operator"}
    /\ peerTrust = initialTrust
    /\ allowFirstContact \in {FALSE, TRUE}
    /\ peerQuarantined \in {FALSE, TRUE}
    /\ historyForked \in {FALSE, TRUE}
    /\ localFrontier \in 0..2
    /\ peerFrontier \in 0..2
    /\ windowCounter = 0
    /\ phase = "init"
    /\ prefixVerified = FALSE
    /\ prefixMatches = FALSE
    /\ pinCommitted = FALSE
    /\ bootstrapUsed = FALSE
    /\ deltaApplied = FALSE
    /\ queryOpsServed = 0

\* Round 1 (sync): validate hello and preflight trust.
\* Deferred TOFU never pins at hello time unless SkipDeferredTofuCommit fault is injected.
SyncHelloPreflight ==
    /\ phase = "init"
    /\ sessionMode = "sync"
    /\ \/ /\ peerTrust /= "unknown"
          /\ phase' = "hello_ok"
          /\ UNCHANGED <<peerTrust, pinCommitted>>
       \/ /\ peerTrust = "unknown"
          /\ allowFirstContact
          /\ phase' = "hello_ok"
          /\ IF SkipDeferredTofuCommit
             THEN /\ peerTrust' = "tofu"
                  /\ pinCommitted' = TRUE
             ELSE UNCHANGED <<peerTrust, pinCommitted>>
       \/ /\ peerTrust = "unknown"
          /\ ~allowFirstContact
          /\ phase' = "rejected"
          /\ UNCHANGED <<peerTrust, pinCommitted>>
    /\ UNCHANGED <<sessionMode, initialTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Round 2 (sync): negotiate bounded writer window (clamped by MaxAdvance unless cold bootstrap).
SyncNegotiateWindow ==
    /\ phase = "hello_ok"
    /\ \/ /\ localFrontier > peerFrontier
          /\ phase' = "rejected"
          /\ UNCHANGED windowCounter
       \/ /\ localFrontier <= peerFrontier
          /\ LET bound == IF peerFrontier - localFrontier <= MaxAdvance
                          THEN peerFrontier
                          ELSE localFrontier + MaxAdvance
             IN windowCounter' = bound
          /\ phase' = "window_ok"
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, prefixVerified, prefixMatches,
                   pinCommitted, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Round 3 (sync): verify peer history proof against local durable prefix.
\* First-contact peers that fail prefix verification are rejected before TOFU pin commit.
SyncVerifyPrefix ==
    /\ phase = "window_ok"
    /\ prefixVerified' = TRUE
    /\ prefixMatches' = ~historyForked
    /\ IF ~historyForked
       THEN phase' = "proof_ok"
       ELSE IF initialTrust = "unknown"
            THEN phase' = "rejected"
            ELSE phase' = "proof_ok" \* Known peer proceeds to quarantine decision before delta
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   pinCommitted, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Round 4 (sync): commit deferred TOFU pin ONLY after prefix proof matched.
SyncFinalizeTrust ==
    /\ phase = "proof_ok"
    /\ IF initialTrust = "unknown"
       THEN /\ prefixMatches
            /\ peerTrust' = "tofu"
            /\ pinCommitted' = TRUE
       ELSE UNCHANGED <<peerTrust, pinCommitted>>
    /\ phase' = "trusted"
    /\ UNCHANGED <<sessionMode, initialTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Sync post-handshake history gate: forked or quarantined peer is rejected before data transfer.
SyncRejectForkOrQuarantine ==
    /\ phase = "trusted"
    /\ (historyForked \/ peerQuarantined \/ ~prefixMatches)
    /\ ~SkipHistoryCheck
    /\ peerQuarantined' = TRUE
    /\ phase' = "rejected"
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, historyForked,
                   localFrontier, peerFrontier, windowCounter, prefixVerified, prefixMatches,
                   pinCommitted, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Optional cold bootstrap phase: requires operator-enrolled trust AND zero local frontier.
SyncBootstrapOrSkip ==
    /\ phase = "trusted"
    /\ ((~historyForked /\ ~peerQuarantined /\ prefixMatches) \/ SkipHistoryCheck)
    /\ \/ /\ ((peerTrust = "operator" /\ localFrontier = 0) \/ SkipBootstrapOperatorGate)
          /\ bootstrapUsed' = TRUE
          /\ phase' = "bootstrap_done"
       \/ /\ bootstrapUsed' = FALSE
          /\ phase' = "bootstrap_done"
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, pinCommitted, deltaApplied, queryOpsServed>>

\* Delta exchange apply phase: validates history extension & applies staged deltas.
SyncApplyDeltas ==
    /\ phase = "bootstrap_done"
    /\ \/ /\ (historyForked \/ peerQuarantined) /\ ~SkipHistoryCheck
          /\ peerQuarantined' = TRUE
          /\ phase' = "rejected"
          /\ UNCHANGED deltaApplied
       \/ /\ ((~historyForked /\ ~peerQuarantined) \/ SkipHistoryCheck)
          /\ deltaApplied' = TRUE
          /\ phase' = "delta_done"
          /\ UNCHANGED peerQuarantined
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, historyForked,
                   localFrontier, peerFrontier, windowCounter, prefixVerified, prefixMatches,
                   pinCommitted, bootstrapUsed, queryOpsServed>>

SyncClose ==
    /\ phase = "delta_done"
    /\ phase' = "closed"
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, pinCommitted, bootstrapUsed,
                   deltaApplied, queryOpsServed>>

\* Query session handshake: NEVER allows TOFU first-contact or quarantined peers.
QueryHello ==
    /\ phase = "init"
    /\ sessionMode = "query"
    /\ \/ /\ peerTrust /= "unknown"
          /\ ~peerQuarantined
          /\ phase' = "query_active"
          /\ UNCHANGED <<peerTrust, pinCommitted>>
       \/ /\ AllowQueryTofu
          /\ peerTrust = "unknown"
          /\ allowFirstContact
          /\ ~peerQuarantined
          /\ peerTrust' = "tofu"
          /\ pinCommitted' = TRUE
          /\ phase' = "query_active"
       \/ /\ (peerTrust = "unknown" /\ (~AllowQueryTofu \/ ~allowFirstContact)) \/ peerQuarantined
          /\ phase' = "rejected"
          /\ UNCHANGED <<peerTrust, pinCommitted>>
    /\ UNCHANGED <<sessionMode, initialTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, bootstrapUsed, deltaApplied, queryOpsServed>>

\* Serve bounded remote_search / remote_fetch ops while active.
QueryServeOp ==
    /\ phase = "query_active"
    /\ queryOpsServed < MaxQueryOps
    /\ queryOpsServed' = queryOpsServed + 1
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter, phase,
                   prefixVerified, prefixMatches, pinCommitted, bootstrapUsed, deltaApplied>>

\* Client sends bye or hits op cap -> clean close.
QueryClose ==
    /\ phase = "query_active"
    /\ phase' = "closed"
    /\ UNCHANGED <<sessionMode, initialTrust, peerTrust, allowFirstContact, peerQuarantined,
                   historyForked, localFrontier, peerFrontier, windowCounter,
                   prefixVerified, prefixMatches, pinCommitted, bootstrapUsed,
                   deltaApplied, queryOpsServed>>

TerminalStutter ==
    /\ phase \in {"closed", "rejected"}
    /\ UNCHANGED vars

Next ==
    \/ SyncHelloPreflight
    \/ SyncNegotiateWindow
    \/ SyncVerifyPrefix
    \/ SyncFinalizeTrust
    \/ SyncRejectForkOrQuarantine
    \/ SyncBootstrapOrSkip
    \/ SyncApplyDeltas
    \/ SyncClose
    \/ QueryHello
    \/ QueryServeOp
    \/ QueryClose
    \/ TerminalStutter

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* --- Invariants -------------------------------------------------------------------------

TypeInvariant ==
    /\ sessionMode \in {"sync", "query"}
    /\ initialTrust \in {"unknown", "tofu", "operator"}
    /\ peerTrust \in {"unknown", "tofu", "operator"}
    /\ allowFirstContact \in BOOLEAN
    /\ peerQuarantined \in BOOLEAN
    /\ historyForked \in BOOLEAN
    /\ localFrontier \in 0..2
    /\ peerFrontier \in 0..2
    /\ windowCounter \in 0..2
    /\ phase \in {"init", "hello_ok", "window_ok", "proof_ok", "trusted",
                  "bootstrap_done", "delta_done", "query_active", "closed", "rejected"}
    /\ prefixVerified \in BOOLEAN
    /\ prefixMatches \in BOOLEAN
    /\ pinCommitted \in BOOLEAN
    /\ bootstrapUsed \in BOOLEAN
    /\ deltaApplied \in BOOLEAN
    /\ queryOpsServed \in 0..MaxQueryOps

\* TOFU must never pin an unknown peer before history prefix verification succeeds.
NoTofuBeforePrefixVerified ==
    (pinCommitted /\ initialTrust = "unknown") => (prefixVerified /\ prefixMatches)

\* Query sessions never serve unpinned, first-contact-TOFU, or quarantined peers.
NoQueryForUnpinnedOrQuarantined ==
    (queryOpsServed > 0 \/ phase = "query_active") =>
        (initialTrust /= "unknown" /\ ~peerQuarantined /\ ~pinCommitted)

\* Cold bootstrap requires explicit operator enrollment and durable zero local state.
NoBootstrapWithoutOperatorAndZero ==
    bootstrapUsed => (peerTrust = "operator" /\ localFrontier = 0)

\* Forked or quarantined peer history must never be applied.
NoApplyOnForkedHistory ==
    deltaApplied => (~historyForked /\ ~peerQuarantined)

\* Negotiated writer window stays within peer frontier and MaxAdvance cap.
WindowWithinNegotiatedBound ==
    (phase \in {"window_ok", "proof_ok", "trusted", "bootstrap_done", "delta_done"}) =>
        (windowCounter <= peerFrontier /\ windowCounter >= localFrontier /\
         (windowCounter - localFrontier) <= MaxAdvance)

\* Every session terminates in closed or rejected.
EventuallyTerminates == <>(phase \in {"closed", "rejected"})

====
