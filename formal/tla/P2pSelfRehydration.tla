---- MODULE P2pSelfRehydration ----
EXTENDS Naturals

\* Models signed self-history rehydration when a pinned peer B holds a higher
\* authenticated watermark P for node A than A's own local op-store L (L < P),
\* e.g. after A wiped its data dir or restored an older backup while retaining
\* its signing key and peer trust pin.
\*
\* Fault-injection constants (all FALSE in the verified protocol):
\*   AllowFirstContactRehydrate - permit unknown/TOFU peers to trigger rehydration
\*   SkipPrefixCheck            - accept rehydration even when L > 0 prefix hashes diverge
\*   SkipSignatureCheck         - apply peer-delivered self ops without Ed25519/chain check
\*   QuarantineSelfOnTamper     - wrongly quarantine localNodeId on bad peer-supplied self ops

CONSTANTS
    MaxCounter,
    AllowFirstContactRehydrate,
    SkipPrefixCheck,
    SkipSignatureCheck,
    QuarantineSelfOnTamper

VARIABLES
    peerPinned,        \* BOOLEAN: peer B is already pinned (not first-contact TOFU)
    localQuarantined,  \* BOOLEAN: node A has quarantined itself (must NEVER become TRUE)
    peerQuarantined,   \* BOOLEAN: node B has quarantined node A
    localCounter,      \* 0..MaxCounter (A's local durable watermark L)
    peerCounter,       \* 0..MaxCounter (B's durable watermark P for writer A)
    prefixForked,      \* BOOLEAN: for L > 0, A's local prefix 1..L diverges from B's
    peerForgedOps,     \* BOOLEAN: B attempts to deliver forged/tampered ops claiming origin A
    phase,             \* "init" | "eligible" | "prefix_checked" | "rehydrated" | "rejected"
    selfOpsApplied,    \* BOOLEAN: A applied self-history ops from B
    initialLocal       \* 0..MaxCounter (recorded L at session start)

vars == <<peerPinned, localQuarantined, peerQuarantined, localCounter, peerCounter,
          prefixForked, peerForgedOps, phase, selfOpsApplied, initialLocal>>

Init ==
    /\ peerPinned \in {FALSE, TRUE}
    /\ localQuarantined = FALSE
    /\ peerQuarantined \in {FALSE, TRUE}
    /\ localCounter \in 0..MaxCounter
    /\ peerCounter \in 0..MaxCounter
    /\ localCounter < peerCounter
    /\ prefixForked \in {FALSE, TRUE}
    /\ (localCounter = 0 => ~prefixForked)
    /\ peerForgedOps \in {FALSE, TRUE}
    /\ phase = "init"
    /\ selfOpsApplied = FALSE
    /\ initialLocal = localCounter

\* Round 1-3: check eligibility for self-history rehydration.
\* Only pinned, non-quarantined peers may enter rehydration.
CheckEligibility ==
    /\ phase = "init"
    /\ IF peerQuarantined
       THEN phase' = "rejected"
       ELSE IF ~peerPinned /\ ~AllowFirstContactRehydrate
            THEN phase' = "rejected"
            ELSE phase' = "eligible"
    /\ UNCHANGED <<peerPinned, localQuarantined, peerQuarantined, localCounter, peerCounter,
                   prefixForked, peerForgedOps, selfOpsApplied, initialLocal>>

\* Round 4: verify A's prefix commitment at L against B's stored commitment at L.
\* If L > 0 and prefixes diverge, B MUST reject and quarantine A (real fork).
VerifyPrefix ==
    /\ phase = "eligible"
    /\ IF localCounter > 0 /\ prefixForked /\ ~SkipPrefixCheck
       THEN /\ phase' = "rejected"
            /\ peerQuarantined' = TRUE
       ELSE /\ phase' = "prefix_checked"
            /\ UNCHANGED peerQuarantined
    /\ UNCHANGED <<peerPinned, localQuarantined, localCounter, peerCounter,
                   prefixForked, peerForgedOps, selfOpsApplied, initialLocal>>

\* Delta exchange: B sends A's own signed ops (L+1..P). A verifies Ed25519 signatures
\* and hash-chain commitment against B's advertised frontier before applying.
\* Tampered/forged ops MUST fail closed without advancing localCounter or self-quarantining.
ApplySelfHistory ==
    /\ phase = "prefix_checked"
    /\ IF peerForgedOps /\ ~SkipSignatureCheck
       THEN /\ phase' = "rejected"
            /\ localQuarantined' = QuarantineSelfOnTamper
            /\ UNCHANGED <<localCounter, selfOpsApplied>>
       ELSE /\ localCounter' = peerCounter
            /\ selfOpsApplied' = TRUE
            /\ phase' = "rehydrated"
            /\ UNCHANGED localQuarantined
    /\ UNCHANGED <<peerPinned, peerQuarantined, peerCounter,
                   prefixForked, peerForgedOps, initialLocal>>

Done ==
    /\ phase \in {"rehydrated", "rejected"}
    /\ UNCHANGED vars

Next ==
    \/ CheckEligibility
    \/ VerifyPrefix
    \/ ApplySelfHistory
    \/ Done

Spec == Init /\ [][Next]_vars

\* Safety Invariants
TypeOK ==
    /\ peerPinned \in BOOLEAN
    /\ localQuarantined \in BOOLEAN
    /\ peerQuarantined \in BOOLEAN
    /\ localCounter \in 0..MaxCounter
    /\ peerCounter \in 0..MaxCounter
    /\ initialLocal \in 0..MaxCounter
    /\ prefixForked \in BOOLEAN
    /\ peerForgedOps \in BOOLEAN
    /\ phase \in {"init", "eligible", "prefix_checked", "rehydrated", "rejected"}
    /\ selfOpsApplied \in BOOLEAN

\* First-contact (unpinned) peers can NEVER trigger self-history rehydration.
NoFirstContactRollback ==
    (phase \in {"eligible", "prefix_checked", "rehydrated"}) => peerPinned

\* A node with a forked local prefix (L > 0) can NEVER be rehydrated.
NoForkRehydration ==
    selfOpsApplied => ~(initialLocal > 0 /\ prefixForked)

\* Forged or tampered self ops can NEVER advance localCounter.
NoForgedSelfOps ==
    selfOpsApplied => ~peerForgedOps

\* Receiving tampered self ops from a peer must NEVER cause local self-quarantine.
NeverSelfQuarantine ==
    ~localQuarantined

\* After verified rehydration, watermark advances monotonically to peerCounter.
MonotonicWatermarkRecovery ==
    (phase = "rehydrated") => (localCounter = peerCounter /\ localCounter > initialLocal)

====
