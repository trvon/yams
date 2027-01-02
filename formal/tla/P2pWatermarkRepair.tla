------------------------- MODULE P2pWatermarkRepair -------------------------
\* Formal safety & liveness model for YAMS daemon P2P watermark/epoch repair:
\*   1. Anti-rollback preservation: inbound handshake with peerWatermark > localCounter
\*      in the same corpus_epoch is ALWAYS rejected (p2p_protocol.cpp:makeLocalWindowFrontier).
\*   2. RepairService visibility: a rejected watermark handshake is detected by
\*      RepairService::repairP2pWatermark (`yams repair --p2p --dry-run`) as a pending
\*      divergence requiring explicit epoch advance.
\*   3. Fail-closed operator gate: corpus_epoch NEVER advances automatically on an
\*      inbound network packet; only explicit operator-triggered repair advances epoch.
\*   4. Atomic epoch alignment: advancing corpus_epoch archives the retired op-store
\*      for audit and atomically aligns config.toml, sync-writers.json, and
\*      authenticated-store-v1.json before P2P resumes running.

EXTENDS Naturals

CONSTANTS
    MaxEpoch,                 \* e.g. 2
    MaxCounter,               \* e.g. 2
    AllowRollbackBypass,      \* Fault: accept peerWatermark > localCounter at same epoch
    AllowAutoAdvanceOnPacket, \* Fault: auto-advance epoch on inbound handshake failure
    SkipAtomicManifestSync,   \* Fault: advance config+store without updating sync-writers.json
    SkipArchiveOldStore,      \* Fault: drop old op-store without archiving retired epoch
    SkipSurfaceToRepair       \* Fault: reject watermark handshake without flagging RepairService

VARIABLES
    configEpoch,       \* 1..MaxEpoch (config.toml [memory_sync].corpus_epoch)
    manifestEpoch,     \* 1..MaxEpoch (sync-writers.json corpus_epoch)
    storeEpoch,        \* 1..MaxEpoch (p2p/authenticated-store-v1.json corpus_epoch)
    localCounter,      \* 0..MaxCounter (local op-store writer counter)
    archivedEpochs,    \* SUBSET (1..MaxEpoch) preserved p2p.epoch<N>.bak backups
    p2pState,          \* "running" | "repairing" | "degraded"
    repairPending,     \* BOOLEAN: RepairService surfaces P2P watermark/epoch issue
    operatorRepaired,  \* BOOLEAN: explicit operator repair has executed
    peerEpoch,         \* 1..MaxEpoch (phone's paired corpus_epoch)
    peerWatermark,     \* 0..MaxCounter (phone's stored watermark for local writer)
    handshakeResult    \* "none" | "ok" | "rejected_watermark" | "rejected_epoch"

vars == <<configEpoch, manifestEpoch, storeEpoch, localCounter, archivedEpochs,
          p2pState, repairPending, operatorRepaired, peerEpoch, peerWatermark,
          handshakeResult>>

Init ==
    /\ configEpoch = 1
    /\ manifestEpoch = 1
    /\ storeEpoch = 1
    /\ localCounter \in 0..MaxCounter
    /\ archivedEpochs = {}
    /\ p2pState = "running"
    /\ repairPending = FALSE
    /\ operatorRepaired = FALSE
    /\ peerEpoch = 1
    /\ peerWatermark \in 0..MaxCounter
    /\ handshakeResult = "none"

\* --- Inbound Handshake (p2p_protocol.cpp:makeLocalWindowFrontier) ---
InboundHandshake ==
    /\ p2pState = "running"
    /\ \/ \* Epoch mismatch
          /\ peerEpoch /= storeEpoch
          /\ handshakeResult' = "rejected_epoch"
          /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter,
                         archivedEpochs, p2pState, repairPending, operatorRepaired,
                         peerEpoch, peerWatermark>>
       \/ \* Same epoch, peer watermark ahead of local authenticated history
          /\ peerEpoch = storeEpoch
          /\ peerWatermark > localCounter
          /\ IF AllowRollbackBypass
             THEN /\ handshakeResult' = "ok"
                  /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter,
                                 archivedEpochs, p2pState, repairPending, operatorRepaired,
                                 peerEpoch, peerWatermark>>
             ELSE IF AllowAutoAdvanceOnPacket /\ storeEpoch < MaxEpoch
                  THEN \* Fault: unauthenticated packet advances epoch without operator
                       /\ configEpoch' = storeEpoch + 1
                       /\ manifestEpoch' = storeEpoch + 1
                       /\ storeEpoch' = storeEpoch + 1
                       /\ localCounter' = 0
                       /\ archivedEpochs' = archivedEpochs \cup {storeEpoch}
                       /\ handshakeResult' = "rejected_watermark"
                       /\ repairPending' = TRUE
                       /\ UNCHANGED <<p2pState, operatorRepaired, peerEpoch, peerWatermark>>
                  ELSE /\ handshakeResult' = "rejected_watermark"
                       /\ repairPending' = IF SkipSurfaceToRepair THEN repairPending ELSE TRUE
                       /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter,
                                      archivedEpochs, p2pState, operatorRepaired,
                                      peerEpoch, peerWatermark>>
       \/ \* Same epoch, valid watermark
          /\ peerEpoch = storeEpoch
          /\ peerWatermark <= localCounter
          /\ handshakeResult' = "ok"
          /\ repairPending' = FALSE
          /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter,
                         archivedEpochs, p2pState, operatorRepaired, peerEpoch, peerWatermark>>

\* --- Explicit Operator Repair (RepairService::repairP2pEpoch) ---
\* Step 1: Begin repair only when RepairService has flagged divergence (or explicit request)
\* and epoch can advance. Stops P2P listener before mutating store/config.
BeginOperatorRepair ==
    /\ p2pState = "running"
    /\ repairPending
    /\ storeEpoch < MaxEpoch
    /\ p2pState' = "repairing"
    /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter, archivedEpochs,
                   repairPending, operatorRepaired, peerEpoch, peerWatermark, handshakeResult>>

\* Step 2: Archive retired op-store, atomically align config + manifest + store to epoch+1,
\* and resume P2P running cleanly at counter 0.
CommitOperatorRepair ==
    /\ p2pState = "repairing"
    /\ storeEpoch < MaxEpoch
    /\ LET nextEpoch == storeEpoch + 1
       IN /\ configEpoch' = nextEpoch
          /\ manifestEpoch' = IF SkipAtomicManifestSync THEN manifestEpoch ELSE nextEpoch
          /\ storeEpoch' = nextEpoch
          /\ localCounter' = 0
          /\ archivedEpochs' = IF SkipArchiveOldStore
                               THEN archivedEpochs
                               ELSE archivedEpochs \cup {storeEpoch}
          /\ p2pState' = "running"
          /\ repairPending' = FALSE
          /\ operatorRepaired' = TRUE
          /\ handshakeResult' = "none"
    /\ UNCHANGED <<peerEpoch, peerWatermark>>

\* --- Operator Re-Pairs Phone on the New Epoch (yams p2p pair) ---
RePairPeerToNewEpoch ==
    /\ p2pState = "running"
    /\ operatorRepaired
    /\ peerEpoch < storeEpoch
    /\ peerEpoch' = storeEpoch
    /\ peerWatermark' = 0
    /\ handshakeResult' = "none"
    /\ UNCHANGED <<configEpoch, manifestEpoch, storeEpoch, localCounter, archivedEpochs,
                   p2pState, repairPending, operatorRepaired>>

Done ==
    /\ UNCHANGED vars

Next ==
    \/ InboundHandshake
    \/ BeginOperatorRepair
    \/ CommitOperatorRepair
    \/ RePairPeerToNewEpoch
    \/ Done

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(InboundHandshake)
    /\ WF_vars(BeginOperatorRepair)
    /\ WF_vars(CommitOperatorRepair)
    /\ WF_vars(RePairPeerToNewEpoch)

\* --- Safety Invariants ---

\* 1. Anti-rollback is never bypassed: a peer ahead of local history in the same epoch
\*    never gets an "ok" handshake.
NoRollbackBypass ==
    ~(handshakeResult = "ok" /\ peerEpoch = storeEpoch /\ peerWatermark > localCounter)

\* 2. Corpus epoch never advances without explicit operator repair.
NoUnauthenticatedEpochAdvance ==
    storeEpoch > 1 => operatorRepaired

\* 3. Whenever P2P is running, config.toml, sync-writers.json, and authenticated-store-v1.json
\*    agree on the exact same corpus_epoch.
EpochTripleAligned ==
    p2pState = "running" => (configEpoch = manifestEpoch /\ manifestEpoch = storeEpoch)

\* 4. Every retired epoch's op-store is preserved in archivedEpochs for audit.
RetiredEpochsArchived ==
    \A e \in 1..(storeEpoch - 1) : e \in archivedEpochs

\* 5. A rejected watermark handshake is always surfaced to RepairService.
DivergenceSurfacedToRepair ==
    handshakeResult = "rejected_watermark" => repairPending

\* --- Liveness Property ---
\* Any starting state (including watermark divergence) eventually converges to handshakeResult = "ok".
EventualRecovery ==
    <>(handshakeResult = "ok")

=============================================================================
