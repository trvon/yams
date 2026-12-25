------------------------- MODULE MemorySyncRecovery -------------------------
\* Formal safety model for YAMS MemorySyncLoop clean-room recovery core:
\*   1. Unified signed control-artifact codec (domain-separated signature & tamper check)
\*   2. Tamper-proof SweepStore decode memo (keyed by digest of exact serialized bytes)
\*   3. Runtime-trust gate (revoked/reader writes rejected even on memoized envelopes)
\*   4. Staged erase linearization (prepared erase committed to history cannot be cancelled)

EXTENDS Naturals

CONSTANTS
    CheckArtifactSig,   \* TRUE: verifyControlArtifact validates domain & signature
    KeyMemoByDigest,    \* TRUE: SweepStore positive-only memo keys on SHA256(rowBytes), FALSE: logicalKey
    EnforceTrustOnHit,  \* TRUE: runtime-trust gate runs even on cached/memoized envelopes
    GuardCommittedErase \* TRUE: cancelStagedErase refuses cancellation once committed in history

VARIABLES
    \* Signed control artifact state: "valid" | "tampered"
    artifactState,
    artifactAccepted,
    \* SweepStore row state: "valid" | "tampered"
    sweepRowState,
    sweepMemoHasKey,
    sweepMemoHasDigest,
    sweepAcceptedTampered,
    \* Runtime trust state for a writer whose envelope was previously verified
    writerRole,          \* "writer" | "revoked"
    revokedWriteAccepted,
    \* Staged erase linearization state
    eraseState,          \* "idle" | "prepared" | "committed" | "cancelled"
    historyHasErase,
    cancelledCommitted

vars == <<artifactState, artifactAccepted,
          sweepRowState, sweepMemoHasKey, sweepMemoHasDigest, sweepAcceptedTampered,
          writerRole, revokedWriteAccepted,
          eraseState, historyHasErase, cancelledCommitted>>

Init ==
    /\ artifactState = "valid"
    /\ artifactAccepted = FALSE
    /\ sweepRowState = "valid"
    /\ sweepMemoHasKey = FALSE
    /\ sweepMemoHasDigest = FALSE
    /\ sweepAcceptedTampered = FALSE
    /\ writerRole = "writer"
    /\ revokedWriteAccepted = FALSE
    /\ eraseState = "idle"
    /\ historyHasErase = FALSE
    /\ cancelledCommitted = FALSE

\* --- Control Artifact Codec ---
TamperArtifact ==
    /\ artifactState = "valid"
    /\ artifactState' = "tampered"
    /\ UNCHANGED <<artifactAccepted, sweepRowState, sweepMemoHasKey, sweepMemoHasDigest,
                   sweepAcceptedTampered, writerRole, revokedWriteAccepted,
                   eraseState, historyHasErase, cancelledCommitted>>

LoadControlArtifact ==
    /\ ~artifactAccepted
    /\ IF CheckArtifactSig THEN artifactState = "valid" ELSE TRUE
    /\ artifactAccepted' = (artifactState = "tampered")
    /\ UNCHANGED <<artifactState, sweepRowState, sweepMemoHasKey, sweepMemoHasDigest,
                   sweepAcceptedTampered, writerRole, revokedWriteAccepted,
                   eraseState, historyHasErase, cancelledCommitted>>

\* --- SweepStore Decode Memo ---
VerifyAndPopulateMemo ==
    /\ sweepRowState = "valid"
    /\ ~sweepMemoHasDigest
    /\ sweepMemoHasKey' = TRUE
    /\ sweepMemoHasDigest' = TRUE
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepAcceptedTampered,
                   writerRole, revokedWriteAccepted, eraseState, historyHasErase,
                   cancelledCommitted>>

TamperSweepRow ==
    /\ sweepRowState = "valid"
    /\ sweepMemoHasDigest
    /\ sweepRowState' = "tampered"
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepMemoHasKey, sweepMemoHasDigest,
                   sweepAcceptedTampered, writerRole, revokedWriteAccepted,
                   eraseState, historyHasErase, cancelledCommitted>>

DecodeSweepRow ==
    /\ sweepRowState = "tampered"
    /\ ~sweepAcceptedTampered
    /\ LET memoHit == IF KeyMemoByDigest
                      THEN FALSE   \* 1-bit tamper produces a different SHA-256 digest
                      ELSE sweepMemoHasKey
       IN IF memoHit
          THEN sweepAcceptedTampered' = TRUE
          ELSE sweepAcceptedTampered' = FALSE
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, writerRole, revokedWriteAccepted,
                   eraseState, historyHasErase, cancelledCommitted>>

\* --- Runtime Trust Gate ---
RevokeWriter ==
    /\ writerRole = "writer"
    /\ sweepMemoHasDigest
    /\ writerRole' = "revoked"
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, sweepAcceptedTampered, revokedWriteAccepted,
                   eraseState, historyHasErase, cancelledCommitted>>

AcceptCachedEnvelope ==
    /\ sweepMemoHasDigest
    /\ writerRole = "revoked"
    /\ ~revokedWriteAccepted
    /\ LET allowed == IF EnforceTrustOnHit THEN (writerRole = "writer") ELSE TRUE
       IN revokedWriteAccepted' = allowed
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, sweepAcceptedTampered, writerRole,
                   eraseState, historyHasErase, cancelledCommitted>>

\* --- Staged Erase Linearization ---
PrepareErase ==
    /\ eraseState = "idle"
    /\ eraseState' = "prepared"
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, sweepAcceptedTampered, writerRole,
                   revokedWriteAccepted, historyHasErase, cancelledCommitted>>

CommitEraseHistory ==
    /\ eraseState = "prepared"
    /\ eraseState' = "committed"
    /\ historyHasErase' = TRUE
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, sweepAcceptedTampered, writerRole,
                   revokedWriteAccepted, cancelledCommitted>>

CancelErase ==
    /\ eraseState \in {"prepared", "committed"}
    /\ IF GuardCommittedErase
       THEN ~historyHasErase /\ eraseState = "prepared"
       ELSE TRUE
    /\ eraseState' = "cancelled"
    /\ cancelledCommitted' = (cancelledCommitted \/ historyHasErase)
    /\ UNCHANGED <<artifactState, artifactAccepted, sweepRowState, sweepMemoHasKey,
                   sweepMemoHasDigest, sweepAcceptedTampered, writerRole,
                   revokedWriteAccepted, historyHasErase>>

Done ==
    /\ UNCHANGED vars

Next ==
    \/ TamperArtifact
    \/ LoadControlArtifact
    \/ VerifyAndPopulateMemo
    \/ TamperSweepRow
    \/ DecodeSweepRow
    \/ RevokeWriter
    \/ AcceptCachedEnvelope
    \/ PrepareErase
    \/ CommitEraseHistory
    \/ CancelErase
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---
NoUnverifiedControlArtifact == ~artifactAccepted
NoTamperedSweepWinner == ~sweepAcceptedTampered
NoRevokedOrReaderWriteAccepted == ~revokedWriteAccepted
NoConflictingCommittedState == ~cancelledCommitted

=============================================================================
