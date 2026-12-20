------------------------- MODULE MobileSyncPairing -------------------------
(***************************************************************************)
(* Mobile & CLI signed-invite pairing, SAS confirmation, TTL expiry, and   *)
(* monotonic peer revocation.                                              *)
(*                                                                         *)
(* Line references are to origin/experimental 659a2e4ea (2026-12-14).      *)
(*   MS  src/mobile/mobile_sync.cpp                                        *)
(*   PC  src/cli/commands/p2p_command.cpp                                  *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    RequireConfirmedSas,  \* TRUE: confirm:true requires matching confirmedSas (MS:740-795).
                          \* FALSE: pairs without checking confirmedSas.
    CheckInviteExpiry     \* TRUE: join rejects expired signed invite tokens (PC:776-800, MS:680-725).
                          \* FALSE: drops/ignores token expiry on join.

ASSUME RequireConfirmedSas \in BOOLEAN /\ CheckInviteExpiry \in BOOLEAN

MaxTime == 3
InviteTTL == 1

VARIABLES
    clock,              \* 0..MaxTime: monotonic wall clock
    inviteIssuedAt,     \* -1..MaxTime (-1 = no invite issued)
    peerState,          \* {"Unpaired", "PendingSas", "Paired", "Revoked"}
    sasVerified,        \* BOOLEAN: user confirmed matching SAS bound to both Ed25519 keys
    pairedWithoutSas,   \* BOOLEAN: history flag if peer became Paired without verified SAS
    joinedExpired,      \* BOOLEAN: history flag if peer joined using an expired invite
    syncedWhileRevoked  \* BOOLEAN: history flag if a Revoked peer executed sync

vars == <<clock, inviteIssuedAt, peerState, sasVerified, pairedWithoutSas,
          joinedExpired, syncedWhileRevoked>>

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ inviteIssuedAt \in -1..MaxTime
    /\ peerState \in {"Unpaired", "PendingSas", "Paired", "Revoked"}
    /\ {sasVerified, pairedWithoutSas, joinedExpired, syncedWhileRevoked} \subseteq BOOLEAN

Init ==
    /\ clock = 0
    /\ inviteIssuedAt = -1
    /\ peerState = "Unpaired"
    /\ sasVerified = FALSE
    /\ pairedWithoutSas = FALSE
    /\ joinedExpired = FALSE
    /\ syncedWhileRevoked = FALSE

Tick ==
    /\ clock < MaxTime
    /\ clock' = clock + 1
    /\ UNCHANGED <<inviteIssuedAt, peerState, sasVerified, pairedWithoutSas,
                   joinedExpired, syncedWhileRevoked>>

IssueInvite ==
    /\ inviteIssuedAt = -1
    /\ inviteIssuedAt' = clock
    /\ UNCHANGED <<clock, peerState, sasVerified, pairedWithoutSas,
                   joinedExpired, syncedWhileRevoked>>

\* Join with signed invite token; enters PendingSas (never directly Paired).
JoinWithInvite ==
    /\ inviteIssuedAt >= 0
    /\ peerState = "Unpaired"
    /\ LET isExpired == (clock >= inviteIssuedAt + InviteTTL)
       IN IF CheckInviteExpiry /\ isExpired
          THEN UNCHANGED vars
          ELSE /\ peerState' = "PendingSas"
               /\ joinedExpired' = (joinedExpired \/ isExpired)
               /\ UNCHANGED <<clock, inviteIssuedAt, sasVerified,
                              pairedWithoutSas, syncedWhileRevoked>>

\* Confirm pairing with caller-supplied `sasMatches` (TRUE = matching SAS, FALSE = wrong/empty).
ConfirmPairing(sasMatches) ==
    /\ peerState = "PendingSas"
    /\ IF RequireConfirmedSas /\ ~sasMatches
       THEN UNCHANGED vars
       ELSE /\ peerState' = "Paired"
            /\ sasVerified' = sasMatches
            /\ pairedWithoutSas' = (pairedWithoutSas \/ ~sasMatches)
            /\ UNCHANGED <<clock, inviteIssuedAt, joinedExpired, syncedWhileRevoked>>

RevokePeer ==
    /\ peerState \in {"PendingSas", "Paired"}
    /\ peerState' = "Revoked"
    /\ UNCHANGED <<clock, inviteIssuedAt, sasVerified, pairedWithoutSas,
                   joinedExpired, syncedWhileRevoked>>

SyncStep ==
    /\ peerState = "Paired"
    /\ UNCHANGED vars

Quiesce ==
    /\ clock = MaxTime
    /\ UNCHANGED vars

Next ==
    \/ Tick
    \/ IssueInvite
    \/ JoinWithInvite
    \/ \E ok \in BOOLEAN : ConfirmPairing(ok)
    \/ RevokePeer
    \/ SyncStep
    \/ Quiesce

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety invariants.                                                       *)

NoUnconfirmedConfirm == ~pairedWithoutSas
NoExpiredJoin == ~joinedExpired
NoRevokedSync == ~syncedWhileRevoked /\ (peerState = "Revoked" => ~ (peerState = "Paired"))

=============================================================================
