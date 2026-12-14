------------------------ MODULE TrustRevocationRing ------------------------
(***************************************************************************)
(* RuntimeTrustStore, InviteRegistry, and MultiCorpusRouter authorization. *)
(*                                                                         *)
(* Models invite minting/single-use consumption, monotonic peer revocation,*)
(* and per-ring routing across Personal, Shared, and Collaborative rings.  *)
(*                                                                         *)
(* Line references are to origin/experimental 659a2e4ea (2026-12-14).      *)
(*   ST  src/memory_sync/sync_trust.cpp                                    *)
(*   MR  src/daemon/p2p/multi_corpus_router.cpp                            *)
(*   RP  src/daemon/p2p/ring_policy.cpp                                    *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MonotonicRevocation,    \* TRUE: RuntimeTrustStore::revokePeer is monotonic (ST:290-335).
                            \* FALSE: allows re-admitting a previously revoked peer.
    ServerRoleLookup,       \* TRUE: MultiCorpusRouter resolves role from local registry (MR:88-115).
                            \* FALSE: trusts caller-supplied senderIsOwner flag on inbound frame.
    EnforceAllowReaderPeers \* TRUE: enforces policy.allowReaderPeers on ReadSync (MR:119-121).
                            \* FALSE: skips allowReaderPeers check.

ASSUME MonotonicRevocation \in BOOLEAN
    /\ ServerRoleLookup \in BOOLEAN
    /\ EnforceAllowReaderPeers \in BOOLEAN

Peers == {"owner", "writer", "reader", "outsider"}
Rings == {"Personal", "Shared", "Collaborative"}
FrameKinds == {"Write", "Tombstone", "ReadSync"}
Nonces == {1, 2}

\* RingPolicy::forKind (RP:8-34)
OwnerOnlyWriters(r) == r = "Shared"
AllowReaderPeers(r) == r \in {"Shared", "Collaborative"}
PropagateTombstone(r) == r = "Personal"

\* Authentic role assigned by corpus owner (outsider has no role).
TrueRole(p) ==
    CASE p = "owner"    -> "Owner"
      [] p = "writer"   -> "Writer"
      [] p = "reader"   -> "Reader"
      [] OTHER          -> "None"

VARIABLES
    mintedNonces,    \* SUBSET Nonces: issued invite tokens
    consumedNonces,  \* SUBSET Nonces: consumed invite tokens
    doubleConsumed,  \* BOOLEAN: history flag if a nonce was consumed twice
    admitted,        \* SUBSET Peers: peers currently authorized in RuntimeTrustStore
    revoked,         \* SUBSET Peers: peers that have been revoked
    readmittedAfterRevoke, \* BOOLEAN: history flag if a revoked peer was re-admitted
    badWrite,        \* BOOLEAN: history flag if unauthorized peer had Write/Tombstone dispatched
    badReaderRead,   \* BOOLEAN: history flag if Reader had ReadSync dispatched on Personal
    badTombstoneProp \* BOOLEAN: history flag if Tombstone propagated on Shared/Collaborative

vars == <<mintedNonces, consumedNonces, doubleConsumed, admitted, revoked,
          readmittedAfterRevoke, badWrite, badReaderRead, badTombstoneProp>>

TypeOK ==
    /\ mintedNonces \subseteq Nonces
    /\ consumedNonces \subseteq Nonces
    /\ admitted \subseteq Peers
    /\ revoked \subseteq Peers
    /\ {doubleConsumed, readmittedAfterRevoke, badWrite,
        badReaderRead, badTombstoneProp} \subseteq BOOLEAN

Init ==
    /\ mintedNonces = {}
    /\ consumedNonces = {}
    /\ doubleConsumed = FALSE
    /\ admitted = {"owner", "writer", "reader"}
    /\ revoked = {}
    /\ readmittedAfterRevoke = FALSE
    /\ badWrite = FALSE
    /\ badReaderRead = FALSE
    /\ badTombstoneProp = FALSE

-----------------------------------------------------------------------------
(* InviteRegistry: mint and single-use consume (ST:160-245).                *)

MintInvite(n) ==
    /\ n \in Nonces \ mintedNonces
    /\ mintedNonces' = mintedNonces \cup {n}
    /\ UNCHANGED <<consumedNonces, doubleConsumed, admitted, revoked,
                   readmittedAfterRevoke, badWrite, badReaderRead, badTombstoneProp>>

ConsumeInvite(n, p) ==
    /\ n \in mintedNonces
    /\ p \in {"writer", "reader"}
    /\ IF n \in consumedNonces
       THEN UNCHANGED vars
       ELSE /\ consumedNonces' = consumedNonces \cup {n}
            /\ IF p \in revoked /\ MonotonicRevocation
               THEN UNCHANGED <<mintedNonces, doubleConsumed, admitted, revoked,
                                readmittedAfterRevoke, badWrite, badReaderRead, badTombstoneProp>>
               ELSE /\ admitted' = admitted \cup {p}
                    /\ readmittedAfterRevoke' = (readmittedAfterRevoke \/ (p \in revoked))
                    /\ UNCHANGED <<mintedNonces, doubleConsumed, revoked,
                                   badWrite, badReaderRead, badTombstoneProp>>

-----------------------------------------------------------------------------
(* RuntimeTrustStore::revokePeer (ST:290-335).                              *)

RevokePeer(p) ==
    /\ p \in {"writer", "reader"}
    /\ p \in admitted
    /\ admitted' = admitted \ {p}
    /\ revoked' = revoked \cup {p}
    /\ UNCHANGED <<mintedNonces, consumedNonces, doubleConsumed,
                   readmittedAfterRevoke, badWrite, badReaderRead, badTombstoneProp>>

-----------------------------------------------------------------------------
(* MultiCorpusRouter::routeInbound (MR:88-136).                             *)
(* `claimedOwner` models an untrusted sender forging senderIsOwner = TRUE.  *)

RouteInbound(p, r, kind, claimedOwner) ==
    LET resolvedRole ==
            IF ServerRoleLookup
            THEN IF p \in admitted THEN TrueRole(p) ELSE "None"
            ELSE IF claimedOwner THEN "Owner" ELSE TrueRole(p)
        isOwner  == resolvedRole = "Owner"
        isReader == resolvedRole = "Reader"
        authorized == resolvedRole # "None"
        readerBlocked == EnforceAllowReaderPeers /\ isReader /\ ~AllowReaderPeers(r)
        writeAllowed == ~isReader /\ (~OwnerOnlyWriters(r) \/ isOwner)
        writeBlocked == (kind \in {"Write", "Tombstone"}) /\ ~writeAllowed
        tombstoneDropped == (kind = "Tombstone") /\ ~PropagateTombstone(r)
        dispatched == authorized /\ ~readerBlocked /\ ~writeBlocked /\ ~tombstoneDropped
        trulyAllowedWrite ==
            /\ p \in admitted
            /\ p \notin revoked
            /\ TrueRole(p) \in {"Owner", "Writer"}
            /\ (~OwnerOnlyWriters(r) \/ TrueRole(p) = "Owner")
    IN /\ badWrite' = (badWrite \/ (dispatched /\ kind \in {"Write", "Tombstone"} /\ ~trulyAllowedWrite))
       /\ badReaderRead' = (badReaderRead \/ (dispatched /\ kind = "ReadSync" /\ TrueRole(p) = "Reader" /\ ~AllowReaderPeers(r)))
       /\ badTombstoneProp' = (badTombstoneProp \/ (dispatched /\ kind = "Tombstone" /\ ~PropagateTombstone(r)))
       /\ UNCHANGED <<mintedNonces, consumedNonces, doubleConsumed, admitted,
                      revoked, readmittedAfterRevoke>>

Next ==
    \/ \E n \in Nonces : MintInvite(n)
    \/ \E n \in Nonces, p \in Peers : ConsumeInvite(n, p)
    \/ \E p \in Peers : RevokePeer(p)
    \/ \E p \in Peers, r \in Rings, k \in FrameKinds, co \in BOOLEAN :
         RouteInbound(p, r, k, co)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety invariants.                                                       *)

SingleUseInvite == ~doubleConsumed
RevocationMonotonic == ~readmittedAfterRevoke /\ (admitted \cap revoked = {})
NoUnauthorizedWrite == ~badWrite
NoReaderOnPersonal == ~badReaderRead
NoTombstoneLeak == ~badTombstoneProp

=============================================================================
