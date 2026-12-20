------------------------- MODULE MailboxBridgeSync -------------------------
(***************************************************************************)
(* MailboxBridge echo suppression and multi-writer convergence.            *)
(*                                                                         *)
(* Two peers ("A", "B") share an asynchronous remote mailbox backend and   *)
(* can also exchange deltas directly over LAN. Each peer maintains a local *)
(* authoritative op-store and bridges it to the mailbox via MailboxBridge. *)
(*                                                                         *)
(* Line references are to origin/experimental 659a2e4ea (2026-12-14).      *)
(*   MB  src/memory_sync/mailbox_bridge.cpp                                *)
(*   MBH include/yams/memory_sync/mailbox_bridge.h                         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    EchoSuppression,  \* TRUE: 3-guard echo suppression (mailboxKnownVv / ingressSource,
                      \*       MB:197-245). FALSE: pushes all local deltas blindly.
    HeadFallback      \* TRUE: periodic full-scan fallback (headFastPathMaxConsecutive)
                      \*       and headDirty_ retry (MB:70-120, 295-335).
                      \* FALSE: trusts stale/dropped head forever without full-scan fallback.

ASSUME EchoSuppression \in BOOLEAN /\ HeadFallback \in BOOLEAN

Peers == {"A", "B"}
MaxDelta == 2
Deltas == 1..MaxDelta
MaxStreak == 2

\* Each delta is uniquely identified by <<originPeer, seq>>.
DeltaIds == Peers \X Deltas

VARIABLES
    localStore,      \* [Peers -> SUBSET DeltaIds]: durable local deltas
    ingressSrc,      \* [Peers -> [DeltaIds -> {"None", "Local", "DirectPeer", "Mailbox"}]]
    mailboxKnown,    \* [Peers -> SUBSET DeltaIds]: deltas known to exist on mailbox
    mailboxObjs,     \* SUBSET DeltaIds: deltas stored in remote mailbox
    mailboxHead,     \* Nat: compact head object version on remote mailbox
    lastSeenHead,    \* [Peers -> Nat]: last head observed by pullFromMailbox
    headStreak,      \* [Peers -> 0..MaxStreak]: consecutive head fast-path hits
    headDirty,       \* [Peers -> BOOLEAN]: local push uploaded deltas but head update failed
    nextSeq,         \* [Peers -> 1..(MaxDelta + 1)]: next local write sequence number
    echoUploads      \* Nat: history counter of mailbox-ingested deltas re-uploaded to mailbox

vars == <<localStore, ingressSrc, mailboxKnown, mailboxObjs, mailboxHead,
          lastSeenHead, headStreak, headDirty, nextSeq, echoUploads>>

TypeOK ==
    /\ localStore \in [Peers -> SUBSET DeltaIds]
    /\ ingressSrc \in [Peers -> [DeltaIds -> {"None", "Local", "DirectPeer", "Mailbox"}]]
    /\ mailboxKnown \in [Peers -> SUBSET DeltaIds]
    /\ mailboxObjs \subseteq DeltaIds
    /\ mailboxHead \in Nat
    /\ lastSeenHead \in [Peers -> Nat]
    /\ headStreak \in [Peers -> 0..MaxStreak]
    /\ headDirty \in [Peers -> BOOLEAN]
    /\ nextSeq \in [Peers -> 1..(MaxDelta + 1)]
    /\ echoUploads \in Nat

Init ==
    /\ localStore = [p \in Peers |-> {}]
    /\ ingressSrc = [p \in Peers |-> [d \in DeltaIds |-> "None"]]
    /\ mailboxKnown = [p \in Peers |-> {}]
    /\ mailboxObjs = {}
    /\ mailboxHead = 0
    /\ lastSeenHead = [p \in Peers |-> 0]
    /\ headStreak = [p \in Peers |-> 0]
    /\ headDirty = [p \in Peers |-> FALSE]
    /\ nextSeq = [p \in Peers |-> 1]
    /\ echoUploads = 0

-----------------------------------------------------------------------------
(* Peer local write (creates a new authoritative delta).                    *)

LocalWrite(p) ==
    /\ nextSeq[p] <= MaxDelta
    /\ LET d == <<p, nextSeq[p]>>
       IN /\ localStore' = [localStore EXCEPT ![p] = @ \cup {d}]
          /\ ingressSrc' = [ingressSrc EXCEPT ![p][d] = "Local"]
          /\ nextSeq' = [nextSeq EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<mailboxKnown, mailboxObjs, mailboxHead, lastSeenHead,
                   headStreak, headDirty, echoUploads>>

-----------------------------------------------------------------------------
(* Direct LAN P2P sync from src to dst (MBH:60-64: mailbox-ingested deltas  *)
(* remain locally durable and eligible for direct LAN export).              *)

DirectLanSync(src, dst) ==
    /\ src # dst
    /\ LET unseen == localStore[src] \ localStore[dst]
       IN /\ unseen # {}
          /\ localStore' = [localStore EXCEPT ![dst] = @ \cup unseen]
          /\ ingressSrc' = [ingressSrc EXCEPT ![dst] =
                [d \in DeltaIds |-> IF d \in unseen THEN "DirectPeer" ELSE @[d]]]
    /\ UNCHANGED <<mailboxKnown, mailboxObjs, mailboxHead, lastSeenHead,
                   headStreak, headDirty, nextSeq, echoUploads>>

-----------------------------------------------------------------------------
(* MailboxBridge::pushToMailbox (MB:185-335).                               *)
(* Can succeed cleanly (updating head) or upload deltas while failing the   *)
(* head write (setting headDirty_ = TRUE for retry on the next push).       *)

EligibleToPush(p) ==
    IF EchoSuppression
    THEN {d \in localStore[p] :
            /\ d \notin mailboxKnown[p]
            /\ ingressSrc[p][d] # "Mailbox"}
    ELSE {d \in localStore[p] : d \notin mailboxKnown[p]}

PushToMailbox(p, headWriteSucceeds) ==
    LET toUpload == EligibleToPush(p)
        echoSet  == {d \in toUpload : ingressSrc[p][d] = "Mailbox"}
    IN /\ (toUpload # {} \/ headDirty[p])
       /\ mailboxObjs' = mailboxObjs \cup toUpload
       /\ mailboxKnown' = [mailboxKnown EXCEPT ![p] = @ \cup toUpload]
       /\ echoUploads' = echoUploads + Cardinality(echoSet)
       /\ IF headWriteSucceeds
          THEN /\ mailboxHead' = mailboxHead + 1
               /\ headDirty' = [headDirty EXCEPT ![p] = FALSE]
          ELSE /\ mailboxHead' = mailboxHead
               /\ headDirty' = [headDirty EXCEPT ![p] = IF HeadFallback THEN TRUE ELSE @]
       /\ UNCHANGED <<localStore, ingressSrc, lastSeenHead, headStreak, nextSeq>>

-----------------------------------------------------------------------------
(* MailboxBridge::pullFromMailbox (MB:65-180).                              *)
(* Fast-path when head matches lastSeenHead and streak < MaxStreak;         *)
(* otherwise full scan of mailbox index keys.                               *)

PullFastPath(p) ==
    /\ lastSeenHead[p] = mailboxHead
    /\ (~HeadFallback \/ headStreak[p] < MaxStreak)
    /\ headStreak' = [headStreak EXCEPT ![p] =
                        IF @ < MaxStreak THEN @ + 1 ELSE @]
    /\ UNCHANGED <<localStore, ingressSrc, mailboxKnown, mailboxObjs,
                   mailboxHead, lastSeenHead, headDirty, nextSeq, echoUploads>>

PullFullScan(p) ==
    /\ (lastSeenHead[p] # mailboxHead \/ (HeadFallback /\ headStreak[p] = MaxStreak))
    /\ LET unseen == mailboxObjs \ localStore[p]
       IN /\ localStore' = [localStore EXCEPT ![p] = @ \cup unseen]
          /\ ingressSrc' = [ingressSrc EXCEPT ![p] =
                [d \in DeltaIds |-> IF d \in unseen THEN "Mailbox" ELSE @[d]]]
          /\ mailboxKnown' = IF EchoSuppression
                             THEN [mailboxKnown EXCEPT ![p] = @ \cup mailboxObjs]
                             ELSE mailboxKnown
          /\ lastSeenHead' = [lastSeenHead EXCEPT ![p] = mailboxHead]
          /\ headStreak' = [headStreak EXCEPT ![p] = 0]
    /\ UNCHANGED <<mailboxObjs, mailboxHead, headDirty, nextSeq, echoUploads>>

-----------------------------------------------------------------------------
Next ==
    \/ \E p \in Peers : LocalWrite(p)
    \/ \E p \in Peers : PushToMailbox(p, TRUE)
    \/ \E p \in Peers : PushToMailbox(p, FALSE)
    \/ \E p \in Peers : PullFastPath(p)
    \/ \E p \in Peers : PullFullScan(p)
    \/ \E src, dst \in Peers : DirectLanSync(src, dst)

\* Fairness for liveness: if writes stop, peers keep pushing (eventually with a
\* succeeding head write) and pulling (fast-path advances streak to full-scan).
Fairness ==
    /\ \A p \in Peers : WF_vars(PushToMailbox(p, TRUE))
    /\ \A p \in Peers : WF_vars(PullFullScan(p))
    /\ \A p \in Peers : WF_vars(PullFastPath(p))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Safety and liveness properties.                                          *)

NoEchoUpload == echoUploads = 0

\* Once all peers have written their deltas, both peers eventually converge on
\* the exact same local delta set even if an earlier head update failed.
AllWritten == \A p \in Peers : nextSeq[p] > MaxDelta
EventualConvergence == AllWritten ~> (localStore["A"] = localStore["B"])

=============================================================================
