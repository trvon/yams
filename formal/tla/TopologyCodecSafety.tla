------------------------- MODULE TopologyCodecSafety -------------------------
EXTENDS Integers, FiniteSets

(*
 * Models topology_codec.cpp + yams::crypto::base64Decode untrusted-input guards:
 *  - ByteReader::readCount() bounds element count against remaining bytes before reserve().
 *  - StringTableReader bounds-checks every string-table reference before dereference.
 *  - decompressEnvelopeBytes() enforces both absolute and compression-ratio bounds.
 *  - base64Decode() rejects non-multiple-of-4 lengths, invalid chars, and bad padding.
 *)

CONSTANTS
    MaxBytes,
    MaxRatio,
    CheckCountBounds,
    CheckStringBounds,
    CheckRatioBounds,
    CheckBase64Validity

VARIABLES
    countOverflowed,
    stringOob,
    bombAccepted,
    invalidB64Accepted

vars == <<countOverflowed, stringOob, bombAccepted, invalidB64Accepted>>

Init ==
    /\ countOverflowed = FALSE
    /\ stringOob = FALSE
    /\ bombAccepted = FALSE
    /\ invalidB64Accepted = FALSE

ReadCount(remaining, minElemBytes, claimedCount) ==
    /\ remaining \in 1..MaxBytes
    /\ minElemBytes \in {4, 8}
    /\ claimedCount \in 0..(MaxBytes + 2)
    /\ LET tooBig == claimedCount > (remaining \div minElemBytes)
       IN IF tooBig /\ ~CheckCountBounds
          THEN countOverflowed' = TRUE
          ELSE UNCHANGED countOverflowed
    /\ UNCHANGED <<stringOob, bombAccepted, invalidB64Accepted>>

ResolveStringRef(tableSize, idx, isNull) ==
    /\ tableSize \in 0..3
    /\ idx \in 0..4
    /\ isNull \in BOOLEAN
    /\ LET bad == (~isNull) /\ (idx >= tableSize)
       IN IF bad /\ ~CheckStringBounds
          THEN stringOob' = TRUE
          ELSE UNCHANGED stringOob
    /\ UNCHANGED <<countOverflowed, bombAccepted, invalidB64Accepted>>

DecompressEnvelope(compSize, claimedUncomp) ==
    /\ compSize \in 1..2
    /\ claimedUncomp \in 1..(MaxBytes * 2)
    /\ LET tooBig == claimedUncomp > (compSize * MaxRatio) \/ claimedUncomp > MaxBytes
       IN IF tooBig /\ ~CheckRatioBounds
          THEN bombAccepted' = TRUE
          ELSE UNCHANGED bombAccepted
    /\ UNCHANGED <<countOverflowed, stringOob, invalidB64Accepted>>

DecodeBase64(validSyntax) ==
    /\ validSyntax \in BOOLEAN
    /\ IF (~validSyntax) /\ ~CheckBase64Validity
       THEN invalidB64Accepted' = TRUE
       ELSE UNCHANGED invalidB64Accepted
    /\ UNCHANGED <<countOverflowed, stringOob, bombAccepted>>

Next ==
    \/ \E rem \in 1..MaxBytes, me \in {4, 8}, cnt \in 0..(MaxBytes + 2) :
           ReadCount(rem, me, cnt)
    \/ \E sz \in 0..3, idx \in 0..4, nul \in BOOLEAN :
           ResolveStringRef(sz, idx, nul)
    \/ \E cs \in 1..2, cu \in 1..(MaxBytes * 2) :
           DecompressEnvelope(cs, cu)
    \/ \E ok \in BOOLEAN : DecodeBase64(ok)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ countOverflowed \in BOOLEAN
    /\ stringOob \in BOOLEAN
    /\ bombAccepted \in BOOLEAN
    /\ invalidB64Accepted \in BOOLEAN

NoCountOverflowAlloc == ~countOverflowed
NoOobStringRef == ~stringOob
NoDecompressBomb == ~bombAccepted
NoInvalidBase64Accepted == ~invalidB64Accepted

================================================================================
