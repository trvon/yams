---------------------------- MODULE IpcProtoCodec ----------------------------
EXTENDS Integers, FiniteSets

(*
 * Models ProtoSerializer::encode_payload_into / decode_payload wire invariants:
 *  - Arena-scoped Envelope: allocated and destroyed strictly inside one call.
 *  - Atomic buffer append: on size overflow or serialization error, buffer length
 *    is rolled back to its exact pre-call size (no partial trailing bytes).
 *  - UTF-8 wire safety: valid UTF-8 strings take the zero-copy fast path; invalid
 *    UTF-8 strings are sanitized before writing to proto3 string fields.
 *  - Bounds enforcement: payloads > MaxSize are rejected on both encode and decode.
 *  - Bijective O(1) decode jump table: every encoded variant tag decodes back to
 *    the exact same variant tag (and PAYLOAD_NOT_SET / unknown tags are rejected).
 *)

CONSTANTS
    MaxSize,
    RollbackOnError,
    SanitizeInvalidUtf8,
    EnforceMaxSize,
    BijectiveJumpTable

VARIABLES
    bufLen,
    bufBase,
    lastEncodedTag,
    lastDecodedTag,
    wireUtf8Valid,
    oversizeAccepted,
    partialBufLeaked,
    decodeMismatch

vars == <<bufLen, bufBase, lastEncodedTag, lastDecodedTag,
          wireUtf8Valid, oversizeAccepted, partialBufLeaked, decodeMismatch>>

Tags == {1, 2, 3}

Init ==
    /\ bufLen = 0
    /\ bufBase = 0
    /\ lastEncodedTag = 0
    /\ lastDecodedTag = 0
    /\ wireUtf8Valid = TRUE
    /\ oversizeAccepted = FALSE
    /\ partialBufLeaked = FALSE
    /\ decodeMismatch = FALSE

(* Successful encode of a payload with given tag, wireSize, and input UTF-8 validity. *)
EncodePayload(tag, wireSize, inputUtf8Valid, serializeOk) ==
    /\ bufLen <= MaxSize
    /\ tag \in Tags
    /\ wireSize \in 1..(MaxSize + 1)
    /\ inputUtf8Valid \in BOOLEAN
    /\ serializeOk \in BOOLEAN
    /\ bufBase' = bufLen
    /\ IF wireSize > MaxSize
       THEN IF EnforceMaxSize
            THEN /\ UNCHANGED <<bufLen, lastEncodedTag, lastDecodedTag,
                                wireUtf8Valid, oversizeAccepted, partialBufLeaked, decodeMismatch>>
            ELSE /\ bufLen' = bufLen + wireSize
                 /\ oversizeAccepted' = TRUE
                 /\ lastEncodedTag' = tag
                 /\ UNCHANGED <<lastDecodedTag, wireUtf8Valid, partialBufLeaked, decodeMismatch>>
       ELSE IF ~serializeOk
            THEN /\ IF RollbackOnError
                    THEN /\ bufLen' = bufLen
                         /\ UNCHANGED partialBufLeaked
                    ELSE /\ bufLen' = bufLen + wireSize
                         /\ partialBufLeaked' = TRUE
                 /\ UNCHANGED <<lastEncodedTag, lastDecodedTag, wireUtf8Valid,
                                oversizeAccepted, decodeMismatch>>
            ELSE /\ bufLen' = bufLen + wireSize
                 /\ lastEncodedTag' = tag
                 /\ wireUtf8Valid' =
                        (wireUtf8Valid /\ (inputUtf8Valid \/ SanitizeInvalidUtf8))
                 /\ UNCHANGED <<lastDecodedTag, oversizeAccepted, partialBufLeaked, decodeMismatch>>

(* Decode the last encoded payload via the O(1) PayloadCase jump table. *)
DecodePayload(wireSize) ==
    /\ lastEncodedTag \in Tags
    /\ wireSize \in 1..(MaxSize + 1)
    /\ IF wireSize > MaxSize
       THEN IF EnforceMaxSize
            THEN UNCHANGED vars
            ELSE /\ oversizeAccepted' = TRUE
                 /\ UNCHANGED <<bufLen, bufBase, lastEncodedTag, lastDecodedTag,
                                wireUtf8Valid, partialBufLeaked, decodeMismatch>>
       ELSE LET decoded == IF BijectiveJumpTable THEN lastEncodedTag ELSE ((lastEncodedTag % 3) + 1)
            IN /\ lastDecodedTag' = decoded
               /\ decodeMismatch' = (decodeMismatch \/ (decoded # lastEncodedTag))
               /\ UNCHANGED <<bufLen, bufBase, lastEncodedTag, wireUtf8Valid,
                              oversizeAccepted, partialBufLeaked>>

(* Caller resets reusable scratch buffer between frames. *)
ResetBuffer ==
    /\ bufLen > 0
    /\ bufLen' = 0
    /\ bufBase' = 0
    /\ UNCHANGED <<lastEncodedTag, lastDecodedTag, wireUtf8Valid,
                   oversizeAccepted, partialBufLeaked, decodeMismatch>>

Next ==
    \/ \E tag \in Tags, sz \in 1..(MaxSize + 1), u8 \in BOOLEAN, ok \in BOOLEAN :
           EncodePayload(tag, sz, u8, ok)
    \/ \E sz \in 1..(MaxSize + 1) : DecodePayload(sz)
    \/ ResetBuffer

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ bufLen >= 0
    /\ bufBase >= 0
    /\ lastEncodedTag \in {0} \cup Tags
    /\ lastDecodedTag \in {0} \cup Tags
    /\ wireUtf8Valid \in BOOLEAN
    /\ oversizeAccepted \in BOOLEAN
    /\ partialBufLeaked \in BOOLEAN
    /\ decodeMismatch \in BOOLEAN

NoPartialBufferOnEncodeError == ~partialBufLeaked
NoInvalidUtf8OnWire == wireUtf8Valid
NoOversizePayloadAccepted == ~oversizeAccepted
DecodeMatchesEncodedVariant == ~decodeMismatch

================================================================================
