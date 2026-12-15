----------------------- MODULE SearchEnginePipeline -----------------------
(***************************************************************************)
(* Clean-room SearchEngine + CorpusAutoTuner + optional Stage 3 rerank.    *)
(*                                                                         *)
(* Models the 3-stage hybrid retrieval pipeline:                           *)
(*   Stage 1 (AutoTune & Retrieve):                                        *)
(*     - CorpusAutoTuner picks base lexical weight alpha in [0, 100] from  *)
(*       corpus regime and embedding coverage (alpha = 100 when coverage   *)
(*       is 0 or vector leg is disabled/unavailable).                      *)
(*     - Lexical leg (FTS5) and optional Vector leg execute; if vector     *)
(*       fails, pipeline degrades cleanly to lexical-only (alpha = 100).   *)
(*     - Hard filters (path, mime, tags/matchAllTags) exclude non-matching *)
(*       documents before fusion/output.                                   *)
(*   Stage 2 (QPP Convex Fusion):                                          *)
(*     - NQC/top-margin QPP adjusts alpha while preserving 0 <= alpha<=100 *)
(*     - Convex score: alpha * lex + (100 - alpha) * vec.                  *)
(*   Stage 3 (Optional Cross-Rerank):                                      *)
(*     - Re-orders only Stage 2 candidates without injecting unfiltered    *)
(*       documents.                                                        *)
(*                                                                         *)
(* Source files:                                                           *)
(*   src/search/search_engine_v2.cpp                                       *)
(*   src/search/corpus_auto_tuner.cpp                                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    EnforceHardFilters,     \* TRUE: hard filters (tags/mime/path) exclude non-matching docs.
                            \* FALSE: filter check omitted -> filtered docs leak into results.
    DegradeOnVectorFail,    \* TRUE: vector leg failure degrades cleanly to lexical-only.
                            \* FALSE: vector failure aborts query and drops lexical hits.
    RerankCandidatesOnly    \* TRUE: Stage 3 reranks only Stage 2 candidates.
                            \* FALSE: Stage 3 can inject an unfiltered out-of-set doc.

ASSUME /\ EnforceHardFilters \in BOOLEAN
       /\ DegradeOnVectorFail \in BOOLEAN
       /\ RerankCandidatesOnly \in BOOLEAN

Docs == {1, 2, 3}
AllowedDocs == {1, 2}       \* Documents satisfying active hard filters (doc 3 is filtered out)
LexHits == {1, 3}           \* Lexical leg hits (includes doc 3 which fails hard filter)
VecHits == {2, 3}           \* Vector leg hits (includes doc 3 which fails hard filter)

VARIABLES
    phase,                  \* {"Idle", "Retrieved", "Fused", "Reranked", "Done", "Failed"}
    vecAvailable,           \* BOOLEAN: whether vector backend has embeddings & is healthy
    hasCrossReranker,       \* BOOLEAN: whether Stage 3 cross-reranker is wired
    alpha,                  \* 0..100: lexical fusion weight (100 = pure lexical)
    candidates,             \* SUBSET Docs: Stage 1/2 candidate set
    results                 \* SUBSET Docs: final returned result set

vars == <<phase, vecAvailable, hasCrossReranker, alpha, candidates, results>>

TypeOK ==
    /\ phase \in {"Idle", "Retrieved", "Fused", "Reranked", "Done", "Failed"}
    /\ vecAvailable \in BOOLEAN
    /\ hasCrossReranker \in BOOLEAN
    /\ alpha \in 0..100
    /\ candidates \subseteq Docs
    /\ results \subseteq Docs

Init ==
    /\ phase = "Idle"
    /\ vecAvailable \in BOOLEAN
    /\ hasCrossReranker \in BOOLEAN
    /\ alpha = 100
    /\ candidates = {}
    /\ results = {}

-----------------------------------------------------------------------------
(* Stage 1: CorpusAutoTuner + Lexical/Vector retrieval + hard filter.       *)

Retrieve ==
    /\ phase = "Idle"
    /\ IF vecAvailable
       THEN /\ alpha' \in {35, 55, 75}  \* CorpusAutoTuner base alpha by regime
            /\ candidates' = IF EnforceHardFilters
                             THEN (LexHits \cup VecHits) \cap AllowedDocs
                             ELSE (LexHits \cup VecHits)
            /\ phase' = "Retrieved"
            /\ UNCHANGED <<vecAvailable, hasCrossReranker, results>>
       ELSE IF DegradeOnVectorFail
            THEN /\ alpha' = 100        \* Pure lexical fallback when vector unavailable
                 /\ candidates' = IF EnforceHardFilters
                                  THEN LexHits \cap AllowedDocs
                                  ELSE LexHits
                 /\ phase' = "Retrieved"
                 /\ UNCHANGED <<vecAvailable, hasCrossReranker, results>>
            ELSE /\ phase' = "Failed"
                 /\ candidates' = {}
                 /\ results' = {}
                 /\ UNCHANGED <<vecAvailable, hasCrossReranker, alpha>>

-----------------------------------------------------------------------------
(* Stage 2: QPP dynamic alpha adjustment + convex fusion.                   *)

Fuse ==
    /\ phase = "Retrieved"
    /\ alpha' = IF ~vecAvailable
                THEN 100
                ELSE IF alpha + 10 <= 100 THEN alpha + 10 ELSE 100
    /\ results' = candidates
    /\ phase' = "Fused"
    /\ UNCHANGED <<vecAvailable, hasCrossReranker, candidates>>

-----------------------------------------------------------------------------
(* Stage 3: Optional cross-rerank (only when explicitly wired).             *)

Rerank ==
    /\ phase = "Fused"
    /\ IF hasCrossReranker
       THEN /\ results' = IF RerankCandidatesOnly
                          THEN candidates
                          ELSE candidates \cup {3} \* Buggy injection of unfiltered doc
            /\ phase' = "Reranked"
            /\ UNCHANGED <<vecAvailable, hasCrossReranker, alpha, candidates>>
       ELSE /\ phase' = "Done"
            /\ UNCHANGED <<vecAvailable, hasCrossReranker, alpha, candidates, results>>

FinishRerank ==
    /\ phase = "Reranked"
    /\ phase' = "Done"
    /\ UNCHANGED <<vecAvailable, hasCrossReranker, alpha, candidates, results>>

Quiesce ==
    /\ phase \in {"Done", "Failed"}
    /\ UNCHANGED vars

Next ==
    \/ Retrieve
    \/ Fuse
    \/ Rerank
    \/ FinishRerank
    \/ Quiesce

Fairness ==
    /\ WF_vars(Retrieve)
    /\ WF_vars(Fuse)
    /\ WF_vars(Rerank)
    /\ WF_vars(FinishRerank)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Safety and liveness properties.                                          *)

AlphaBounded ==
    /\ alpha \in 0..100
    /\ (~vecAvailable /\ phase \in {"Retrieved", "Fused", "Reranked", "Done"}) => alpha = 100

NoFilteredDocReturned ==
    results \subseteq AllowedDocs

RerankSubsetOfCandidates ==
    (phase \in {"Reranked", "Done"}) => (results \subseteq candidates)

DegradedStillReturns ==
    (~vecAvailable /\ phase \in {"Done", "Failed"}) => (phase = "Done" /\ results # {})

QueryEventuallyCompletes ==
    <>(phase = "Done")

=============================================================================
