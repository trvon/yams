--------------------------- MODULE McpToolRegistry ---------------------------
EXTENDS Naturals, Sequences, FiniteSets

(*
 * Clean-room Slice 8B formal model: ToolRegistry upsert, handler/descriptor
 * bijection, non-empty handler preservation on re-registration, unknown-tool
 * error handling, and cached listTools() consistency.
 *)

CONSTANTS
    Tools,           \* Finite set of tool names (e.g. {"t1", "t2"})
    Schemas,         \* Finite set of non-empty schema versions (e.g. {1, 2})
    MaxSteps,        \* Bound on total actions for finite model checking
    CheckDup,        \* TRUE: update descriptor in place; FALSE: append duplicate
    GuardMove,       \* TRUE: preserve valid handler on re-register; FALSE: moved-from NULL handler
    CheckUnknown,    \* TRUE: unknown tool returns error; FALSE: returns ok/bogus
    InvalidateCache  \* TRUE: invalidate listTools cache on register; FALSE: stale cache

VARIABLES
    handlers,        \* Function Tools -> {"NONE", "VALID", "EMPTY"}
    descriptors,     \* Sequence of [name |-> t, schema |-> s]
    cacheValid,      \* BOOLEAN: whether cachedList matches current descriptors
    cachedList,      \* Sequence of [name |-> t, schema |-> s]
    lastCallOk,      \* BOOLEAN: last callTool returned non-error
    lastCallKnown,   \* BOOLEAN: whether last callTool target was registered
    steps

vars == <<handlers, descriptors, cacheValid, cachedList, lastCallOk, lastCallKnown, steps>>

DescNames == { descriptors[i].name : i \in 1..Len(descriptors) }

Init ==
    /\ handlers = [t \in Tools |-> "NONE"]
    /\ descriptors = << >>
    /\ cacheValid = FALSE
    /\ cachedList = << >>
    /\ lastCallOk = TRUE
    /\ lastCallKnown = TRUE
    /\ steps = 0

\* Update descriptor entry for tool t in place with schema s (if s > 0, patch; else keep)
PatchDescriptor(seq, t, s) ==
    [i \in 1..Len(seq) |->
        IF seq[i].name = t
        THEN [name |-> t, schema |-> IF s > 0 THEN s ELSE seq[i].schema]
        ELSE seq[i]]

RegisterTool(t, s) ==
    /\ steps < MaxSteps
    /\ IF handlers[t] = "NONE" THEN
           /\ handlers' = [handlers EXCEPT ![t] = "VALID"]
           /\ descriptors' = Append(descriptors, [name |-> t, schema |-> s])
       ELSE
           /\ handlers' = [handlers EXCEPT ![t] = IF GuardMove THEN "VALID" ELSE "EMPTY"]
           /\ descriptors' = IF CheckDup
                             THEN PatchDescriptor(descriptors, t, s)
                             ELSE Append(descriptors, [name |-> t, schema |-> s])
    /\ IF InvalidateCache THEN
           /\ cacheValid' = FALSE
           /\ cachedList' = cachedList
       ELSE
           /\ UNCHANGED <<cacheValid, cachedList>>
    /\ UNCHANGED <<lastCallOk, lastCallKnown>>
    /\ steps' = steps + 1

ListTools ==
    /\ steps < MaxSteps
    /\ IF ~cacheValid THEN
           /\ cacheValid' = TRUE
           /\ cachedList' = descriptors
       ELSE
           /\ UNCHANGED <<cacheValid, cachedList>>
    /\ UNCHANGED <<handlers, descriptors, lastCallOk, lastCallKnown>>
    /\ steps' = steps + 1

CallTool(t) ==
    /\ steps < MaxSteps
    /\ IF handlers[t] = "VALID" THEN
           /\ lastCallKnown' = TRUE
           /\ lastCallOk' = TRUE
       ELSE
           /\ lastCallKnown' = FALSE
           /\ lastCallOk' = IF CheckUnknown THEN FALSE ELSE TRUE
    /\ UNCHANGED <<handlers, descriptors, cacheValid, cachedList>>
    /\ steps' = steps + 1

Done ==
    /\ steps = MaxSteps
    /\ UNCHANGED vars

Next ==
    \/ \E t \in Tools, s \in Schemas : RegisterTool(t, s)
    \/ ListTools
    \/ \E t \in Tools : CallTool(t)
    \/ Done

Spec == Init /\ [][Next]_vars

(* --- Safety Invariants --- *)

\* 1. No duplicate tool names in descriptors_
NoDuplicateDescriptor ==
    \A i, j \in 1..Len(descriptors) :
        (i /= j) => (descriptors[i].name /= descriptors[j].name)

\* 2. Re-registering a tool never leaves an empty/moved-from handler
NoEmptyHandlerAfterReRegister ==
    \A t \in Tools : handlers[t] /= "EMPTY"

\* 3. Unknown tool calls always produce an error (lastCallOk = FALSE)
UnknownToolReturnsError ==
    (~lastCallKnown) => (~lastCallOk)

\* 4. Cached listTools() never diverges from current descriptors_
CacheConsistency ==
    cacheValid => (cachedList = descriptors)

\* 5. Handlers and descriptors stay in exact bijection
HandlerDescriptorBijection ==
    { t \in Tools : handlers[t] /= "NONE" } = DescNames

=============================================================================
