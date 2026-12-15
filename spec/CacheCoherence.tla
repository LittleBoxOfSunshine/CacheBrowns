-------------------------- MODULE CacheCoherence --------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Keys, Clients, Pollers, MaxVersion, Capacity, Mode, Absent,
          CallerWrites, LyingValidator

ASSUME /\ Keys # {}
       /\ Clients # {}
       /\ Clients \cap Pollers = {}
       /\ MaxVersion \in Nat
       /\ Capacity \in 1..Cardinality(Keys)
       /\ Mode \in {"Pull", "Polling"}
       /\ Mode = "Pull" => Pollers = {}
       /\ CallerWrites \in BOOLEAN
       /\ LyingValidator \in BOOLEAN

Workers == Clients \cup Pollers
Value(k, v) == [key |-> k, version |-> v]
Values == [key : Keys, version : 0..(MaxVersion + 1)]
Phases == {"idle", "read", "validate", "fetch", "commit", "reply", "done"}
Results == {"None", "Hit", "Miss", "Refresh", "Stale", "NotFound", "NotValid"}
Remove(s, k) == SelectSeq(s, LAMBDA x : x # k)
Touch(s, k) == Append(Remove(s, k), k)
Members(s) == {s[i] : i \in 1..Len(s)}

VARIABLES source, store, order, readers, work, highWater
vars == <<source, store, order, readers, work, highWater>>

EmptyWork(k) ==
    [pc |-> "idle", key |-> k, value |-> Absent, kind |-> "None",
     certified |-> FALSE, allowStale |-> FALSE, freshAtReturn |-> TRUE]

Init ==
    /\ source = [k \in Keys |-> 0]
    /\ store = [k \in Keys |-> Absent]
    /\ order = <<>>
    /\ readers = {}
    /\ work = [t \in Workers |-> EmptyWork(CHOOSE k \in Keys : TRUE)]
    /\ highWater = [k \in Keys |-> 0]

\* Source changes are independent of cache locks and can happen at any await.
SourceChange(k) ==
    /\ source[k] < MaxVersion
    /\ source' = [source EXCEPT ![k] = @ + 1]
    /\ UNCHANGED <<store, order, readers, work, highWater>>

Begin(t, k, stale) ==
    /\ t \in Clients
    /\ work[t].pc \in {"idle", "done"}
    /\ work' = [work EXCEPT
        ![t] = [EmptyWork(k) EXCEPT !.pc = "read", !.allowStale = stale]]
    /\ UNCHANGED <<source, store, order, readers, highWater>>

Read(t) ==
    LET k == work[t].key IN
    /\ work[t].pc = "read"
    /\ work' = [work EXCEPT
        ![t].value = store[k],
        ![t].kind = IF store[k] = Absent THEN "Miss" ELSE "None",
        ![t].pc = IF store[k] = Absent THEN "fetch" ELSE "validate"]
    /\ order' = IF store[k] = Absent THEN order ELSE Touch(order, k)
    /\ readers' = IF Mode = "Polling" /\ store[k] # Absent
                   THEN readers \cup {t} ELSE readers
    /\ UNCHANGED <<source, store, highWater>>

\* The validator observes a snapshot, not an irrevocable freshness lease.
Validate(t, accepts) ==
    LET actual == work[t].value = Value(work[t].key, source[work[t].key]) IN
    /\ work[t].pc = "validate"
    /\ accepts = actual \/ (LyingValidator /\ accepts)
    /\ work' = [work EXCEPT
        ![t].certified = actual,
        ![t].kind = IF accepts THEN "Hit" ELSE "Stale",
        ![t].pc = IF accepts \/ Mode = "Polling" THEN "reply" ELSE "fetch"]
    /\ readers' = readers \ {t}
    /\ UNCHANGED <<source, store, order, highWater>>

\* One arbitrary entry of a polling pass. Enumeration and peek are snapshots;
\* any key can be selected again on a later pass.
Poll(t, k) ==
    /\ t \in Pollers
    /\ work[t].pc \in {"idle", "done"}
    /\ store[k] # Absent
    /\ work' = [work EXCEPT
        ![t] = [EmptyWork(k) EXCEPT
            !.pc = "fetch", !.value = store[k], !.kind = "Refresh"]]
    /\ UNCHANGED <<source, store, order, readers, highWater>>

Fetch(t, succeeds) ==
    LET k == work[t].key IN
    /\ work[t].pc = "fetch"
    /\ work' = [work EXCEPT
        ![t].value = IF succeeds THEN Value(k, source[k]) ELSE @,
        ![t].certified = succeeds,
        ![t].kind = IF succeeds
                    THEN IF @ = "Miss" THEN "Miss" ELSE "Refresh"
                    ELSE IF @ = "Miss" THEN "NotFound" ELSE "Stale",
        ![t].pc = IF succeeds THEN "commit"
                  ELSE IF t \in Pollers THEN "done" ELSE "reply"]
    /\ UNCHANGED <<source, store, order, readers, highWater>>

\* Each store operation is atomic relative to the hydrator's outer RwLock.
\* "failed" permits successful eviction followed by failed insertion.
Commit(t, outcome) ==
    LET k == work[t].key
        canWrite == t \in Clients \/ store[k] # Absent
        evict == canWrite /\ store[k] = Absent /\ Len(order) = Capacity
        victim == IF evict THEN Head(order) ELSE k
        base == IF evict THEN [store EXCEPT ![victim] = Absent] ELSE store
        baseOrder == IF evict THEN Tail(order) ELSE order
        writes == canWrite /\ outcome = "written"
    IN
    /\ work[t].pc = "commit"
    /\ readers = {}
    /\ store' = IF outcome = "blocked" THEN store
                ELSE IF writes THEN [base EXCEPT ![k] = work[t].value]
                ELSE base
    /\ order' = IF outcome = "blocked" THEN order
                ELSE IF writes
                     THEN IF t \in Pollers THEN baseOrder ELSE Touch(baseOrder, k)
                     ELSE baseOrder
    /\ highWater' = IF writes
                     THEN [highWater EXCEPT
                         ![k] = IF @ > work[t].value.version
                                THEN @ ELSE work[t].value.version]
                     ELSE highWater
    /\ work' = [work EXCEPT ![t].pc = IF t \in Pollers THEN "done" ELSE "reply"]
    /\ UNCHANGED <<source, readers>>

Reply(t) ==
    LET k == work[t].key
        kind == work[t].kind
    IN
    /\ work[t].pc = "reply"
    /\ work' = [work EXCEPT
        ![t].pc = "done",
        ![t].kind = IF kind = "Stale" /\ ~work[t].allowStale
                    THEN "NotValid" ELSE kind,
        ![t].freshAtReturn = IF kind \in {"Hit", "Miss", "Refresh"}
                             THEN work[t].value = Value(k, source[k])
                             ELSE TRUE]
    /\ UNCHANGED <<source, store, order, readers, highWater>>

\* stop_tracking, eviction, and partially failing flush only remove entries.
\* Choosing any subset includes total success, partial success, and no success.
Cleanup(removed) ==
    /\ readers = {}
    /\ removed \subseteq Keys
    /\ store' = [k \in Keys |-> IF k \in removed THEN Absent ELSE store[k]]
    /\ order' = SelectSeq(order, LAMBDA k : k \notin removed)
    /\ UNCHANGED <<source, readers, work, highWater>>

\* Deliberate contract violation, enabled only in the negative-control model.
CallerWrite(k) ==
    /\ CallerWrites
    /\ readers = {}
    /\ store[k] # Absent
    /\ store' = [store EXCEPT ![k] = Value(k, MaxVersion + 1)]
    /\ UNCHANGED <<source, order, readers, work, highWater>>

Next ==
    \/ \E k \in Keys : SourceChange(k)
    \/ \E t \in Clients, k \in Keys, stale \in BOOLEAN : Begin(t, k, stale)
    \/ \E t \in Clients : Read(t)
    \/ \E t \in Clients, accepts \in BOOLEAN : Validate(t, accepts)
    \/ \E t \in Pollers, k \in Keys : Poll(t, k)
    \/ \E t \in Workers, succeeds \in BOOLEAN : Fetch(t, succeeds)
    \/ \E t \in Workers, outcome \in {"blocked", "failed", "written"} :
           Commit(t, outcome)
    \/ \E t \in Clients : Reply(t)
    \/ \E removed \in SUBSET Keys : Cleanup(removed)
    \/ \E k \in Keys : CallerWrite(k)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ source \in [Keys -> 0..MaxVersion]
    /\ store \in [Keys -> Values \cup {Absent}]
    /\ order \in Seq(Keys)
    /\ readers \subseteq Clients
    /\ highWater \in [Keys -> 0..(MaxVersion + 1)]
    /\ work \in [Workers ->
        [pc : Phases, key : Keys, value : Values \cup {Absent},
         kind : Results, certified : BOOLEAN, allowStale : BOOLEAN,
         freshAtReturn : BOOLEAN]]

StoreAuthenticity ==
    \A k \in Keys : store[k] # Absent =>
        /\ store[k].key = k
        /\ store[k].version <= source[k]

ReplacementIntegrity ==
    /\ Len(order) <= Capacity
    /\ Cardinality(Members(order)) = Len(order)
    /\ Members(order) = {k \in Keys : store[k] # Absent}

ReadLockIntegrity ==
    readers = {t \in Clients : Mode = "Polling" /\ work[t].pc = "validate"}

ResponseSafety ==
    \A t \in Clients : work[t].pc = "done" =>
        /\ work[t].kind \in Results \ {"None"}
        /\ (work[t].kind \in {"Hit", "Miss", "Refresh", "Stale"} =>
            /\ work[t].value # Absent
            /\ work[t].value.key = work[t].key
            /\ work[t].value.version <= source[work[t].key])
        /\ (work[t].kind \in {"Hit", "Miss", "Refresh"} => work[t].certified)
        /\ (work[t].kind = "Stale" => work[t].allowStale)

\* Intentionally stronger than the implementation's contract.
FreshAtReturn == \A t \in Clients : work[t].pc = "done" => work[t].freshAtReturn
NoStoreRollback ==
    \A k \in Keys : store[k] # Absent => store[k].version >= highWater[k]
=============================================================================
