------------------------- MODULE TieredCoherence -------------------------
EXTENDS Naturals

CONSTANTS TopFirst, Absent
VARIABLES upper, lower, phase
vars == <<upper, lower, phase>>

\* A prior read has filled both tiers with version zero. One refresh to version
\* one is enough to expose partial-failure behavior; the outer lock excludes
\* reads until this write operation completes.
Init == upper = 0 /\ lower = 0 /\ phase = "first"

First ==
    /\ phase = "first"
    /\ IF TopFirst THEN /\ upper' = 1
                       /\ UNCHANGED lower
                   ELSE /\ lower' = 1
                       /\ UNCHANGED upper
    /\ phase' = "second"

Second(succeeds) ==
    /\ phase = "second"
    /\ IF TopFirst
       THEN /\ lower' = (IF succeeds THEN 1 ELSE lower)
            /\ UNCHANGED upper
       ELSE /\ upper' = (IF succeeds THEN 1 ELSE upper)
            /\ UNCHANGED lower
    /\ phase' = "done"

EvictUpper ==
    /\ phase = "done"
    /\ upper' = Absent
    /\ UNCHANGED <<lower, phase>>

EvictLower ==
    /\ phase = "done"
    /\ lower' = Absent
    /\ UNCHANGED <<upper, phase>>

Promote ==
    /\ phase = "done" /\ upper = Absent /\ lower # Absent
    /\ upper' = lower
    /\ UNCHANGED <<lower, phase>>

Next == First \/ (\E succeeds \in BOOLEAN : Second(succeeds))
        \/ EvictUpper \/ EvictLower \/ Promote
Spec == Init /\ [][Next]_vars
TypeOK == upper \in {Absent, 0, 1} /\ lower \in {Absent, 0, 1}
          /\ phase \in {"first", "second", "done"}

\* Bottom-first prevents a newer upper tier from exposing an older lower tier
\* when the upper entry is evicted. It does NOT make the tiers equal.
NoOlderLower ==
    phase = "done" /\ upper # Absent /\ lower # Absent => upper <= lower
EqualCopies ==
    phase = "done" /\ upper # Absent /\ lower # Absent => upper = lower
=============================================================================
