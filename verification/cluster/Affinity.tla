---------------------------- MODULE Affinity -----------------------------
\* A ready build has a previous worker (including after a normal command
\* failure or missing output) and one idle alternative. Expire
\* abstracts the whole grace period. A grant ends all placement choices.
EXTENDS Naturals
CONSTANT Fault
VARIABLES ready, expired, previous, chosen, early
vars == <<ready, expired, previous, chosen, early>>
States == {"busy", "free", "offline", "ineligible"}
Init == /\ ready = FALSE /\ expired = FALSE /\ previous \in States
        /\ chosen = "none" /\ early = FALSE
BecomeReady == /\ ~ready /\ ready' = TRUE
               /\ UNCHANGED <<expired, previous, chosen, early>>
Expire == /\ (ready \/ Fault = "age") /\ ~expired /\ expired' = TRUE
          /\ UNCHANGED <<ready, previous, chosen, early>>
Change == /\ previous' \in States /\ UNCHANGED <<ready, expired, chosen, early>>
Grant(w) ==
    LET prefer == previous \in {"busy", "free"} /\ ~expired
    IN /\ ready /\ chosen = "none"
       /\ IF w = "previous" THEN previous = "free" ELSE ~prefer \/ Fault = "skip"
       /\ chosen' = w /\ early' = (w = "other" /\ prefer)
       /\ UNCHANGED <<ready, expired, previous>>
Place == Grant("previous") \/ Grant("other")
Next == BecomeReady \/ Expire \/ Change \/ Place
Spec == Init /\ [][Next]_vars /\ WF_vars(Expire) /\ WF_vars(Place)
Safe == ~early /\ (expired => ready) /\
        (ready /\ chosen = "none" /\ previous \in {"offline", "ineligible"} => ENABLED Grant("other"))
Progress == ready ~> (chosen # "none")
=============================================================================
