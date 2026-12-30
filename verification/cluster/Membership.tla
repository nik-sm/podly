--------------------------- MODULE Membership ---------------------------
\* Oak has a grant. Another worker can reuse the name. The original worker
\* can return under the name pine, with its original credential.
CONSTANT Fault
VARIABLES owner, members, known, invalidated, outcome, replaced, consumer
vars == <<owner, members, known, invalidated, outcome, replaced, consumer>>
Init == /\ owner = "oak" /\ members = {"oak"} /\ known = "oak"
        \* A successor knows the prior credential before the full journal.
        /\ outcome \in {"unknown","open"} /\ invalidated = FALSE
        /\ replaced = FALSE /\ consumer = "absent"
Remove ==
    /\ owner # "absent"
    /\ members' = members \ {owner} /\ owner' = "absent"
    /\ invalidated' = (outcome # "unknown" \/ Fault # "late")
    /\ known' = IF Fault = "keep" THEN known ELSE "absent"
    /\ UNCHANGED <<outcome,replaced,consumer>>
Reuse ==
    /\ "oak" \notin members /\ members' = members \cup {"oak"}
    /\ UNCHANGED <<owner,known,invalidated,outcome,replaced,consumer>>
Recover ==
    /\ owner = "absent" /\ "pine" \notin members
    /\ members' = members \cup {"pine"} /\ owner' = "pine"
    /\ known' = IF Fault = "ignore" THEN known ELSE "pine"
    /\ UNCHANGED <<outcome,replaced,consumer,invalidated>>
Report ==
    /\ owner # "absent"
    /\ outcome' = IF outcome \in {"unknown","open"} THEN "succeeded" ELSE "delivered"
    /\ UNCHANGED <<owner,members,known,invalidated,replaced,consumer>>
Submit ==
    /\ outcome # "unknown" /\ consumer = "absent" /\ consumer' \in {"bare","file"}
    /\ UNCHANGED <<owner,members,known,invalidated,outcome,replaced>>
\* Explicitly replace a success with a new successful job on a healthy worker.
Replace ==
    /\ outcome \in {"succeeded","delivered"} /\ owner # "oak" /\ replaced' = TRUE
    /\ consumer' = IF consumer = "original" /\ Fault = "retarget" THEN "wrong" ELSE consumer
    /\ UNCHANGED <<owner,members,known,invalidated,outcome>>
Queued == consumer \in {"bare","file"}
Blocked == /\ ~replaced /\ invalidated
           /\ ~(Fault = "bare" /\ outcome \in {"succeeded","delivered"} /\ consumer = "bare")
           /\ ~(Fault = "wait" /\ outcome = "succeeded" /\ consumer = "file")
           /\ ~(Fault = "rejoin" /\ known = "pine")
           /\ ~(Fault = "name" /\ "oak" \in members)
Grant ==
    /\ Queued /\ ~Blocked
    /\ replaced \/ outcome = "delivered" \/ (consumer = "bare" /\ outcome = "succeeded")
    /\ consumer' = IF replaced THEN "new" ELSE IF owner = "oak" THEN "original" ELSE "wrong"
    /\ UNCHANGED <<owner,members,known,invalidated,outcome,replaced>>
Spec == Init /\ [][Remove \/ Reuse \/ Recover \/ Report \/ Submit \/ Replace \/ Grant]_vars
Safe == /\ owner # "absent" => known = owner
        /\ known \in members => known = owner
        /\ Queued => (Blocked <=> (owner # "oak" /\ ~replaced))
        /\ consumer # "wrong"
=========================================================================
