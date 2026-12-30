--------------------------- MODULE Membership ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES owner, members, known
vars == <<owner, members, known>>
Names == {"oak","pine"}
Init == /\ owner = "oak" /\ members = {"oak"} /\ known = "oak"
Remove ==
    /\ owner # "absent"
    /\ members' = members \ {owner} /\ owner' = "absent"
    /\ known' = IF Fault = "keep" THEN known ELSE "absent"
Reuse ==
    /\ "oak" \notin members /\ members' = members \cup {"oak"}
    /\ UNCHANGED <<owner,known>>
Recover ==
    /\ owner = "absent" /\ "pine" \notin members
    /\ members' = members \cup {"pine"} /\ owner' = "pine"
    /\ known' = IF Fault = "ignore" THEN known ELSE "pine"
Spec == Init /\ [][Remove \/ Reuse \/ Recover]_vars
Safe == /\ owner # "absent" => known = owner
        /\ known \in members => known = owner
=========================================================================
