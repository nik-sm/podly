--------------------------- MODULE Producers ----------------------------
\* A failed, X replaced A, B used X. A new server can learn of B without
\* learning about the replacement. C is a new job that waits for B.
CONSTANT Fault
VARIABLES server, link, b, actual, recorded, project, c
vars == <<server, link, b, actual, recorded, project, c>>
Init ==
    /\ server = "first" /\ link = TRUE /\ b = "running"
    /\ actual = "X" /\ recorded = "X" /\ project = "game" /\ c = "absent"
Recover ==
    /\ server = "first" /\ server' = "second"
    /\ link' \in BOOLEAN
    /\ b' \in {"running","lost"}
    /\ recorded' = IF Fault = "forget" THEN "unknown" ELSE recorded
    /\ project' = IF Fault = "project" THEN "unknown" ELSE project
    /\ UNCHANGED <<actual,c>>
Submit ==
    /\ server = "second" /\ c = "absent" /\ c' = "queued"
    /\ UNCHANGED <<server,link,b,actual,recorded,project>>
Rejoin ==
    /\ b = "lost" /\ b' = "running"
    /\ UNCHANGED <<server,link,actual,recorded,project,c>>
Finish ==
    /\ b = "running" /\ b' = "done"
    /\ UNCHANGED <<server,link,actual,recorded,project,c>>
Start ==
    /\ c = "queued" /\ b = "done" /\ c' = "running"
    /\ UNCHANGED <<server,link,b,actual,recorded,project>>
Provenance == IF recorded # "unknown" THEN recorded ELSE IF link THEN "X" ELSE "A"
Blocked == (b = "lost" /\ Fault # "lost") \/ (b = "running" /\ ~link /\ Fault = "traverse")
Safe == /\ Provenance = actual /\ project = "game"
        /\ (c = "queued" => (Blocked <=> (b = "lost")))
Spec == Init /\ [][Recover \/ Submit \/ Rejoin \/ Finish \/ Start]_vars
=========================================================================
