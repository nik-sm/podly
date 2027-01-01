--------------------------- MODULE Producers ----------------------------
\* A failed, X replaced A, B used X. A new server can learn of B without
\* learning about the replacement. C is a new job that waits for B.
CONSTANT Fault
VARIABLES server, link, b, actual, recorded, project, c, replacement
vars == <<server, link, b, actual, recorded, project, c, replacement>>
Init ==
    /\ server = "first" /\ link = TRUE /\ b = "running"
    /\ actual = "X" /\ recorded = "X" /\ project = "game" /\ c = "absent"
    /\ replacement = [needs |-> "none", accepted |-> FALSE]
Recover ==
    /\ server = "first" /\ server' = "second"
    /\ link' \in BOOLEAN
    /\ b' \in {"running","lost"}
    /\ recorded' = IF Fault = "forget" THEN "unknown" ELSE recorded
    /\ project' = IF Fault = "project" THEN "unknown" ELSE project
    /\ UNCHANGED <<actual,c,replacement>>
Submit ==
    /\ server = "second" /\ c = "absent" /\ c' = "queued"
    /\ UNCHANGED <<server,link,b,actual,recorded,project,replacement>>
Rejoin ==
    /\ b = "lost" /\ b' = "running"
    /\ UNCHANGED <<server,link,actual,recorded,project,c,replacement>>
Finish ==
    /\ b = "running" /\ b' = "done"
    /\ UNCHANGED <<server,link,actual,recorded,project,c,replacement>>
Start ==
    /\ c = "queued" /\ b = "done" /\ c' = "running"
    /\ UNCHANGED <<server,link,b,actual,recorded,project,replacement>>
\* With no A -> X link, the successor may replace A. B already used X.
\* A canceled queue entry D still follows replacements of A.
Replace ==
    /\ server = "second" /\ ~link /\ replacement.needs = "none"
    /\ \E after \in {"B","D"} :
        LET followsA == IF after = "B" THEN Fault = "cycle" ELSE Fault # "canceled"
        IN replacement' = [needs |-> after, accepted |-> ~followsA]
    /\ UNCHANGED <<server,link,b,actual,recorded,project,c>>
Requested == IF link THEN "X" ELSE IF replacement.accepted THEN "replacement" ELSE "A"
Provenance == IF recorded # "unknown" THEN recorded ELSE Requested
Blocked == (b = "lost" /\ Fault # "lost") \/ (b = "running" /\ ~link /\ Fault = "traverse")
Safe == /\ Provenance = actual /\ project = "game"
        /\ (replacement.accepted <=> (replacement.needs = "B"))
        /\ (c = "queued" => (Blocked <=> (b = "lost")))
Spec == Init /\ [][Recover \/ Submit \/ Rejoin \/ Finish \/ Start \/ Replace]_vars
=========================================================================
