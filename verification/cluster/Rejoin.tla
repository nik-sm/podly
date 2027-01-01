----------------------------- MODULE Rejoin -----------------------------
\* The server assigned A to Oak before losing contact. A replacement B
\* can run before Oak reconnects. A may already have started or finished.
CONSTANT Fault
VARIABLES oak, a, b, canceled, received, startedLate
vars == <<oak,a,b,canceled,received,startedLate>>
Init ==
    /\ oak = "online" /\ a = "assigned" /\ b = "absent"
    /\ canceled = FALSE /\ received = FALSE /\ startedLate = FALSE
\* A successor may have only a pre-assignment copy from another worker.
\* The real assignment to Oak remains valid even if the successor cannot see it.
LoseContact ==
    /\ oak \in {"online","startup"} /\ oak' \in {"offline","unknown"}
    /\ UNCHANGED <<a,b,canceled,received,startedLate>>
\* Each accepted report starts a new interval. LoseContact waits out
\* that interval (or moves to a successor without Oak's registration).
Report ==
    /\ oak \in {"startup","offline"} /\ oak' = "online"
    /\ UNCHANGED <<a,b,canceled,received,startedLate>>
\* Oak may still be running A even after the interval expires.
Remove ==
    /\ oak = "offline" \/ (Fault = "online" /\ oak = "online")
                       \/ (Fault = "restart" /\ oak = "startup")
    /\ oak' = "removed"
    /\ UNCHANGED <<a,b,canceled,received,startedLate>>
Replace ==
    /\ oak \in {"removed","unknown"} /\ b = "absent"
    /\ b' = "queued"
    /\ canceled' = (Fault # "omit" /\ ~(Fault = "stale" /\ oak = "unknown"))
    /\ UNCHANGED <<oak,a,received,startedLate>>
StartB ==
    /\ b = "queued" /\ b' = "running"
    /\ UNCHANGED <<oak,a,canceled,received,startedLate>>
Rejoin ==
    /\ oak \in {"removed","unknown"} /\ b # "absent" /\ oak' = "joined"
    /\ UNCHANGED <<a,b,canceled,received,startedLate>>
\* Oak reports a journal entry or learns of an assignment still in transit.
\* The reply includes the durable cancellation for either case.
Sync ==
    /\ oak = "joined" /\ ~received
    /\ received' = TRUE
    /\ a' = IF canceled /\ a = "assigned" /\ Fault # "launch" THEN "refused" ELSE a
    /\ UNCHANGED <<oak,b,canceled,startedLate>>
StartA ==
    /\ a = "assigned" /\ a' = "running"
    /\ startedLate' = received
    /\ UNCHANGED <<oak,b,canceled,received>>
FinishA ==
    /\ a = "running" /\ a' = "finished"
    /\ UNCHANGED <<oak,b,canceled,received,startedLate>>
StopA ==
    /\ received /\ canceled /\ a = "running" /\ Fault # "ignore"
    /\ a' = "stopped"
    /\ UNCHANGED <<oak,b,canceled,received,startedLate>>
Restart ==
    /\ canceled' = IF Fault = "forget" THEN FALSE ELSE canceled
    \* A restart loses report times but preserves existing registrations.
    /\ oak' = IF oak \in {"online","offline"} THEN "startup" ELSE oak
    /\ UNCHANGED <<a,b,received,startedLate>>
Next == Report \/ Remove \/ LoseContact \/ Replace \/ StartB \/ Rejoin \/ Sync \/ StartA \/ FinishA \/ StopA \/ Restart
Spec == Init /\ [][Next]_vars
Fair == Spec /\ WF_vars(Sync) /\ WF_vars(StopA)
OnlyOffline == [][(oak \in {"online","startup"}) => oak' # "removed"]_vars
Safe == ~startedLate /\ (b # "absent" => canceled)
Settles == (oak = "joined") ~> (a \in {"refused","finished","stopped"})
=============================================================================
