------------------------------- MODULE Drain -------------------------------
\* A worker may have received grants before an operator asks for a stop.
\* After the worker withdraws capacity the server sends only existing grants.
EXTENDS Naturals
CONSTANT Fault
VARIABLES mode, state, late, canceled
vars == <<mode,state,late,canceled>>
Jobs == 1..3
Init ==
    /\ mode = "run" /\ state = [j \in Jobs |-> "queued"]
    /\ late = FALSE /\ canceled = FALSE
Stop ==
    /\ mode = "run" /\ mode' \in {"cancel","drain"}
    /\ UNCHANGED <<state,late,canceled>>
Grant(j) ==
    /\ state[j] = "queued" /\ (mode = "run" \/ Fault = "late")
    /\ state' = [state EXCEPT ![j] = "granted"]
    /\ late' = (mode # "run") /\ UNCHANGED <<mode,canceled>>
Start(j) ==
    /\ state[j] = "granted" /\ (mode # "cancel" \/ Fault = "cancel")
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ canceled' = (mode = "cancel") /\ UNCHANGED <<mode,late>>
End(j) ==
    /\ state[j] = "running" \/ (mode = "cancel" /\ state[j] = "granted")
    /\ state' = [state EXCEPT ![j] = "finished"]
    /\ UNCHANGED <<mode,late,canceled>>
Done == \A j \in Jobs : state[j] \in {"queued","finished"}
Quit ==
    /\ mode \in {"cancel","drain"} /\ (Done \/ Fault = "early")
    /\ mode' = "stopped" /\ UNCHANGED <<state,late,canceled>>
\* Automatic starts after a crash or reboot retain an operator stop. Only
\* an explicit start clears a completed stop.
Boot ==
    /\ mode # "run"
    /\ mode' = IF Fault = "restart" THEN "run" ELSE mode
    /\ late' = (mode' = "run")
    /\ UNCHANGED <<state,canceled>>
Resume ==
    /\ mode = "stopped" /\ mode' = "run"
    /\ UNCHANGED <<state,late,canceled>>
Next == Boot \/ Resume \/ Stop \/ Quit \/ \E j \in Jobs : Grant(j) \/ Start(j) \/ End(j)
Spec == Init /\ [][Next]_vars
Safe == ~late /\ ~canceled /\ (mode = "stopped" => Done)
=============================================================================
