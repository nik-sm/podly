------------------------------- MODULE Drain -------------------------------
\* A worker may have received grants before an operator asks for a stop.
\* After the worker withdraws capacity the server sends only existing grants.
EXTENDS Naturals
CONSTANT Fault
VARIABLES mode, state, late, canceled, pending, supervisor
vars == <<mode,state,late,canceled,pending,supervisor>>
Jobs == 1..3
Init ==
    /\ mode = "run" /\ state = [j \in Jobs |-> "queued"]
    /\ supervisor = TRUE /\ pending = "none"
    /\ late = FALSE /\ canceled = FALSE
\* A non-waiting stop records the request; capacity may still be on offer.
Request ==
    /\ mode = "run" /\ mode' \in {"requestCancel","requestDrain"}
    /\ UNCHANGED <<state,late,canceled,pending,supervisor>>
Stop ==
    /\ mode \in {"requestCancel","requestDrain"}
    /\ mode' = IF mode = "requestCancel" THEN "cancel" ELSE "drain"
    \* The withdrawal report supersedes any older sequence or generation.
    /\ pending' = IF pending = "offered" THEN "superseded" ELSE pending
    /\ UNCHANGED <<state,late,canceled,supervisor>>
Offering == mode \in {"run","requestCancel","requestDrain"}
Grant(j) ==
    /\ state[j] = "queued" /\ (Offering \/ Fault = "late")
    /\ state' = [state EXCEPT ![j] = "inTransit"]
    /\ late' = ~Offering /\ UNCHANGED <<mode,canceled,pending,supervisor>>
Receive(j) ==
    /\ supervisor /\ state[j] = "inTransit"
    /\ state' = [state EXCEPT ![j] = "granted"]
    /\ UNCHANGED <<mode,late,canceled,pending,supervisor>>
Start(j) ==
    /\ supervisor /\ state[j] = "granted" /\ (mode # "cancel" \/ Fault = "cancel")
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ canceled' = (mode = "cancel") /\ UNCHANGED <<mode,late,pending,supervisor>>
End(j) ==
    /\ state[j] = "running" \/ (supervisor /\ mode = "cancel" /\ state[j] = "granted")
    /\ state' = [state EXCEPT ![j] = IF @ = "running" THEN "ended" ELSE "delivered"]
    /\ UNCHANGED <<mode,late,canceled,pending,supervisor>>
Deliver(j) ==
    /\ supervisor /\ state[j] = "ended"
    /\ state' = [state EXCEPT ![j] = "delivered"]
    /\ UNCHANGED <<mode,late,canceled,pending,supervisor>>
Confirm(j) ==
    /\ state[j] = "delivered"
    /\ state' = [state EXCEPT ![j] = "finished"]
    /\ UNCHANGED <<mode,late,canceled,pending,supervisor>>
Done == \A j \in Jobs : state[j] \in {"queued","finished"}
LocalEmpty == \A j \in Jobs : state[j] \in {"queued","finished","inTransit"}
\* A stopped worker can exchange records without a launcher. Under the
\* worker lock, cancel grants that the worker never accepted. Drain may
\* observe existing jobs but must never start one without a supervisor.
Refuse(j) ==
    /\ ~supervisor /\ mode = "cancel"
    /\ state[j] \in {"inTransit","granted"}
    /\ state' = [state EXCEPT ![j] = "delivered"]
    /\ UNCHANGED <<mode,late,canceled,pending,supervisor>>
\* Done includes confirmation from the server, even after a supervisor crash.
Quit ==
    /\ mode \in {"cancel","drain"}
    /\ Done \/ Fault = "early" \/ (~supervisor /\ Fault = "unlocked")
       \/ (~supervisor /\ LocalEmpty /\ Fault = "localOnly")
       \/ (Fault = "undelivered" /\ \A j \in Jobs : state[j] \in {"queued","ended","finished"})
       \/ (Fault = "unconfirmed" /\ \A j \in Jobs : state[j] \in {"queued","delivered","finished"})
    /\ mode' = "stopped" /\ UNCHANGED <<state,late,canceled,pending,supervisor>>
\* Automatic starts after a crash or reboot retain an operator stop. Only
\* an explicit start clears a completed stop.
Boot ==
    /\ mode # "run"
    /\ mode' = IF Fault = "restart" THEN "run" ELSE mode
    /\ late' = (mode' = "run")
    /\ UNCHANGED <<state,canceled,pending,supervisor>>
Resume(valid) ==
    /\ mode = "stopped"
    /\ mode' = IF valid \/ Fault = "invalid" THEN "run" ELSE mode
    /\ late' = (~valid /\ mode' = "run")
    /\ UNCHANGED <<state,canceled,pending,supervisor>>
Crash ==
    /\ supervisor' = ~supervisor
    /\ UNCHANGED <<state,mode,late,canceled,pending>>
Offer ==
    /\ mode = "run" /\ pending' = "offered"
    /\ UNCHANGED <<state,mode,late,canceled,supervisor>>
Delayed(j) ==
    /\ state[j] = "queued"
    /\ pending = "offered" \/ (pending = "superseded" /\ Fault = "stale")
    /\ pending' = "none" /\ state' = [state EXCEPT ![j] = "inTransit"]
    /\ late' = ~Offering
    /\ UNCHANGED <<mode,canceled,supervisor>>
Next == Crash \/ Offer \/ Request \/ Boot \/ Resume(TRUE) \/ Resume(FALSE) \/ Stop \/ Quit
        \/ \E j \in Jobs : Grant(j) \/ Receive(j) \/ Refuse(j) \/ Start(j) \/ End(j)
                           \/ Deliver(j) \/ Confirm(j) \/ Delayed(j)
Spec == Init /\ [][Next]_vars
Safe == ~late /\ ~canceled /\ (mode = "stopped" => Done)
=============================================================================
