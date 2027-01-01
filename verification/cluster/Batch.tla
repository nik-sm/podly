----------------------------- MODULE Batch ------------------------------
\* B is preparing. One reply both grants A and cancels B. Receiving a
\* grant can fail, or make a different preparation ready to launch.
CONSTANT Fault
VARIABLES reply, ready, canceled, launched, stage
vars == <<reply, ready, canceled, launched, stage>>
Init ==
    /\ reply \in {"grantFirst","cancelFirst"} /\ stage = "before"
    /\ ready = FALSE /\ canceled = FALSE /\ launched = FALSE
FinishPreparation ==
    /\ ready' = TRUE /\ UNCHANGED <<reply,canceled,launched,stage>>
Receive ==
    /\ stage = "before" /\ stage' = "received"
    /\ canceled' = (reply = "cancelFirst" \/ Fault = "none")
    /\ UNCHANGED <<reply,ready,launched>>
Grant ==
    /\ stage = "received"
    /\ stage' \in {"processed","error"}
    /\ canceled' = (canceled \/ stage' = "processed" \/ Fault # "error")
    /\ UNCHANGED <<reply,ready,launched>>
Launch ==
    /\ ready /\ ~canceled
    /\ stage \in {"processed","error"} \/ (stage = "received" /\ Fault = "early")
    /\ launched' = TRUE /\ UNCHANGED <<reply,ready,canceled,stage>>
Spec == Init /\ [][FinishPreparation \/ Receive \/ Grant \/ Launch]_vars
Safe == ~launched
=========================================================================
