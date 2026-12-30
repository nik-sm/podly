--------------------------- MODULE Recovery ---------------------------
\* An old assignment can arrive in the copied list before the worker
\* reports its journal. The worker never accepts an old grant now.
EXTENDS Naturals
CONSTANT Fault
VARIABLES journal, copied, reported, spec, delivered, decision
vars == <<journal,copied,reported,spec,delivered,decision>>
Init ==
    /\ journal \in {"absent","open","sending","deleted"}
    /\ copied = FALSE /\ reported = FALSE /\ spec = FALSE
    /\ delivered = FALSE /\ decision = "none"
Copy ==
    /\ ~copied /\ copied' = TRUE
    /\ UNCHANGED <<journal,reported,spec,delivered,decision>>
Report ==
    /\ ~reported /\ reported' = TRUE
    /\ UNCHANGED <<journal,copied,spec,delivered,decision>>
Details ==
    /\ reported /\ journal # "absent" /\ spec' = TRUE
    /\ UNCHANGED <<journal,copied,reported,delivered,decision>>
Deliver ==
    /\ reported /\ journal = "sending" /\ delivered' = TRUE
    /\ UNCHANGED <<journal,copied,reported,spec,decision>>
Decide ==
    /\ reported /\ (copied \/ spec)
    /\ decision' = CASE journal = "open" ->
          IF spec \/ Fault = "partial" THEN "reserve" ELSE "defer"
       [] journal = "absent" -> IF Fault = "copy" THEN "reserve" ELSE "lost"
       [] delivered -> "ready"
       [] journal = "sending" \/ Fault = "wait" -> "wait"
       [] OTHER -> "lost"
    /\ UNCHANGED <<journal,copied,reported,spec,delivered>>
Next == Copy \/ Report \/ Details \/ Deliver \/ Decide
Spec == Init /\ [][Next]_vars
Safe == /\ decision = "reserve" => (journal = "open" /\ spec)
        /\ decision = "wait" => journal = "sending"
        /\ decision = "lost" => journal \in {"absent","deleted"}
        /\ decision = "ready" => delivered
=======================================================================
