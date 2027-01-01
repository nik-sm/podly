--------------------------- MODULE Recovery ---------------------------
\* An old assignment can arrive in the copied list before the worker
\* reports its journal. The worker never accepts an old grant now.
EXTENDS Naturals
CONSTANT Fault
VARIABLES journal, copied, reported, spec, delivered, decision
vars == <<journal,copied,reported,spec,delivered,decision>>
Init ==
    /\ journal \in {"absent","open","sending","deleted","returnedToSuccessor"}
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
\* The worker still has the files during a temporary packing error.
\* The worker reports a pending delivery during the entire retry delay.
Packing ==
    /\ ~delivered /\ journal \in {"sending","retry"}
    /\ journal' = IF journal = "sending" THEN "retry" ELSE "sending"
    /\ UNCHANGED <<copied,reported,spec,delivered,decision>>
Moving == journal = "sending" \/ (journal = "retry" /\ Fault # "hidden")
Deliver ==
    /\ (reported \/ Fault = "ahead") /\ journal = "sending" /\ delivered' = TRUE
    /\ UNCHANGED <<journal,copied,reported,spec,decision>>
Decide ==
    /\ reported /\ (copied \/ spec)
    /\ decision' = CASE journal = "open" ->
          IF spec \/ Fault = "partial" THEN "reserve" ELSE "defer"
       [] journal = "absent" -> IF Fault = "copy" THEN "reserve" ELSE "lost"
       [] delivered -> "ready"
       \* The job's original server can also be missing files, after
       \* the worker returned results to a successor, then came back.
       [] Moving \/ Fault = "wait"
          \/ (journal = "returnedToSuccessor" /\ Fault = "origin") -> "wait"
       [] OTHER -> "lost"
    /\ UNCHANGED <<journal,copied,reported,spec,delivered>>
Next == Copy \/ Report \/ Details \/ Packing \/ Deliver \/ Decide
Spec == Init /\ [][Next]_vars
Safe == /\ decision = "reserve" => (journal = "open" /\ spec)
        /\ decision = "wait" => journal \in {"sending","retry"}
        /\ decision = "lost" => journal \in {"absent","deleted","returnedToSuccessor"}
        /\ decision = "ready" => delivered
        /\ delivered => reported
=======================================================================
