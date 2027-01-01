--------------------------- MODULE SharedOutput ---------------------------
\* One worker supervises one successful command. A periodic scan can observe
\* excess before the job removes a file, then return after the command exits.
\* The original job directory stays unchanged once the command exits.
CONSTANT Fault
VARIABLES phase, size, sample, exceeded, observed, moved
vars == <<phase, size, sample, exceeded, observed, moved>>
Readings == {"within", "over", "error"}
Init ==
    /\ phase = "running" /\ size \in Readings
    /\ sample = "none" /\ exceeded = FALSE /\ observed = FALSE
    \* After a change of membership the new volume may be empty.
    /\ moved \in BOOLEAN
Read == IF moved /\ Fault = "wrongVolume" THEN "within" ELSE size
Change ==
    /\ phase = "running" /\ size' \in Readings
    /\ UNCHANGED <<phase, sample, exceeded, observed, moved>>
Sample ==
    /\ phase = "running" /\ sample = "none" /\ ~exceeded
    /\ sample' = Read
    \* The history variable records the actual observation independently
    \* of whether the worker has processed the scan's reply.
    /\ observed' = (observed \/ size = "over")
    /\ UNCHANGED <<phase, size, exceeded, moved>>
Receive ==
    /\ phase \in {"running","exited"} /\ sample # "none"
    /\ exceeded' = (exceeded \/ (sample = "over" /\ Fault # "forget"))
    /\ sample' = "none"
    /\ UNCHANGED <<phase, size, observed, moved>>
Exit ==
    /\ phase = "running" /\ phase' = "exited"
    /\ UNCHANGED <<size, sample, exceeded, observed, moved>>
Final ==
    /\ phase = "exited" /\ (sample = "none" \/ Fault = "race")
    /\ phase' = IF ~exceeded /\ (Read = "within" \/ Fault = "skip"
                               \/ (Read = "error" /\ Fault = "ignoreError"))
                THEN "success" ELSE "failed"
    /\ UNCHANGED <<size, sample, exceeded, observed, moved>>
Next == Change \/ Sample \/ Receive \/ Exit \/ Final
Spec == Init /\ [][Next]_vars
Correct == phase \in {"success","failed"} =>
           ((phase = "success") <=> (~observed /\ size = "within"))
=============================================================================
