---------------------------- MODULE Volume ----------------------------
\* A worker samples the shared volume between requests. A stale sample can
\* cause a grant. Preparation checks the actual marker again before launch.
\* A container holds its mounts even if the original mount goes away.
EXTENDS Naturals
CONSTANTS Expected, Fault
VARIABLES mounted, advertised, stage, bound
vars == <<mounted, advertised, stage, bound>>
Init ==
    /\ mounted = "absent" /\ advertised = FALSE
    /\ stage = "queued" /\ bound = "none"
VolumeChanges ==
    /\ mounted' \in {"absent", "right", "other"}
    /\ UNCHANGED <<advertised, stage, bound>>
Probe ==
    /\ advertised' = (Expected = "none" \/ mounted = Expected)
    /\ UNCHANGED <<mounted, stage, bound>>
Grant ==
    /\ stage = "queued" /\ advertised
    /\ stage' = "granted"
    /\ UNCHANGED <<mounted, advertised, bound>>
Prepare ==
    /\ stage = "granted"
    /\ Expected = "none" \/ mounted = Expected \/ Fault = "stale"
    /\ bound' = IF Expected = "none" THEN "none" ELSE mounted
    /\ stage' = "prepared"
    /\ UNCHANGED <<mounted, advertised>>
Launch ==
    /\ stage = "prepared"
    /\ stage' = "running"
    /\ bound' = IF Fault = "reopen" THEN mounted ELSE bound
    /\ UNCHANGED <<mounted, advertised>>
Spec == Init /\ [][VolumeChanges \/ Probe \/ Grant \/ Prepare \/ Launch]_vars
CorrectVolume == stage = "running" => bound = Expected
======================================================================
