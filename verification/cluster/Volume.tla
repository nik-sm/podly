---------------------------- MODULE Volume ----------------------------
\* A worker samples the shared volume between requests. A stale sample can
\* cause a grant. Preparation checks the actual marker again before launch.
\* A container holds its mounts even if the original mount goes away.
EXTENDS Naturals
CONSTANTS Expected, Fault
\* The operator keeps the mount stable during container creation. A worker
\* can die after creating a folder but before accepting its assignment.
VARIABLES mounted, advertised, stage, bound, folder
vars == <<mounted, advertised, stage, bound, folder>>
Init ==
    /\ mounted = "absent" /\ advertised = FALSE
    /\ stage = "queued" /\ bound = "none" /\ folder \in {"absent", "foreign", "used"}
VolumeChanges ==
    /\ mounted' \in {"absent", "right", "other"}
    /\ UNCHANGED <<advertised, stage, bound, folder>>
Probe ==
    /\ advertised' = (Expected = "none" \/ mounted = Expected)
    /\ UNCHANGED <<mounted, stage, bound, folder>>
Grant ==
    /\ stage = "queued" /\ advertised
    /\ stage' = "granted"
    /\ UNCHANGED <<mounted, advertised, bound, folder>>
Prepare ==
    /\ stage = "granted"
    /\ Expected = "none" \/ mounted = Expected \/ Fault = "stale"
    /\ Expected = "none" \/ folder \in {"absent", "mine"} \/ Fault = "adopt"
    /\ folder' = IF folder = "absent" THEN "mine" ELSE folder
    /\ bound' = IF Expected = "none" THEN "none" ELSE mounted
    /\ stage' = "prepared"
    /\ UNCHANGED <<mounted, advertised>>
Crash ==
    /\ stage = "prepared"
    /\ stage' = "granted"
    /\ bound' = "none"
    /\ UNCHANGED <<mounted, advertised, folder>>
Launch ==
    /\ stage = "prepared"
    /\ Expected = "none" \/ mounted = Expected \/ Fault = "reopen"
    /\ stage' = "running"
    /\ bound' = IF Fault = "reopen" THEN mounted ELSE bound
    /\ UNCHANGED <<mounted, advertised, folder>>
Spec == Init /\ [][VolumeChanges \/ Probe \/ Grant \/ Prepare \/ Crash \/ Launch]_vars
CorrectVolume == stage = "running" => bound = Expected /\ (Expected = "none" \/ folder = "mine")
======================================================================
