---------------------------- MODULE Volume ----------------------------
\* A worker samples the shared volume between requests. A stale sample can
\* cause a grant. Preparation checks the actual marker again before launch.
\* A container holds its mounts even if the original mount goes away.
EXTENDS Naturals
\* Expected is fixed at submission. "none" means no shared output budget.
CONSTANTS Expected, Fault
\* The operator keeps the mount stable during container creation. A worker
\* can die after creating a folder but before accepting its assignment.
VARIABLES enabled, mounted, advertised, stage, bound, folder
vars == <<enabled, mounted, advertised, stage, bound, folder>>
Init ==
    /\ enabled = (Expected # "none")
    /\ mounted = "absent" /\ advertised = FALSE
    /\ stage = "queued" /\ bound = "none" /\ folder \in {"absent", "foreign", "used"}
Enable ==
    /\ stage = "queued" /\ ~enabled
    /\ enabled' = TRUE /\ advertised' = FALSE
    /\ UNCHANGED <<mounted, stage, bound, folder>>
VolumeChanges ==
    /\ mounted' \in {"absent", "right", "other"}
    /\ UNCHANGED <<enabled, advertised, stage, bound, folder>>
Probe ==
    /\ advertised' = (~enabled \/ mounted = "right")
    /\ UNCHANGED <<enabled, mounted, stage, bound, folder>>
Grant ==
    /\ stage = "queued" /\ advertised
    /\ stage' = "granted"
    /\ UNCHANGED <<enabled, mounted, advertised, bound, folder>>
JobVolume == IF Fault = "upgrade" /\ enabled THEN "right" ELSE Expected
Prepare ==
    /\ stage = "granted"
    /\ JobVolume = "none" \/ mounted = JobVolume \/ Fault = "stale"
    /\ JobVolume = "none" \/ folder \in {"absent", "mine"} \/ Fault = "adopt"
    /\ folder' = IF JobVolume # "none" /\ folder = "absent" THEN "mine" ELSE folder
    /\ bound' = IF JobVolume = "none" THEN "none" ELSE mounted
    /\ stage' = "prepared"
    /\ UNCHANGED <<enabled, mounted, advertised>>
Crash ==
    /\ stage = "prepared"
    /\ stage' = "granted"
    /\ bound' = "none"
    /\ UNCHANGED <<enabled, mounted, advertised, folder>>
Launch ==
    /\ stage = "prepared"
    /\ JobVolume = "none" \/ mounted = JobVolume \/ Fault = "reopen"
    /\ stage' = "running"
    /\ bound' = IF Fault = "reopen" THEN mounted ELSE bound
    /\ UNCHANGED <<enabled, mounted, advertised, folder>>
Spec == Init /\ [][Enable \/ VolumeChanges \/ Probe \/ Grant \/ Prepare \/ Crash \/ Launch]_vars
CorrectVolume == stage = "running" => bound = Expected /\ ((Expected # "none") <=> (folder = "mine"))
======================================================================
