----------------------------- MODULE Retire -----------------------------
\* The server acknowledged a complete two-file result. The worker can
\* restart against either that server or a successor with no files.
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, active, durable, files
vars == <<phase, active, durable, files>>
Init ==
    /\ phase = "confirmed" /\ files = 2
    /\ active = TRUE /\ durable = TRUE

\* Only a folder named for the job is eligible for delivery.
Rename ==
    /\ phase = "confirmed" /\ phase' = "renamed"
    /\ active' = (Fault = "inPlace")
    /\ UNCHANGED <<durable, files>>

\* A process crash can leave the rename visible but not yet durable.
\* Sync before removing leftovers on startup too.
Sync ==
    /\ phase = "renamed" \/ (phase = "restart" /\ ~active)
    /\ phase' = "deleting"
    /\ durable' = IF Fault = "unsynced" \/ (phase = "restart" /\ Fault = "startup")
                  THEN durable ELSE active
    /\ UNCHANGED <<active, files>>
Delete ==
    /\ phase = "deleting" /\ files > 0
    /\ files' = files - 1
    /\ UNCHANGED <<phase, active, durable>>
\* A disk error after confirmation can leave cleanup for the next start.
\* No other delivery remains to clear an error from this one.
RemovalFails ==
    /\ phase \in {"confirmed", "renamed", "deleting"}
    /\ phase' = "failed"
    /\ UNCHANGED <<active, durable, files>>
Drain ==
    /\ phase = "failed" /\ Fault # "hold"
    /\ phase' = "stopped"
    /\ UNCHANGED <<active, durable, files>>
Crash ==
    /\ phase' = "restart"
    /\ active' \in {active, durable}
    /\ UNCHANGED <<durable, files>>
Redeliver ==
    /\ phase = "restart" /\ active
    /\ phase' = "confirmed"
    /\ UNCHANGED <<active, durable, files>>
Next == Rename \/ Sync \/ Delete \/ RemovalFails \/ Drain \/ Crash \/ Redeliver
Spec == Init /\ [][Next]_vars
CanDrain == phase = "failed" => ENABLED Drain
Safe == (phase = "restart" /\ active) => files = 2
=========================================================================
