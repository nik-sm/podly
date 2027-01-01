----------------------------- MODULE Workspace -----------------------------
\* Three attempts using one worktree. The two workers keep independent snapshots.
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, host, latest, trusted, saved, stale, overlap
vars == <<phase,host,latest,trusted,saved,stale,overlap>>
Jobs == 1..3
Hosts == 1..2
\* A normal command failure or missing output can leave reusable build products.
\* A cancellation, timeout or worker error counts as interrupted.
Reusable == {"ok","failed"}
Active == {j \in Jobs : phase[j] \in {"granted","active","partial","reregistered","recovered"}}
Init ==
    /\ phase = [j \in Jobs |-> "waiting"]
    /\ host = [j \in Jobs |-> 0]
    /\ latest = [h \in Hosts |-> 0] /\ trusted = [h \in Hosts |-> FALSE] /\ saved = [h \in Hosts |-> 0]
    /\ stale = FALSE /\ overlap = FALSE
Compatible(x,y) == (x = 2) = (y = 2)
\* A durable grant can outlive removal even before journal acceptance.
Advance(j,from,to) ==
    /\ phase[j] = from
    /\ phase' = [phase EXCEPT ![j] = to]
    /\ trusted' = [h \in Hosts |-> trusted[h] /\ ~(latest[h] = j /\ to \in {"missing","missingGrant"})]
    /\ UNCHANGED <<host,latest,saved,stale,overlap>>
Retire ==
    /\ \E h \in Hosts : latest[h] # 0 /\ phase[latest[h]] \in Reusable /\ trusted' = [trusted EXCEPT ![h] = FALSE]
    /\ UNCHANGED <<phase,host,latest,saved,stale,overlap>>
\* The cache can discard an idle build as a unit even if a job left
\* directories that the worker cannot read. The grant history survives.
Evict(h,readable) ==
    /\ saved[h] # 0 /\ (readable \/ Fault # "scan")
    /\ saved' = [saved EXCEPT ![h] = 0]
    /\ UNCHANGED <<phase,host,latest,trusted,stale,overlap>>
CanTrim == \A h \in Hosts : saved[h] # 0 => ENABLED Evict(h,FALSE)
Local(j) ==
    \/ Advance(j,"granted","active")
    \/ Advance(j,"granted","missingGrant")
    \/ Advance(j,"active","missing")
    \/ Advance(j,"missingGrant","granted")
    \/ Advance(j,"missing","active")
\* A worker can rejoin with a new membership before sending full details.
Journal(j) ==
    \/ Advance(j,"partial","recovered")
    \/ Advance(j,"partial","missingPartial")
    \/ Advance(j,"missingPartial","reregistered")
    \/ Advance(j,"reregistered","recovered")
Recover(j) ==
    /\ phase[j] = "active"
    \* The open job's workspace key can arrive before the full journal entry.
    /\ phase' = [phase EXCEPT ![j] = "partial"]
    \* A replacement server has no trusted build history for reuse.
    /\ latest' = [h \in Hosts |-> 0] /\ trusted' = [h \in Hosts |-> FALSE] /\ UNCHANGED <<host,saved,stale,overlap>>
\* The sandbox mounts the host checkout under /workspaces. Job 2 uses
\* that mount, while jobs 1 and 3 use the same checkout on the host.
Key(j) == IF j = 2 /\ Fault = "mount" THEN "/workspaces/repo" ELSE "/repo"
Ignored(j) ==
    \/ Fault = "overlap"
    \/ Fault = "partial" /\ phase[j] = "partial"
    \/ Fault = "membership" /\ phase[j] = "reregistered"
    \/ Fault = "forgetRecovered" /\ phase[j] = "recovered"
    \/ Fault = "rejoin" /\ phase[j] = "active" /\ (\E h \in Hosts : latest[h] # 0 /\ latest[h] # j)
    \/ Fault = "journal" /\ phase[j] = "granted" /\ (\E h \in Hosts : latest[h] # 0 /\ latest[h] # j)
Grant(j,h) ==
    LET prev == saved[h]
        ok == prev # 0 /\ prev = latest[h] /\ Compatible(j,prev)
        use == (ok /\ (trusted[h] \/ Fault = "removed")) \/ (prev # 0 /\ Fault = "reuse")
    IN /\ phase[j] = "waiting"
       /\ \A k \in Jobs : host[k] = h => phase[k] \notin {"missing","missingGrant","missingPartial"}
       /\ \A k \in Active : Key(j) # Key(k) \/ Ignored(k)
       \* Rejoin can reveal overlapping builds. Never grant a third one.
       /\ overlap' = (Active # {})
       /\ phase' = [phase EXCEPT ![j] = "granted"]
       /\ host' = [host EXCEPT ![j] = h]
       /\ saved' = [saved EXCEPT ![h] = 0]
       /\ stale' = use /\ ~(ok /\ trusted[h])
       /\ latest' = [latest EXCEPT ![h] = j] /\ trusted' = [trusted EXCEPT ![h] = TRUE]
End(j) ==
    /\ j \in Active
    /\ \E outcome \in Reusable \cup {"interrupted","lost"} :
        /\ phase' = [phase EXCEPT ![j] = outcome]
        /\ saved' = [saved EXCEPT ![host[j]] =
            IF outcome \in Reusable \/ (Fault = "interrupted" /\ outcome = "interrupted") THEN j ELSE 0]
    /\ UNCHANGED <<host,latest,trusted,stale,overlap>>
Next == Retire \/ (\E h \in Hosts, readable \in BOOLEAN : Evict(h,readable))
               \/ \E j \in Jobs : (\E h \in Hosts : Grant(j,h)) \/ End(j) \/ Local(j) \/ Recover(j)
                        \/ Journal(j)
Spec == Init /\ [][Next]_vars
Fresh == ~stale /\ (\A h \in Hosts : saved[h] # 0 => phase[saved[h]] \in Reusable)
Safe == ~overlap /\ Fresh
=============================================================================
