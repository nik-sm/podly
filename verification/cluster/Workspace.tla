----------------------------- MODULE Workspace -----------------------------
\* Three attempts using one worktree. Job 3 uses a different image.
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, host, latest, trusted, saved, stale, overlap
vars == <<phase,host,latest,trusted,saved,stale,overlap>>
Jobs == 1..3
Hosts == 1..2
Active == {j \in Jobs : phase[j] \in {"granted","active","partial","reregistered","recovered"}}
Init ==
    /\ phase = [j \in Jobs |-> "waiting"]
    /\ host = [j \in Jobs |-> 0]
    /\ latest = 0 /\ trusted = FALSE /\ saved = [h \in Hosts |-> 0]
    /\ stale = FALSE /\ overlap = FALSE
Compatible(x,y) == (x = 3) = (y = 3)
\* A durable grant can outlive removal even before journal acceptance.
Advance(j,from,to) ==
    /\ phase[j] = from
    /\ phase' = [phase EXCEPT ![j] = to]
    /\ trusted' = (trusted /\ ~(latest = j /\ to \in {"missing","missingGrant"}))
    /\ UNCHANGED <<host,latest,saved,stale,overlap>>
Retire ==
    /\ latest # 0 /\ phase[latest] = "ok" /\ trusted' = FALSE
    /\ UNCHANGED <<phase,host,latest,saved,stale,overlap>>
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
    /\ latest' = 0 /\ trusted' = FALSE /\ UNCHANGED <<host,saved,stale,overlap>>
\* The sandbox mounts the host checkout under /workspaces. Job 2 uses
\* that mount, while jobs 1 and 3 use the same checkout on the host.
Key(j) == IF j = 2 /\ Fault = "mount" THEN "/workspaces/repo" ELSE "/repo"
Ignored(j) ==
    \/ Fault = "overlap"
    \/ Fault = "partial" /\ phase[j] = "partial"
    \/ Fault = "membership" /\ phase[j] = "reregistered"
    \/ Fault = "forgetRecovered" /\ phase[j] = "recovered"
    \/ Fault = "rejoin" /\ phase[j] = "active" /\ latest # 0 /\ latest # j
    \/ Fault = "journal" /\ phase[j] = "granted" /\ latest # 0 /\ latest # j
Grant(j,h) ==
    LET prev == saved[h]
        ok == prev # 0 /\ prev = latest /\ Compatible(j,prev)
        use == (ok /\ (trusted \/ Fault = "removed")) \/ (prev # 0 /\ Fault = "reuse")
    IN /\ phase[j] = "waiting"
       /\ \A k \in Jobs : host[k] = h => phase[k] \notin {"missing","missingGrant","missingPartial"}
       /\ \A k \in Active : Key(j) # Key(k) \/ Ignored(k)
       \* Rejoin can reveal overlapping builds. Never grant a third one.
       /\ overlap' = (Active # {})
       /\ phase' = [phase EXCEPT ![j] = "granted"]
       /\ host' = [host EXCEPT ![j] = h]
       /\ saved' = [saved EXCEPT ![h] = 0]
       /\ stale' = use /\ ~(ok /\ trusted)
       /\ latest' = j /\ trusted' = TRUE
End(j) ==
    /\ j \in Active
    /\ \E outcome \in {"ok","failed","lost"} :
        /\ phase' = [phase EXCEPT ![j] = outcome]
        /\ saved' = [saved EXCEPT ![host[j]] = IF outcome = "ok" \/ Fault = "failed" THEN j ELSE 0]
    /\ UNCHANGED <<host,latest,trusted,stale,overlap>>
Next == Retire \/ \E j \in Jobs : (\E h \in Hosts : Grant(j,h)) \/ End(j) \/ Local(j) \/ Recover(j)
                        \/ Journal(j)
Spec == Init /\ [][Next]_vars
Fresh == ~stale /\ (\A h \in Hosts : saved[h] # 0 => phase[saved[h]] = "ok")
Safe == ~overlap /\ Fresh
=============================================================================
