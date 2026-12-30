----------------------------- MODULE Workspace -----------------------------
\* Three attempts using one worktree. Job 3 uses a different image.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES phase, host, latest, saved, stale
vars == <<phase,host,latest,saved,stale>>
Jobs == 1..3
Hosts == 1..2
Active == {j \in Jobs : phase[j] \in {"active","partial","recovered"}}
Init ==
    /\ phase = [j \in Jobs |-> "waiting"]
    /\ host = [j \in Jobs |-> 0]
    /\ latest = 0 /\ saved = [h \in Hosts |-> 0]
    /\ stale = FALSE
Compatible(x,y) == (x = 3) = (y = 3)
Recover(j) ==
    /\ phase[j] = "active"
    \* The open job's workspace key can arrive before the full journal entry.
    /\ phase' = [phase EXCEPT ![j] = "partial"]
    \* A replacement server has no trusted build history for reuse.
    /\ latest' = 0 /\ UNCHANGED <<host,saved,stale>>
Details(j) ==
    /\ phase[j] = "partial"
    /\ phase' = [phase EXCEPT ![j] = "recovered"]
    /\ UNCHANGED <<host,latest,saved,stale>>
Grant(j,h) ==
    LET prev == saved[h]
        ok == prev # 0 /\ prev = latest /\ Compatible(j,prev)
        use == ok \/ (prev # 0 /\ Fault = "reuse")
    IN /\ phase[j] = "waiting" /\ (Active = {} \/ Fault = "overlap"
             \/ (Fault = "partial" /\ \E k \in Active : phase[k] = "partial")
             \/ (Fault = "forgetRecovered" /\ \E k \in Active : phase[k] = "recovered"))
       /\ phase' = [phase EXCEPT ![j] = "active"]
       /\ host' = [host EXCEPT ![j] = h]
       /\ saved' = [saved EXCEPT ![h] = 0]
       /\ stale' = use /\ ~ok
       /\ latest' = j
End(j) ==
    /\ j \in Active
    /\ \E outcome \in {"ok","failed","lost"} :
        /\ phase' = [phase EXCEPT ![j] = outcome]
        /\ saved' = [saved EXCEPT ![host[j]] = IF outcome = "ok" \/ Fault = "failed" THEN j ELSE 0]
    /\ UNCHANGED <<host,latest,stale>>
Next == \E j \in Jobs : (\E h \in Hosts : Grant(j,h)) \/ End(j) \/ Recover(j) \/ Details(j)
Spec == Init /\ [][Next]_vars
Private == Cardinality(Active) <= 1
Fresh == ~stale /\ (\A h \in Hosts : saved[h] # 0 => phase[saved[h]] = "ok")
Safe == Private /\ Fresh
=============================================================================
