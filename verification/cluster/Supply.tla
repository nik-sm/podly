------------------------------- MODULE Supply -------------------------------
\* Jobs that feed each other, while people replace them, workers leave and
\* return, cleanup deletes files and the server loses its disk.
\* src/cluster/serve/supply.rs takes the real server through the same steps.
\* Both must reach the same states by the same transitions.
EXTENDS Naturals, FiniteSets
\* Moves: which of "remove", "clean" and "lose" can happen. Files: whether jobs
\* need the files of others, or only their success.
CONSTANTS Count, Workers, Moves, Files, Fault
Jobs == 1..Count
VARIABLES
    state,      \* of each job. A worker can know more than the server
    needs,      \* the jobs it was submitted to run after
    heir,       \* the job that replaced it
    place,      \* its position in the queue
    on, fed,    \* the worker that got it, and the producers fixed by that grant
    members,    \* registered workers
    void,       \* assignments of removed registrations
    files,      \* what the server has of its results
    old, unseen \* jobs of a lost server, and those the new one has not heard of
vars == <<state,needs,heir,place,on,fed,members,void,files,old,unseen>>
people == <<needs,heir,place>>
grants == <<on,fed>>
world == <<members,void,files,old,unseen>>

Used == {j \in Jobs : state[j] # "new"}
Known == Used \ unseen
RECURSIVE Latest(_)
Latest(j) == IF heir[j] = 0 THEN j ELSE Latest(heir[j])
Attempts(S) == {Latest(u) : u \in S}
\* A grant fixes the producers, so look no further than granted jobs.
RECURSIVE Within(_,_)
Within(S,n) == IF n = 0 THEN {} ELSE
    LET now == Attempts(S) IN now \cup Within(UNION {needs[u] : u \in {v \in now : on[v] = 0}}, n-1)

\* The new server never starts jobs of the old one.
Lost(j) == \/ state[j] = "running" /\ on[j] \notin members
           \/ state[j] = "queued" /\ j \in old
Good(u) ==
    /\ state[u] = "ok" \/ (Fault = "early" /\ state[u] = "failed")
    /\ u \notin void \/ Fault = "void"
    /\ ~Files \/ files[u] = "here" \/ Fault = "undelivered"
Ready(j) == \A u \in Attempts(needs[j]) : Good(u)
Bad(u) == \/ u \in void \/ state[u] \in {"failed","canceled","replaced"} \/ Lost(u)
          \/ Files /\ state[u] = "ok" /\ files[u] = "gone"
Blocked(j) == \E u \in Within(needs[j],Count) : Bad(u)
Replaceable(j) ==
    /\ heir[j] = 0
    /\ \/ state[j] \in {"queued","failed","canceled","replaced"} \/ Lost(j)
       \/ state[j] = "ok" /\ j \in void /\ Fault # "stuck"

\* The server refuses files that are already deleted, unless the producer
\* needs a replacement in any case.
Add(k,wants,at) ==
    /\ k = Cardinality(Used) + 1 /\ wants \subseteq Known /\ Cardinality(wants) <= 2
    /\ \A u \in Attempts(wants) : ~(Files /\ state[u] = "ok" /\ u \notin void /\ files[u] = "gone")
    /\ needs' = [needs EXCEPT ![k] = wants] /\ place' = [place EXCEPT ![k] = at]
    /\ UNCHANGED <<grants,world>>
Last == Cardinality(Known) + 1
Submit(k,wants) ==
    /\ Add(k,wants,Last) /\ state' = [state EXCEPT ![k] = "queued"] /\ UNCHANGED heir
\* Until recovery is complete, the server cannot rule out every loop.
Resubmit(j,k,wants) ==
    LET waits == state[j] = "queued" /\ j \notin old IN
    /\ j \in Known /\ Replaceable(j)
    /\ j \notin Within(wants,Count) \/ Fault = "loop"
    /\ Within(wants,Count) \cap unseen = {}
    /\ Add(k,wants,IF waits THEN place[j] ELSE Last)
    /\ state' = [state EXCEPT ![k] = "queued", ![j] = IF waits THEN "replaced" ELSE @]
    /\ heir' = [heir EXCEPT ![j] = k]
Cancel(j) ==
    /\ state[j] = "queued" /\ j \notin old
    /\ state' = [state EXCEPT ![j] = "canceled"] /\ UNCHANGED <<people,grants,world>>
Start(j,w) ==
    /\ state[j] = "queued" /\ (j \notin old \/ Fault = "adopt") /\ w \in members /\ Ready(j)
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ on' = [on EXCEPT ![j] = w] /\ fed' = [fed EXCEPT ![j] = Attempts(needs[j])]
    /\ UNCHANGED <<people,world>>
End(j) ==
    /\ state[j] = "running" /\ on[j] \in members
    /\ \E r \in {"ok","failed"} : state' = [state EXCEPT ![j] = r]
    /\ UNCHANGED <<people,grants,world>>
Deliver(j) ==
    /\ Files /\ state[j] = "ok" /\ files[j] = "none" /\ j \notin unseen /\ on[j] \in members
    /\ files' = [files EXCEPT ![j] = "here"]
    /\ UNCHANGED <<state,people,grants,members,void,old,unseen>>
\* An open job protects the files that it got or would get now.
Protects(c,j) ==
    /\ state[c] \in {"queued","running"} /\ heir[c] = 0 /\ c \notin old
    /\ j \in IF on[c] = 0 THEN Attempts(needs[c]) ELSE fed[c]
Clean(j) ==
    /\ "clean" \in Moves /\ state[j] = "ok" /\ files[j] # "gone"
    /\ files[j] = "here" \/ on[j] \notin members
    /\ (\A c \in Jobs : ~Protects(c,j)) \/ Fault = "unprotected"
    /\ files' = [files EXCEPT ![j] = "gone"]
    /\ UNCHANGED <<state,people,grants,members,void,old,unseen>>
Remove(w) ==
    /\ "remove" \in Moves /\ w \in members /\ members' = members \ {w}
    /\ void' = void \cup {j \in Jobs : on[j] = w}
    /\ UNCHANGED <<state,people,grants,files,old,unseen>>
Rejoin(w) ==
    /\ w \notin members /\ members' = members \cup {w}
    /\ UNCHANGED <<state,people,grants,void,files,old,unseen>>
\* A new server hears of the old jobs one by one, in any order. Copies do not
\* say who replaced a job, or what a job needed that is over and never ran.
\* A worker deletes its files after delivery, so these are lost for good. No
\* setup combines this with cleanup. Each worker has reported once to the new
\* server, which cannot know the former identity of a worker before that.
Lose ==
    /\ "lose" \in Moves /\ old = {} /\ Used # {}
    /\ old' = Used /\ unseen' = Used /\ members' = Workers /\ void' = {}
    /\ heir' = [j \in Jobs |-> 0] /\ place' = [j \in Jobs |-> 0]
    /\ needs' = [j \in Jobs |-> IF state[j] \in {"canceled","replaced"} THEN {} ELSE needs[j]]
    /\ files' = [j \in Jobs |-> IF files[j] = "here" THEN "gone" ELSE files[j]]
    /\ UNCHANGED <<state,grants>>
Hear(j) ==
    /\ j \in unseen /\ (IF on[j] = 0 THEN members # {} ELSE on[j] \in members)
    /\ unseen' = unseen \ {j} /\ place' = [place EXCEPT ![j] = Last]
    /\ UNCHANGED <<state,needs,heir,grants,members,void,files,old>>

Init ==
    /\ state = [j \in Jobs |-> "new"] /\ needs = [j \in Jobs |-> {}]
    /\ heir = [j \in Jobs |-> 0] /\ place = [j \in Jobs |-> 0]
    /\ on = [j \in Jobs |-> 0] /\ fed = [j \in Jobs |-> {}]
    /\ members = Workers /\ void = {} /\ files = [j \in Jobs |-> "none"]
    /\ old = {} /\ unseen = {}
Next ==
    \/ \E k \in Jobs, wants \in SUBSET Used : Submit(k,wants) \/ \E j \in Used : Resubmit(j,k,wants)
    \/ \E j \in Jobs : Cancel(j) \/ End(j) \/ Deliver(j) \/ Clean(j) \/ Hear(j) \/ \E w \in Workers : Start(j,w)
    \/ \E w \in Workers : Remove(w) \/ Rejoin(w)
    \/ Lose
Spec == Init /\ [][Next]_vars

Waits(j) == state[j] = "queued" /\ j \notin old
\* Whatever a job got came from jobs that succeeded.
Fed == \A j \in Jobs : \A u \in fed[j] : state[u] = "ok"
\* The files of a job stay until those who got them have ended.
Kept == \A c \in Jobs : Files /\ state[c] = "running" /\ heir[c] = 0 /\ c \notin old =>
    \A u \in fed[c] : files[u] = "here"
NoLoop == \A j \in Jobs : Waits(j) => j \notin Within(needs[j],Count)
\* Whoever is blocked has a way out: replace the blocker, or first let it end.
WayOut == \A j \in Jobs : Waits(j) /\ Blocked(j) =>
    \E u \in Within(needs[j],Count) : Bad(u) /\ (Replaceable(u) \/ (state[u] = "running" /\ on[u] \in members))
\* Nobody is told to wait for something that will not happen by itself.
Clear == \A j \in Jobs : Waits(j) /\ ~Ready(j) /\ ~Blocked(j) =>
    \E u \in Within(needs[j],Count) :
        Waits(u) \/ (state[u] = "running" /\ on[u] \in members) \/ (state[u] = "ok" /\ files[u] = "none" /\ on[u] \in members)
Safe == Fed /\ Kept /\ NoLoop /\ WayOut /\ Clear
\* A removed registration feeds no new job, and a new server starts no old one.
Fresh == [][\A j \in Jobs : state[j] = "queued" /\ state'[j] = "running" => j \notin old /\ fed'[j] \cap void = {}]_vars
=============================================================================
