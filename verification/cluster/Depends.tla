------------------------------ MODULE Depends ------------------------------
\* Jobs that wait for other jobs, and new jobs that replace old ones.
\* Placement, races between requests and lost replies are checked in the other
\* models. A single worker can run two ordinary jobs at once.
EXTENDS Naturals, FiniteSets
CONSTANTS Count, Solo, Fault
Jobs == 1..Count
\* needs: the jobs it was submitted to run after. heir: the job that replaced it.
\* place: its position in the queue. fed: the jobs whose files it got.
VARIABLES state, needs, heir, place, fed
vars == <<state,needs,heir,place,fed>>

\* Separate runs assign alternating projects to the available job IDs.
Project(j) == IF Fault \in {"scoped","project"} THEN j % 2 ELSE 0
Used == {j \in Jobs : state[j] # "new"}
Running == {j \in Jobs : state[j] = "running"}
Ended == {"ok","failed","canceled","replaced"}
RECURSIVE Latest(_)
Latest(j) == IF heir[j] = 0 THEN j ELSE Latest(heir[j])
Attempts(S) == {Latest(u) : u \in S}
Done(j) == state[Latest(j)] = "ok"
Ready(j) == \A u \in needs[j] : Done(u)
\* Everything these jobs wait for, at any distance. Bounded, in case of a loop.
RECURSIVE Within(_,_)
Within(S,n) == IF n = 0 THEN {} ELSE
    LET now == Attempts(S) IN now \cup Within(UNION {needs[u] : u \in now}, n-1)
Above(j) == Within(needs[j],Count)

\* What `wait` answers, from one look at the schedule.
Fate(j) ==
    LET upstream == IF Fault = "shallow" THEN Attempts(needs[j]) ELSE Above(j) IN
    CASE state[j] = "new" -> "unknown"
      [] state[j] \in Ended -> "ended"
      [] state[j] = "queued" /\ \E u \in upstream : state[u] \in {"failed","canceled"} -> "blocked"
      [] OTHER -> "wait"

\* A missing match for any one of these jobs starts the no-worker timer.
\* The fault follows a single waiting producer, which can already be running.
NeedsWorker(j) ==
    IF state[j] # "queued" \/ Fate(j) # "wait" THEN {} ELSE
    LET pending == {u \in Above(j) : state[u] \in {"running","queued"}}
        seen == IF Fault = "oneProducer" /\ pending # {} THEN {CHOOSE u \in pending : TRUE} ELSE pending
    IN {j} \cup {u \in seen : state[u] = "queued"}

\* Waiting for a consumer must account for every job still needing a grant
\* when waiting for each of its producers separately, in any order.
AllBranches == \A j \in Used :
    NeedsWorker(j) = IF state[j] # "queued" \/ Fate(j) = "blocked" THEN {} ELSE
        {j} \cup UNION {NeedsWorker(u) : u \in Attempts(needs[j])}

Add(k,wants,at) ==
    /\ k \in Jobs /\ k = Cardinality(Used) + 1
    /\ wants \subseteq Used /\ Cardinality(wants) <= 2
    /\ needs' = [needs EXCEPT ![k] = wants]
    /\ place' = [place EXCEPT ![k] = at]
    /\ UNCHANGED fed
Submit(k,wants) ==
    /\ Add(k,wants,k)
    /\ state' = [state EXCEPT ![k] = "queued"]
    /\ UNCHANGED heir
\* The new job replaces one that has not started or did not succeed.
\* Jobs that wait for the old one are not touched.
Resubmit(old,k,wants) ==
    /\ old \in Used /\ heir[old] = 0
    /\ Project(k) = Project(old) \/ Fault = "project"
    /\ state[old] \in {"queued","failed","canceled"}
        \/ (Fault = "running" /\ state[old] = "running")
        \/ (Fault = "again" /\ state[old] = "ok")
    /\ old \notin Within(wants,Count) \/ Fault = "loop"
    /\ Add(k,wants,IF state[old] = "queued" /\ Fault # "place" THEN place[old] ELSE k)
    /\ state' = [state EXCEPT ![k] = "queued", ![old] = IF @ = "queued" THEN "replaced" ELSE @]
    /\ heir' = [heir EXCEPT ![old] = k]
Cancel(j) ==
    /\ state[j] = "queued"
    /\ state' = [state EXCEPT ![j] = "canceled"]
    /\ UNCHANGED <<needs,heir,place,fed>>

\* A queued exclusive job keeps the worker free, but only from jobs behind it.
Reserves(e) == e \in Solo /\ state[e] = "queued" /\ (Ready(e) \/ Fault = "reserve")
Start(j) ==
    /\ state[j] = "queued"
    /\ \/ Ready(j) \/ Fault = "early"
       \/ Fault = "ended" /\ \A u \in Attempts(needs[j]) : state[u] \in Ended
    /\ Cardinality(Running) < 2 /\ Running \cap Solo = {}
    /\ j \in Solo => Running = {}
    /\ \A e \in Jobs : Reserves(e) => place[e] >= place[j]
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ fed' = [fed EXCEPT ![j] = Attempts(needs[j])]
    /\ UNCHANGED <<needs,heir,place>>
End(j) ==
    /\ state[j] = "running"
    /\ \E r \in {"ok","failed"} : state' = [state EXCEPT ![j] = r]
    /\ UNCHANGED <<needs,heir,place,fed>>

Init ==
    /\ state = [j \in Jobs |-> "new"]
    /\ needs = [j \in Jobs |-> {}] /\ fed = [j \in Jobs |-> {}]
    /\ heir = [j \in Jobs |-> 0] /\ place = [j \in Jobs |-> 0]
People ==
    \/ \E k \in Jobs, wants \in SUBSET Used :
        Submit(k,wants) \/ \E old \in Used : Resubmit(old,k,wants)
    \/ \E j \in Jobs : Cancel(j)
Worker == \E j \in Jobs : Start(j) \/ End(j)
Next == People \/ Worker
Spec == Init /\ [][Next]_vars
\* Ignore finished rows, which sort after open jobs in the old offset view.
\* Between two pages, every still-open job past the boundary must remain
\* reachable. Job IDs here are immutable submission numbers.
Open == {j \in Used : state[j] \notin Ended}
Through(k) == {j \in Open : j <= k}
Remaining(k) ==
    IF Fault = "offset"
    THEN {j \in Open' : Cardinality(Through(j)') > Cardinality(Through(k))}
    ELSE {j \in Open' : j > k}
NoSkip == [][\A k \in Open : Open \cap Open' \subseteq Through(k) \cup Remaining(k)]_vars

\* Workers keep going. People owe nothing.
Fair == Spec /\ \A j \in Jobs : WF_vars(Start(j)) /\ WF_vars(End(j))

\* A job starts only after everything it needs has succeeded, with the files
\* of exactly those jobs. This stays true for good.
Started(j) == state[j] \in {"running","ok","failed"}
Upstream == \A j \in Jobs : Started(j) => Ready(j) /\ fed[j] = Attempts(needs[j])
\* Of a job and all its replacements, only the latest can run or succeed.
Single == \A i,j \in Jobs :
    /\ heir[i] # 0 => state[i] \in {"failed","canceled","replaced"}
    /\ i # j /\ heir[i] = heir[j] => heir[i] = 0
NoLoop == \A j \in Jobs : j \notin Above(j)
Places == \A i,j \in Jobs : i # j /\ state[i] = "queued" /\ state[j] = "queued" => place[i] # place[j]
SameProject == \A j \in Used : heir[j] # 0 => Project(j) = Project(heir[j])
Safety == Upstream /\ Single /\ NoLoop /\ Places /\ SameProject

\* A resubmission changes nothing for any other job, and nothing changes a
\* job that has started. For those who wait, success is final.
Steady == [][\A j \in Jobs :
    /\ j \in Used => needs'[j] = needs[j] /\ place'[j] = place[j]
    /\ state[j] \in Ended => state'[j] = state[j]
    /\ state[j] = "running" => state'[j] \in {"running","ok","failed"}
    /\ heir[j] # 0 => heir'[j] = heir[j]
    /\ Done(j) => Done(j)']_vars
\* Replacing a queued job keeps its place.
Kept == [][\A j \in Jobs : state[j] = "queued" /\ state'[j] = "replaced" => place'[heir'[j]] = place[j]]_vars
\* Without people, a blocked job stays blocked. So `wait` can stop at once.
ByPeople == Used' # Used \/ \E j \in Jobs : state[j] = "queued" /\ state'[j] = "canceled"
Stuck == [][ByPeople \/ \A j \in Jobs : Fate(j) = "blocked" => Fate(j)' = "blocked"]_vars

Scheduled == \A j \in Jobs : (state[j] = "queued" /\ Ready(j)) ~> state[j] # "queued"
Returns == \A j \in Jobs : Fate(j) = "wait" ~> Fate(j) # "wait"

\* These rare histories must be possible.
NoRecovery == ~\E j,u \in Jobs : u \in needs[j] /\ state[u] = "failed" /\ state[j] = "ok"
NoFix == ~\E j,u \in Jobs : u \in needs[j] /\ state[u] = "replaced" /\ state[j] = "ok"
NoDistantBlock == ~\E j \in Jobs : Fate(j) = "blocked" /\ \A u \in Attempts(needs[j]) : state[u] = "queued"
============================================================================
