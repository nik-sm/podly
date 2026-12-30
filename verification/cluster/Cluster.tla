------------------------------ MODULE Cluster ------------------------------
\* When may a job start? A server accepts jobs and grants each to one worker.
\* Anything can fail at any time. An old server can even keep running next to
\* its replacement.
\* Servers and workers are data folders, not machines. The identity is in the
\* folder. A lost folder takes no further step, so losing one needs no rule
\* here. A new folder is a new server or worker.
EXTENDS Naturals, FiniteSets
CONSTANTS Jobs, Servers, Workers, Keys, Copies, Fault
VARIABLES
    origin,     \* original server in the client retry token
    home,       \* the worker and server that a key was made for
    rows,       \* the job list of each server, on its disk
    copies,     \* old copies of the job list. Every worker keeps one
    grants, said,   \* messages. They can arrive late, again or never
    key,        \* the key that a worker uses now, on its disk
    jobs,       \* the journal of a worker, on its disk
    permit,     \* in the memory of a worker: it may call the launcher once
    flight,     \* the launcher was called, but the job has not started yet
    proc,       \* the processes of a job
    starts      \* how often a job has started, counted by an observer
lists == <<origin,home,rows,copies>>
wire == <<grants,said>>
disk == <<key,jobs>>
machine == <<permit,flight,proc,starts>>
vars == <<lists,wire,disk,machine>>

\* How a job ended: "not started" if somebody can prove that, "ok" if it
\* succeeded, or "failed". After a crash, a failed job perhaps never ran.
NoRow == [known |-> FALSE, canceled |-> FALSE, key |-> 0, end |-> "none"]
Row(k,e) == [known |-> TRUE, canceled |-> FALSE, key |-> k, end |-> e]
NoEntry == [key |-> 0, end |-> "none"]
\* Knowledge is only added. What is known already stays.
Merge(a,b) ==
    [known |-> a.known \/ b.known, canceled |-> a.canceled \/ b.canceled,
     key |-> IF a.key # 0 THEN a.key ELSE b.key, end |-> IF a.end # "none" THEN a.end ELSE b.end]

Init ==
    /\ origin = [j \in Jobs |-> 0] /\ home = [k \in Keys |-> <<0,0>>]
    /\ rows = [s \in Servers |-> [j \in Jobs |-> NoRow]]
    /\ copies = [c \in Copies |-> [j \in Jobs |-> NoRow]]
    /\ grants = {} /\ said = {}
    /\ key = [x \in Workers |-> 0]
    /\ jobs = [x \in Workers |-> [j \in Jobs |-> NoEntry]]
    /\ permit = {} /\ flight = {} /\ starts = [j \in Jobs |-> 0]
    /\ proc = [x \in Workers |-> [j \in Jobs |-> "none"]]

\* The server. The client picks a random ID and records its destination. It
\* sends the same ID again if a reply is lost, also much later.
Owns(s,j) == origin[j] = s
Submit(s,j) ==
    /\ (origin[j] \in {0,s} \/ Fault = "retarget") /\ ~rows[s][j].known
    /\ origin' = [origin EXCEPT ![j] = s] /\ rows' = [rows EXCEPT ![s][j] = Row(0,"none")]
    /\ UNCHANGED <<home,copies,wire,disk,machine>>
\* Only the server that accepted a job knows that nobody can start it. For any
\* other server a cancellation is a wish that it passes on.
Cancel(s,j) ==
    LET r == rows[s][j]
        never == (Owns(s,j) \/ Fault = "cancelFinal") /\ r.key = 0
    IN /\ r.known /\ ~r.canceled /\ r.end = "none"
       /\ rows' = [rows EXCEPT ![s][j] = [r EXCEPT !.canceled = TRUE, !.end = IF never THEN "not started" ELSE @]]
       /\ UNCHANGED <<origin,home,copies,wire,disk,machine>>
MayGrant(s,j,k) ==
    LET r == rows[s][j] IN
    /\ r.known /\ ~r.canceled /\ r.end = "none" /\ home[k][2] = s
    /\ Owns(s,j) \/ Fault = "adopt"
    /\ r.key = 0 \/ Fault = "regrant"
Grant(s,j,k) ==
    /\ MayGrant(s,j,k) /\ rows' = [rows EXCEPT ![s][j].key = k]
    /\ UNCHANGED <<origin,home,copies,wire,disk,machine>>
Send(s,j,k) ==
    /\ \/ rows[s][j].key = k /\ rows[s][j].end = "none" /\ (Owns(s,j) \/ Fault = "adopt")
       \/ Fault = "sendFirst" /\ MayGrant(s,j,k)
    /\ grants' = grants \cup {<<j,k>>}
    /\ UNCHANGED <<lists,said,disk,machine>>
\* A worker copies the list of its server, and hands the copy to a new one. A
\* server knows its own jobs better than any copy. A copy does not say how a
\* job ended that some worker had. Only that worker can.
Copy(s,c) ==
    /\ copies' = [copies EXCEPT ![c] = [j \in Jobs |-> Merge(copies[c][j],rows[s][j])]]
    /\ UNCHANGED <<origin,home,rows,wire,disk,machine>>
Hearsay(s,j,r) ==
    IF Owns(s,j) THEN NoRow ELSE IF r.key # 0 THEN [r EXCEPT !.end = "none"] ELSE r
Read(s,c) ==
    /\ rows' = [rows EXCEPT ![s] = [j \in Jobs |-> Merge(rows[s][j],Hearsay(s,j,copies[c][j]))]]
    /\ UNCHANGED <<origin,home,copies,wire,disk,machine>>
Learn(s,m) ==
    LET new == Row(m[2],m[3]) IN
    /\ rows' = [rows EXCEPT ![s][m[1]] = IF Fault = "overwrite" THEN new ELSE Merge(@,new)]
    /\ UNCHANGED <<origin,home,copies,wire,disk,machine>>

\* The worker. It makes a new key each time it joins a server. Grants for its
\* former keys are void.
Join(x,s,k) ==
    /\ home[k] = <<0,0>> /\ home' = [home EXCEPT ![k] = <<x,s>>]
    /\ key' = [key EXCEPT ![x] = k]
    /\ UNCHANGED <<origin,rows,copies,wire,jobs,machine>>
New(x,j,k) == <<j,k>> \in grants /\ key[x] = k /\ jobs[x][j] = NoEntry
Write(x,j,k,e) == jobs' = [jobs EXCEPT ![x][j] = [key |-> k, end |-> e]]
Accept(x,j,k) ==
    /\ New(x,j,k) /\ permit' = permit \cup {<<x,j>>}
    /\ IF Fault = "startFirst" THEN UNCHANGED jobs ELSE Write(x,j,k,"none")
    /\ UNCHANGED <<lists,wire,key,flight,proc,starts>>
Refuse(x,j,k) == New(x,j,k) /\ Write(x,j,k,"not started") /\ UNCHANGED <<lists,wire,key,machine>>
\* Whoever holds the permission can destroy it, and so prove that nothing ran.
GiveUp(x,j) ==
    /\ <<x,j>> \in permit /\ permit' = permit \ {<<x,j>>} /\ Write(x,j,jobs[x][j].key,"not started")
    /\ UNCHANGED <<lists,wire,key,flight,proc,starts>>
Launch(x,j) ==
    /\ <<x,j>> \in permit /\ permit' = permit \ {<<x,j>>} /\ flight' = flight \cup {<<x,j>>}
    /\ UNCHANGED <<lists,wire,disk,proc,starts>>
\* For a job that it only finds in its journal. It must be the only worker on
\* this folder, no launcher may be left, and no process of the job.
Conclude(x,j) ==
    /\ jobs[x][j].key # 0 /\ jobs[x][j].end = "none" /\ <<x,j>> \notin permit
    \* An unreadable launch lock supplies no evidence. A failed observation
    \* leaves the state unchanged. Only the faulty observer can skip the lock.
    /\ ((<<x,j>> \notin flight \/ Fault = "unreadable") /\ proc[x][j] # "running") \/ Fault = "concludeEarly"
    /\ \/ Write(x,j,jobs[x][j].key,"failed")
       \/ proc[x][j] = "ok" /\ Write(x,j,jobs[x][j].key,"ok")
       \/ Fault = "guess" /\ Write(x,j,jobs[x][j].key,"not started")
    /\ UNCHANGED <<lists,wire,key,machine>>
Tell(x,j) ==
    /\ jobs[x][j].key # 0 /\ said' = said \cup {<<j,jobs[x][j].key,jobs[x][j].end>>}
    /\ UNCHANGED <<lists,grants,disk,machine>>

\* The machine. The launcher and the job are separate processes. They keep
\* running if the worker crashes, but not after a reboot.
Start(x,j) ==
    /\ <<x,j>> \in flight /\ flight' = flight \ {<<x,j>>}
    /\ proc' = [proc EXCEPT ![x][j] = "running"] /\ starts' = [starts EXCEPT ![j] = @+1]
    /\ UNCHANGED <<lists,wire,disk,permit>>
Fizzle(x,j) ==
    /\ <<x,j>> \in flight /\ flight' = flight \ {<<x,j>>}
    /\ UNCHANGED <<lists,wire,disk,permit,proc,starts>>
Exit(x,j) ==
    /\ proc[x][j] = "running" /\ \E e \in {"ok","failed"} : proc' = [proc EXCEPT ![x][j] = e]
    /\ UNCHANGED <<lists,wire,disk,permit,flight,starts>>
Others(P,x) == {p \in P : p[1] # x}
Crash(x) == permit' = Others(permit,x) /\ UNCHANGED <<lists,wire,disk,flight,proc,starts>>
Reboot(x) ==
    /\ permit' = Others(permit,x) /\ flight' = Others(flight,x)
    /\ proc' = [proc EXCEPT ![x] = [j \in Jobs |-> IF @[j] = "running" THEN "failed" ELSE @[j]]]
    /\ UNCHANGED <<lists,wire,disk,starts>>

\* Only with a fault. The last two are not rules but assumptions about disks.
Broken(x,j) ==
    \/ /\ Fault = "relaunch" /\ jobs[x][j].key # 0 /\ jobs[x][j].end = "none" /\ proc[x][j] = "none"
       /\ permit' = permit \cup {<<x,j>>} /\ UNCHANGED <<lists,wire,disk,flight,proc,starts>>
    \/ /\ Fault = "oldServer" /\ origin[j] # 0
       /\ \E c \in Copies : rows' = [rows EXCEPT ![origin[j]][j] = copies[c][j]]
       /\ UNCHANGED <<origin,home,copies,wire,disk,machine>>
    \/ /\ Fault = "oldWorker" /\ jobs' = [jobs EXCEPT ![x][j] = NoEntry] /\ permit' = permit \ {<<x,j>>}
       /\ UNCHANGED <<lists,wire,key,flight,proc,starts>>

\* Unused IDs and keys are interchangeable, so take them in order.
Next ==
    \/ \E s \in Servers :
        \/ \E j \in Jobs : Submit(s,j) /\ \A i \in Jobs : i < j => origin[i] # 0
        \/ \E j \in Jobs : Cancel(s,j) \/ \E k \in Keys : Grant(s,j,k) \/ Send(s,j,k)
        \/ \E c \in Copies : Copy(s,c) \/ Read(s,c)
        \/ (\E m \in said : Learn(s,m))
    \/ \E x \in Workers :
        \/ \E s \in Servers, k \in Keys : Join(x,s,k) /\ \A l \in Keys : l < k => home[l] # <<0,0>>
        \/ Crash(x) \/ Reboot(x)
        \/ \E j \in Jobs :
            \/ GiveUp(x,j) \/ Launch(x,j) \/ Conclude(x,j) \/ Tell(x,j)
            \/ Start(x,j) \/ Fizzle(x,j) \/ Exit(x,j) \/ Broken(x,j)
            \/ \E k \in Keys : Accept(x,j,k) \/ Refuse(x,j,k)
Spec == Init /\ [][Next]_vars

\* A job starts at most once, on all workers together.
Once == \A j \in Jobs : starts[j] <= 1
Shown == {<<s,j>> \in Servers \X Jobs : rows[s][j].end # "none"}
Ends(p) == rows[p[1]][p[2]].end
\* Once a server shows an end, nothing of the job runs and nothing can start.
Over == \A p \in Shown, x \in Workers : <<x,p[2]>> \notin permit \cup flight /\ proc[x][p[2]] # "running"
\* "Not started" and "ok" are true.
Never == \A p \in Shown : Ends(p) = "not started" => starts[p[2]] = 0
Honest == \A p \in Shown : Ends(p) = "ok" => \E x \in Workers : proc[x][p[2]] = "ok"
\* Two servers never show different ends, and none takes an end back.
Agree == \A p,q \in Shown : p[2] = q[2] => Ends(p) = Ends(q)
\* A job of an old server is lost if no worker has it. Once every worker has
\* joined the new server, it is certain that such a job has not started.
At(x,s) == key[x] # 0 /\ home[key[x]][2] = s
Lost(s,j) == rows[s][j].known /\ ~Owns(s,j) /\ \A x \in Workers : At(x,s) => jobs[x][j] = NoEntry
Certain == \A s \in Servers, j \in Jobs : Lost(s,j) /\ (\A x \in Workers : At(x,s)) => starts[j] = 0
Final == [][\A p \in Shown : rows'[p[1]][p[2]].end = Ends(p)]_vars

\* These rare histories must be possible.
Former(x) == {k \in Keys : home[k][1] = x /\ k # key[x]}
Foreign(s,j) == rows[s][j].known /\ ~Owns(s,j)
Unknown(s,j) == Foreign(s,j) /\ rows[s][j].key = 0 /\ rows[s][j].end = "none"
NoSurvivor == ~\E s \in Servers, j \in Jobs, c \in Copies :
    Foreign(s,j) /\ rows[s][j].end = "ok" /\ copies[c][j] = Row(0,"none")
NoLateStart == ~\E s \in Servers, j \in Jobs : Unknown(s,j) /\ starts[j] = 1
NoLostJob == ~\E s \in Servers, j \in Jobs : Lost(s,j) /\ (\A x \in Workers : At(x,s))
\* Before every worker has joined, it is not certain at all.
NoSurprise == ~\E s \in Servers, j \in Jobs : Lost(s,j) /\ (\E x \in Workers : At(x,s)) /\ starts[j] = 1
NoDoubt == ~\E p \in Shown : Ends(p) = "failed" /\ starts[p[2]] = 0
NoLostProof == ~\E p \in Shown, x \in Workers : Ends(p) = "failed" /\ proc[x][p[2]] = "ok"
NoLateGrant == ~\E m \in grants, x \in Workers : m[2] \in Former(x) /\ jobs[x][m[1]] = NoEntry
NoSecondMove == ~\E p \in Shown, x \in Workers : Foreign(p[1],p[2]) /\ Ends(p) = "ok" /\ Cardinality(Former(x)) = 2
============================================================================
