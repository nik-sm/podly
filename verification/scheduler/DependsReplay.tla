--------------------------- MODULE DependsReplay ---------------------------
\* Print the schedule after each request, also after refused ones. The Rust
\* tests must reproduce every line. Use Count = 9 and no exclusive jobs.
EXTENDS Depends, Sequences, TLC
VARIABLES i, taken
Op(kind,job,old,wants) == [kind |-> kind, job |-> job, old |-> old, wants |-> wants]
Do(kind,job) == Op(kind,job,0,{})
Script == <<
    Op("submit",1,0,{}), Op("submit",2,0,{1}), Op("submit",3,0,{2}), Op("submit",4,0,{}),
    \* 2 has to wait. 1 fails, which blocks 2 and 3.
    Do("start",2), Do("start",1), Op("resubmit",5,1,{}), Do("failed",1), Do("start",2),
    \* It cannot wait for itself. A replacement helps, but only once it succeeds.
    Op("resubmit",5,1,{1}), Op("resubmit",5,1,{3}), Op("resubmit",5,1,{}), Op("resubmit",6,1,{}),
    Do("start",2), Do("cancel",5), Do("start",2),
    \* The second replacement replaces the first. 4 is replaced in its place.
    Op("resubmit",6,5,{}), Op("resubmit",7,4,{1}), Do("start",4), Do("start",6), Do("start",7), Do("ok",6),
    Op("resubmit",8,6,{}), Do("start",7), Do("start",2), Do("start",3), Do("ok",7), Do("failed",2),
    \* 3 was never touched and runs after the replacement of 2.
    Op("resubmit",8,2,{1,7}), Do("start",3), Do("start",8), Do("ok",8), Do("start",3), Do("ok",3),
    Op("submit",9,0,{4,3}), Do("start",9), Do("ok",9)>>
Act(o) ==
    CASE o.kind = "submit" -> Submit(o.job,o.wants)
      [] o.kind = "resubmit" -> Resubmit(o.old,o.job,o.wants)
      [] o.kind = "cancel" -> Cancel(o.job)
      [] o.kind = "start" -> Start(o.job)
      [] OTHER -> End(o.job) /\ state'[o.job] = o.kind
RECURSIVE Row(_)
Row(j) == IF j > Count THEN <<>> ELSE <<state[j],Fate(j),heir[j],place[j]>> \o Row(j+1)
Record == IF i = 0 THEN TRUE ELSE
    PrintT(<<Script[i].kind,Script[i].job,Script[i].old,taken>> \o Row(1))
Replay == Init /\ i = 0 /\ taken = 0 /\ [][
    /\ i < Len(Script) /\ i' = i+1
    /\ IF ENABLED Act(Script[i+1])
       THEN Act(Script[i+1]) /\ taken' = 1
       ELSE UNCHANGED vars /\ taken' = 0]_<<vars,i,taken>>
============================================================================
