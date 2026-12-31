---------------------------- MODULE Placement ----------------------------
\* One worker offers four units of each resource and GPUs 2 and 5.
\* The worker has previously granted jobs, possibly from a former server.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES held, gpu, waiting, aged, bypass
vars == <<held,gpu,waiting,aged,bypass>>
Jobs == 1..8
Solo == {5}
Devices == {2,5}
\* Builds 2 and 6 share one incremental workspace.
WorkspaceFree(H,j) == j \notin {2,6} \/ H \cap {2,6} = {}
Cost(H,r) == Cardinality(H) + Cardinality(H \cap
    CASE r = 1 -> {6} [] r = 2 -> {7} [] OTHER -> {4})
Budget(H,r) == Cost(H,r) <= 4
GPUs(H) == Cardinality(H \cap (1..3)) + Cardinality(H \cap {2})
Fits(H,j) ==
    /\ j # 8
    /\ H \cap Solo = {} /\ (j \in Solo => H = {})
    /\ \A r \in 1..3 : Budget(H \cup {j},r)
    /\ j \in 1..3 => GPUs(H \cup {j}) <= Cardinality(Devices)
Init ==
    /\ held = {} /\ gpu = [j \in Jobs |-> {}]
    /\ waiting = Jobs /\ aged = {} /\ bypass = FALSE
Age(j) ==
    /\ j \in waiting /\ aged' = aged \cup {j}
    /\ UNCHANGED <<held,gpu,waiting,bypass>>
\* Only the first eligible aged job can reserve this worker. Count its
\* request alongside the running jobs when checking later grants.
Reserve(j) ==
    LET prior == {x \in waiting \cap aged : x < j /\ Fits({},x) /\ WorkspaceFree(held,x)}
    IN {x \in prior : \A y \in prior : x <= y}
CanStart(j) ==
    LET demand == held \cup Reserve(j)
    IN /\ WorkspaceFree(IF Fault = "workspace" THEN held ELSE demand,j)
       /\ CASE Fault = "forget" -> Fits({},j)
            [] Fault = "bypass" -> Fits(held,j)
            [] Fault = "drain" -> Reserve(j) = {} /\ Fits(held,j)
            [] OTHER -> Fits(demand,j)
Grant(j) ==
    LET used == UNION {gpu[x] : x \in held}
        devices == IF Fault \in {"gpu","forget"} THEN Devices ELSE Devices \ used
    IN /\ j \in waiting /\ CanStart(j)
       /\ \A x \in waiting : x < j => ~CanStart(x)
       \* Whichever running jobs finish first, j must never take away
       \* the protected job's opportunity to start.
       /\ bypass' = (\E x \in Reserve(j) :
                        \/ ~WorkspaceFree({j},x)
                        \/ \E H \in SUBSET held : Fits(H,x) /\ ~Fits(H \cup {j},x))
       /\ held' = held \cup {j}
       /\ gpu' = [gpu EXCEPT ![j] = CASE j = 2 -> Devices
           [] j \in {1,3} -> {CHOOSE d \in devices : \A e \in devices : d <= e}
           [] OTHER -> {}]
       /\ waiting' = waiting \ {j}
       /\ aged' = aged \ {j}
End(j) ==
    /\ j \in held /\ held' = held \ {j}
    /\ UNCHANGED <<gpu,waiting,aged,bypass>>
Next == \E j \in Jobs : Age(j) \/ Grant(j) \/ End(j)
Spec == Init /\ [][Next]_vars
Capacity == (\A r \in 1..3 : Budget(held,r)) /\ (held \cap Solo # {} => held = Solo)
Distinct == \A i,j \in held : i # j => gpu[i] \cap gpu[j] = {}
Protected == ~bypass
\* Job 2 needs both GPUs. Even with job 3 also waiting, CPU job 4 fits.
CanBackfill == held = {1} /\ 2 \in aged /\ {2,3,4} \subseteq waiting => ENABLED Grant(4)
==========================================================================
