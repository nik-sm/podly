---------------------------- MODULE Placement ----------------------------
\* One worker offers three units of each resource and GPUs 2 and 5.
\* The worker has previously granted jobs, possibly from a former server.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES held, gpu, waiting, aged, bypass
vars == <<held,gpu,waiting,aged,bypass>>
Jobs == 1..8
Solo == {5}
Devices == {2,5}
Cost(H,r) == Cardinality(H) + Cardinality(H \cap
    CASE r = 1 -> {6} [] r = 2 -> {7} [] OTHER -> {4})
Budget(H,r) == Cost(H,r) <= 3
Fits(H,j) ==
    /\ j # 8
    /\ H \cap Solo = {} /\ (j \in Solo => H = {})
    /\ \A r \in 1..3 : Budget(H \cup {j},r)
    /\ j \in 1..3 => Cardinality(H \cap (1..3)) < 2
Init ==
    /\ held = {} /\ gpu = [j \in Jobs |-> {}]
    /\ waiting = Jobs /\ aged = {} /\ bypass = FALSE
Age(j) ==
    /\ j \in waiting /\ aged' = aged \cup {j}
    /\ UNCHANGED <<held,gpu,waiting,bypass>>
Grant(j) ==
    LET used == UNION {gpu[x] : x \in held}
        devices == IF Fault \in {"gpu","forget"} THEN Devices ELSE Devices \ used
        demand == IF Fault = "forget" THEN {} ELSE held
        earlier == {x \in waiting : x < j /\ Fits({},x)}
    IN /\ j \in waiting /\ Fits(demand,j)
       /\ \A x \in earlier : ~Fits(held,x)
       /\ earlier \cap aged = {} \/ Fault = "bypass"
       /\ bypass' = (earlier \cap aged # {})
       /\ held' = held \cup {j}
       /\ gpu' = [gpu EXCEPT ![j] = IF j \in 1..3 THEN
           {CHOOSE d \in devices : \A e \in devices : d <= e} ELSE {}]
       /\ waiting' = waiting \ {j}
       /\ UNCHANGED aged
End(j) ==
    /\ j \in held /\ held' = held \ {j}
    /\ UNCHANGED <<gpu,waiting,aged,bypass>>
Next == \E j \in Jobs : Age(j) \/ Grant(j) \/ End(j)
Spec == Init /\ [][Next]_vars
Capacity == (\A r \in 1..3 : Budget(held,r)) /\ (held \cap Solo # {} => held = Solo)
Distinct == \A i,j \in held : i # j => gpu[i] \cap gpu[j] = {}
Protected == ~bypass
==========================================================================
