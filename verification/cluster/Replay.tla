--------------------------- MODULE Replay ---------------------------
\* Each successful worker report can carry a page. Model both queues
\* continuously occupied, with any number of lost replies between pages.
\* A running job or a pending delivery belongs in the live queue.
EXTENDS Naturals
CONSTANT Fault
VARIABLES turn, liveWait, historyWait
vars == <<turn, liveWait, historyWait>>
Init == /\ turn \in {"live","history"} /\ liveWait = 0 /\ historyWait = 0
Page ==
    IF Fault = "liveFirst" \/ (turn = "live" /\ Fault # "historyFirst")
    THEN /\ turn' = "history" /\ liveWait' = 0 /\ historyWait' = historyWait + 1
    ELSE /\ turn' = "live" /\ historyWait' = 0 /\ liveWait' = liveWait + 1
Spec == Init /\ [][Page]_vars
Timely == liveWait <= 1 /\ historyWait <= 1
=====================================================================
