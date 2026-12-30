--------------------------- MODULE Delivery ------------------------------
\* A command has exited. Logs can still be in transit. The worker owns
\* the result until the server commits the manifest and acknowledges it.
CONSTANT Fault
VARIABLES logs, directory, packed, stored, worker, cleaned, eof, orphan
vars == <<logs,directory,packed,stored,worker,cleaned,eof,orphan>>
Init ==
    /\ logs = FALSE /\ directory \in {"empty","unreadable","file"}
    /\ packed = "none" /\ stored = "none" /\ worker = TRUE
    /\ cleaned = FALSE /\ eof = FALSE /\ orphan = FALSE
FinishLogs ==
    /\ logs' = TRUE /\ UNCHANGED <<directory,packed,stored,worker,cleaned,eof,orphan>>
RestoreAccess ==
    /\ directory = "unreadable" /\ directory' = "file"
    /\ UNCHANGED <<logs,packed,stored,worker,cleaned,eof,orphan>>
Pack ==
    /\ logs /\ packed = "none" /\ worker
    /\ directory # "unreadable" \/ Fault = "empty"
    /\ packed' = IF directory = "file" THEN "file" ELSE "empty"
    /\ UNCHANGED <<logs,directory,stored,worker,cleaned,eof,orphan>>
Deliver ==
    /\ packed # "none" /\ worker /\ stored = "none"
    /\ stored' = IF cleaned THEN "none" ELSE packed
    /\ orphan' = (orphan \/ (cleaned /\ Fault = "redeliver"))
    /\ UNCHANGED <<logs,directory,packed,worker,cleaned,eof>>
Acknowledge ==
    /\ stored # "none" \/ cleaned
    /\ worker' = FALSE /\ UNCHANGED <<logs,directory,packed,stored,cleaned,eof,orphan>>
Clean ==
    /\ stored # "none" \/ Fault = "early"
    /\ cleaned' = TRUE /\ stored' = "none"
    /\ UNCHANGED <<logs,directory,packed,worker,eof,orphan>>
Follow ==
    /\ stored # "none" \/ cleaned
    /\ eof' = TRUE /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,orphan>>
Retry ==
    /\ cleaned /\ orphan' = (orphan \/ Fault = "retry")
    /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,eof>>
Spec == Init /\ [][FinishLogs \/ RestoreAccess \/ Pack \/ Deliver \/ Acknowledge \/ Clean \/ Follow \/ Retry]_vars
Safe == /\ (eof => logs) /\ ~orphan
        /\ (stored = "empty" => directory = "empty")
        /\ (~worker /\ ~cleaned => stored = directory)
=========================================================================
