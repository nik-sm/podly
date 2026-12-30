--------------------------- MODULE Delivery ------------------------------
\* A command has exited. Logs can still be in transit. The worker owns
\* the result until the server commits the manifest and acknowledges it.
CONSTANT Fault
VARIABLES logs, directory, packed, stored, worker, cleaned, eof, orphan, owner
vars == <<logs,directory,packed,stored,worker,cleaned,eof,orphan,owner>>
Init ==
    /\ logs = FALSE /\ directory \in {"empty","unreadable","file"}
    /\ packed = "none" /\ stored = "none" /\ worker = TRUE
    /\ cleaned = "no" /\ eof = FALSE /\ orphan = FALSE /\ owner = "online"
Membership ==
    /\ owner' \in CASE owner = "online" -> {"offline"}
                   [] owner = "offline" -> {"online","removed"}
                   [] OTHER -> {"online"}
    /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,eof,orphan>>
FinishLogs ==
    /\ owner = "online" /\ worker
    /\ cleaned = "no" \/ Fault = "append"
    /\ logs' = TRUE /\ UNCHANGED <<directory,packed,stored,worker,cleaned,eof,orphan,owner>>
RestoreAccess ==
    /\ directory = "unreadable" /\ directory' = "file"
    /\ UNCHANGED <<logs,packed,stored,worker,cleaned,eof,orphan,owner>>
Pack ==
    /\ (logs \/ cleaned # "no") /\ packed = "none" /\ worker
    /\ directory # "unreadable" \/ Fault = "empty"
    /\ packed' = IF directory = "file" THEN "file" ELSE "empty"
    /\ UNCHANGED <<logs,directory,stored,worker,cleaned,eof,orphan,owner>>
Deliver ==
    /\ owner = "online" /\ packed # "none" /\ worker /\ stored = "none"
    /\ stored' = IF cleaned # "no" THEN "none" ELSE packed
    /\ orphan' = (orphan \/ (cleaned # "no" /\ Fault = "redeliver"))
    /\ UNCHANGED <<logs,directory,packed,worker,cleaned,eof,owner>>
Acknowledge ==
    /\ owner = "online" /\ (stored # "none" \/ cleaned # "no")
    /\ worker' = FALSE /\ UNCHANGED <<logs,directory,packed,stored,cleaned,eof,orphan,owner>>
Clean ==
    /\ cleaned = "no"
    /\ stored # "none" \/ owner = "removed" \/ Fault = "early"
    /\ cleaned' = IF stored # "none" THEN "delivered" ELSE IF owner # "removed" THEN "unsafe"
                  ELSE IF logs THEN "frozen" ELSE "partial"
    /\ stored' = "none"
    /\ UNCHANGED <<logs,directory,packed,worker,eof,orphan,owner>>
Follow ==
    /\ stored # "none" \/ cleaned = "delivered"
       \/ (owner = "removed" /\ Fault = "prefix") \/ (cleaned # "no" /\ Fault = "deleted")
    /\ eof' = TRUE /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,orphan,owner>>
Retry ==
    /\ cleaned # "no" /\ orphan' = (orphan \/ Fault = "retry")
    /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,eof,owner>>
Spec == Init /\ [][Membership \/ FinishLogs \/ RestoreAccess \/ Pack \/ Deliver \/ Acknowledge \/ Clean \/ Follow \/ Retry]_vars
Safe == /\ (eof => logs) /\ ~orphan /\ cleaned # "unsafe"
        /\ (cleaned = "partial" => ~logs)
        /\ (stored = "empty" => directory = "empty")
        /\ (~worker /\ cleaned = "no" => stored = directory)
=========================================================================
