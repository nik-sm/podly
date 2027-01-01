--------------------------- MODULE Delivery ------------------------------
\* A command has exited. Logs can still be in transit. The worker owns
\* the result until the server commits the manifest and acknowledges it.
CONSTANT Fault
VARIABLES entry, local, logs, directory, packed, stored, worker, cleaned, eof, orphan, owner, poll
delivery == <<logs,directory,packed,stored,worker,cleaned,eof,orphan,owner>>
vars == <<entry, local, delivery, poll>>
Init ==
    /\ poll = "look"
    /\ entry = "absent"
    /\ local = "dirty" /\ logs = FALSE /\ directory \in {"empty","unreadable","file","invalid"}
    /\ packed = "none" /\ stored = "none" /\ worker = TRUE
    /\ cleaned = "no" /\ eof = FALSE /\ orphan = FALSE /\ owner = "online"
\* The helper must sync both streams, all regular files and directory entries
\* before leaving proof of success. Only committed bytes survive a power cut.
Sync == local = "dirty" /\ local' = "synced" /\ UNCHANGED <<entry, delivery>>
Finish ==
    /\ local = "synced" \/ (local = "dirty" /\ Fault = "unsynced")
    /\ local' = IF local = "synced" THEN "finished" ELSE "unsafe"
    /\ UNCHANGED <<entry, delivery>>
PowerCut ==
    /\ local \in {"finished","unsafe"} /\ worker /\ packed = "none"
    /\ local' = IF local = "unsafe" THEN "lost" ELSE local
    /\ UNCHANGED <<entry, delivery>>
\* Even if someone deletes a required file or a stream after success,
\* recovery must report the loss and never change the job's exit.
Damage ==
    /\ local = "finished" /\ directory = "file" /\ ~logs /\ packed = "none" /\ worker
    /\ local' \in {"missingFile","missingLog"} /\ UNCHANGED <<entry, delivery>>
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
    /\ packed' = CASE local = "missingLog" /\ Fault # "log" -> "incomplete"
                      [] local = "missingFile" -> IF Fault = "required" THEN "empty" ELSE "incomplete"
                      [] directory = "invalid" /\ Fault # "root" -> "incomplete"
                      [] directory = "file" -> "file"
                      [] OTHER -> "empty"
    /\ UNCHANGED <<logs,directory,stored,worker,cleaned,eof,orphan,owner>>
\* Track any one directory entry needed by the result, including its
\* manifest. Any uploader can rename the synced bytes into place. A failed
\* or unfinished batch can leave the name visible to another delivery.
Storage ==
    /\ \/ entry = "absent" /\ entry' = "visible"
       \/ entry = "visible" /\ entry' = "durable"  \* Directory sync
       \/ entry = "visible" /\ entry' = "absent"   \* Server power cut
    /\ UNCHANGED <<local, delivery>>
Deliver ==
    /\ owner = "online" /\ packed # "none" /\ worker /\ stored = "none"
    /\ cleaned # "no" \/ entry = "durable" \/ (entry = "visible" /\ Fault = "dedup")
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
    /\ local # "missingLog" \/ Fault = "log"
    /\ eof' = TRUE /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,orphan,owner>>
Retry ==
    /\ cleaned # "no" /\ orphan' = (orphan \/ Fault = "retry")
    /\ UNCHANGED <<logs,directory,packed,stored,worker,cleaned,eof,owner>>
Transfer ==
    /\ local \in {"finished","unsafe","missingFile","missingLog"}
    /\ Membership \/ FinishLogs \/ RestoreAccess \/ Pack \/ Deliver \/ Acknowledge \/ Clean \/ Follow \/ Retry
    /\ UNCHANGED <<entry, local>>
\* wait --any first looks up each job, then asks for the first eligible
\* completion. A removed worker can return between those two reads.
\* Cleanup keeps a final delivery report, including for an interrupted upload.
Eligible == stored # "none" \/ cleaned # "no" \/ owner = "removed"
WaitAny ==
    /\ UNCHANGED <<entry,local,delivery>>
    /\ \/ poll = "look" /\ Eligible /\ poll' = "select"
       \/ poll = "select" /\ poll' = IF Eligible THEN "done"
                                     ELSE IF Fault = "rejoin" THEN "error" ELSE "look"
CanWait == poll # "error"
Next == WaitAny \/ ((Sync \/ Finish \/ PowerCut \/ Damage \/ Storage \/ Transfer) /\ UNCHANGED poll)
Spec == Init /\ [][Next]_vars
Safe == /\ local # "lost"
        /\ (eof => logs /\ local # "missingLog") /\ ~orphan /\ cleaned # "unsafe"
        /\ (local \in {"missingFile","missingLog"} => stored \in {"none","incomplete"})
        /\ (cleaned = "partial" => ~logs)
        /\ (stored = "empty" => directory = "empty")
        /\ (~worker /\ cleaned = "no" => stored \in {directory,"incomplete"} /\ entry # "absent")
=========================================================================
