--------------------------- MODULE Reclaim ------------------------------
\* Cleanup drops a job's manifest in SQLite. Its shared file is also an
\* input of a live job. Its layer belongs to a published image.
\* A worker left "partial" before a project finished uploading "shared"
\* with the same digest through a separate file.
CONSTANT Fault
VARIABLES cleaned, deleted, disk, phase, uploading
vars == <<cleaned,deleted,disk,phase,uploading>>
Files == {"manifest","unique","shared","layer"}
Logs == {"stdout","stderr"}
Init ==
    /\ cleaned = FALSE /\ deleted = FALSE /\ uploading = FALSE
    /\ disk = Files \cup Logs \cup {"partial"} /\ phase = "idle"
Clean ==
    /\ phase = "idle" /\ ~cleaned
    /\ cleaned' = TRUE /\ deleted' \in BOOLEAN
    /\ phase' = "cleaning"
    /\ UNCHANGED <<disk,uploading>>
DeleteLogs ==
    /\ phase = "idle" /\ cleaned /\ ~deleted
    /\ deleted' = TRUE /\ phase' = "cleaning"
    /\ UNCHANGED <<disk,cleaned,uploading>>
EarlyUnlink ==
    /\ Fault = "logs" /\ ~deleted
    /\ disk' = disk \ {"stdout"}
    /\ UNCHANGED <<phase,cleaned,deleted,uploading>>
Upload ==
    /\ phase # "restart" \/ Fault = "race"
    /\ disk' = disk \cup {"upload"} /\ uploading' = TRUE
    /\ UNCHANGED <<phase,cleaned,deleted>>
\* Any number of crashes can interrupt deletion. No upload spans a
\* restart. The sender must check what remains before committing.
Restart ==
    /\ phase' = "restart" /\ uploading' = FALSE
    /\ UNCHANGED <<cleaned,deleted,disk>>
Needed ==
    (IF ~cleaned THEN Files ELSE {})
    \cup (IF Fault = "shared" THEN {} ELSE {"shared"})
    \cup (IF Fault = "duplicate" THEN {"partial"} ELSE {})
    \cup (IF Fault = "image" THEN {} ELSE {"layer"})
    \cup (IF deleted THEN {} ELSE Logs)
    \cup (IF phase = "restart" THEN {} ELSE {"upload","partial"})
Candidates ==
    IF phase = "restart" /\ (Fault = "forget" \/ (Fault = "manifest" /\ "manifest" \notin disk))
    THEN {} ELSE disk \ Needed
Sweep ==
    /\ phase # "idle"
    /\ IF Candidates = {}
       THEN /\ phase' = "idle" /\ UNCHANGED disk
       ELSE /\ \E file \in Candidates : disk' = disk \ {file}
            /\ UNCHANGED phase
    /\ UNCHANGED <<cleaned,deleted,uploading>>
Spec == Init /\ [][Clean \/ DeleteLogs \/ EarlyUnlink \/ Upload \/ Restart \/ Sweep]_vars
NoDuplicate == [][(phase = "restart" /\ phase' = "idle") => "partial" \notin disk']_vars
Safe ==
    /\ {"shared","layer"} \subseteq disk
    /\ (~cleaned => Files \subseteq disk)
    /\ (~deleted => Logs \subseteq disk)
    /\ (uploading => "upload" \in disk)
    /\ (phase = "idle" /\ cleaned => disk \cap {"manifest","unique"} = {})
    /\ (phase = "idle" /\ deleted => disk \cap Logs = {})
=========================================================================
