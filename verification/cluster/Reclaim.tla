--------------------------- MODULE Reclaim ------------------------------
\* Cleanup drops a job's manifest in SQLite. Its shared file is also an
\* input of a live job. A layer belongs to a published image, which a
\* second job can use. A submission first checks that the server has the
\* image and commits the job later.
\* A worker left "partial" before a project finished uploading "shared"
\* with the same digest through a separate file.
CONSTANT Fault
VARIABLES cleaned, deleted, disk, phase, uploading, named, image, user
images == <<named,image,user>>
files == <<cleaned,deleted,disk,phase,uploading>>
vars == <<files,images>>
Files == {"manifest","unique","shared","layer"}
Logs == {"stdout","stderr"}
Init ==
    /\ cleaned = FALSE /\ deleted = FALSE /\ uploading = FALSE
    /\ disk = Files \cup Logs \cup {"partial"} /\ phase = "idle"
    /\ named = TRUE /\ image = "published" /\ user = "none"
\* Another image takes over the name. Jobs can still ask for this one by ID.
Rename ==
    /\ named /\ named' = FALSE /\ UNCHANGED <<files,image,user>>
Check ==
    /\ user = "none" /\ image = "published"
    /\ user' = "checked" /\ UNCHANGED <<files,named,image>>
Commit ==
    /\ user = "checked" /\ user' = "queued" /\ UNCHANGED <<files,named,image>>
Finish ==
    /\ user = "queued" /\ user' = "over" /\ UNCHANGED <<files,named,image>>
\* Cleanup waits for submissions and publications that it could undo.
CleanImage ==
    /\ image = "published" /\ phase = "idle"
    /\ ~named \/ Fault = "name"
    /\ user # "queued" \/ Fault = "used"
    /\ user # "checked" \/ Fault = "submit"
    /\ image' = "gone" /\ phase' = "cleaning"
    /\ UNCHANGED <<cleaned,deleted,disk,uploading,named,user>>
Clean ==
    /\ phase = "idle" /\ ~cleaned
    /\ cleaned' = TRUE /\ deleted' \in BOOLEAN
    /\ phase' = "cleaning"
    /\ UNCHANGED <<disk,uploading,images>>
DeleteLogs ==
    /\ phase = "idle" /\ cleaned /\ ~deleted
    /\ deleted' = TRUE /\ phase' = "cleaning"
    /\ UNCHANGED <<disk,cleaned,uploading,images>>
EarlyUnlink ==
    /\ Fault = "logs" /\ ~deleted
    /\ disk' = disk \ {"stdout"}
    /\ UNCHANGED <<phase,cleaned,deleted,uploading,images>>
Upload ==
    /\ phase # "restart" \/ Fault = "race"
    /\ disk' = disk \cup {"upload"} /\ uploading' = TRUE
    /\ UNCHANGED <<phase,cleaned,deleted,images>>
\* Any number of crashes can interrupt deletion. No upload spans a
\* restart. The sender must check what remains before committing.
Restart ==
    /\ phase' = "restart" /\ uploading' = FALSE
    /\ user' = IF user = "checked" THEN "none" ELSE user
    /\ UNCHANGED <<cleaned,deleted,disk,named,image>>
Needed ==
    (IF ~cleaned THEN Files \ {"layer"} ELSE {})
    \cup (IF Fault = "shared" THEN {} ELSE {"shared"})
    \cup (IF Fault = "duplicate" THEN {"partial"} ELSE {})
    \cup (IF image = "gone" \/ Fault = "image" THEN {} ELSE {"layer"})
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
    /\ UNCHANGED <<cleaned,deleted,uploading,images>>
Spec == Init /\ [][Rename \/ Check \/ Commit \/ Finish \/ CleanImage \/ Clean \/ DeleteLogs \/ EarlyUnlink \/ Upload \/ Restart \/ Sweep]_vars
NoDuplicate == [][(phase = "restart" /\ phase' = "idle") => "partial" \notin disk']_vars
Safe ==
    /\ "shared" \in disk
    /\ (image = "published" => "layer" \in disk)
    /\ (named \/ user = "queued" => image = "published")
    /\ (phase = "idle" /\ image = "gone" => "layer" \notin disk)
    /\ (~cleaned => Files \ {"layer"} \subseteq disk)
    /\ (~deleted => Logs \subseteq disk)
    /\ (uploading => "upload" \in disk)
    /\ (phase = "idle" /\ cleaned => disk \cap {"manifest","unique"} = {})
    /\ (phase = "idle" /\ deleted => disk \cap Logs = {})
=========================================================================
