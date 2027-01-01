# Cluster design

See [Run jobs](jobs.md) for examples and [Operate a cluster](cluster-operations.md) for setup and recovery.

## Machines and trust

One trusted operator runs a server for several projects. Workers request work from the server. Workers never connect to one another. The server stores jobs in a local SQLite database and stores file contents separately. Each worker keeps a local SQLite journal.

Workers use TLS 1.3 on one server port. A client pins the server public key before sending a worker credential. Piped invitations include the key digest, addresses and a random admission secret.

For manual pairing the operator supplies the server address and a ten-character code. A separate TLS connection uses SPAKE2 with the TLS exporter and mutual key confirmation. The server releases the admission secret only after verifying the worker proof. The worker verifies the server proof before pinning its key and connecting for normal registration. The server keeps one code in memory for ten minutes and reserves one of eight attempts before responding. Only a confirmed exchange returns the attempt. Each joining machine receives a separate credential.

| Caller | Access |
|---|---|
| Server operator | All jobs, images and cluster administration |
| Joined machine | Inspect all jobs, logs and results. Run assigned jobs under local resource settings |
| Agent sandbox on the server | Inspect worker capacity and utilization. Build images and manage jobs in one project |
| Job | Run offline in a private container with the assigned files and devices |

The operator grants an agent a project socket with `podly run --cluster`. The server identifies the project by the socket. The server keeps host credentials and the host Podman socket outside the sandbox. The sandbox runs a separate rootless image builder. The sandbox network policy governs build downloads. Workers use the immutable image ID recorded at submission.

Podly assumes cooperative agents and trusted machines. Project scopes prevent accidental cross-project operations. All projects share worker capacity. A job submitted while sharing is enabled can read the shared volume, including live output from other projects. The server records the output limit at submission. A job with no recorded limit gets no shared mounts, even if the operator enables sharing before launch.

## Scheduling

The server scans one queue in submission order. A job becomes ready after successful dependencies deliver the requested files and all known assignments for the same named workspace finish. The server and worker account for assigned jobs, including jobs that still need files. The server allocates whole GPUs. The worker enforces CPU and RAM limits unless the operator accepts accounting alone.

**One 30-second interval starts when the job becomes ready.** During that interval later jobs can take any free capacity. Afterward, the server protects the first eligible waiting job on one suitable worker. Each worker protects at most one job. Another worker can still start that job first.

The server sets aside the requested CPUs, RAM, budgeted scratch space and matching GPUs as they become free. Later jobs can use the remainder but cannot take the same incremental workspace. An exclusive request needs the whole worker. For example, if 16 CPUs are free and a job needs two CPUs and a busy GPU, later jobs can use up to 14 CPUs while it waits.

A grant reserves the workspace before the worker records the job. Removing a worker releases the reservation even if the build is still running. A new build can overlap the disconnected build. Once the worker returns and the server recognizes the assignment, the server waits for both builds to end before granting another build in that workspace.

An incremental build prefers the worker that completed the previous build with the same image during that same interval. An offline or unsuitable worker gets no preference. The server restarts the timers after a server restart.

## Files and builds

The client captures the submitted files. A long shell script travels as a file. The server limits the size of each batch of assignments and job updates. A manifest lists paths, file metadata and content hashes. The server and workers request missing content and check the bytes before use. The server accepts a submission only after the server has the inputs. Dependencies reference the producer's stored results.

The server syncs each file before renaming it into place. Before recording inputs, results or an image, it syncs the directories of all referenced files and manifests. Even a reused file may have just appeared in an unfinished upload. If a sync fails, the server cannot confirm delivery and the worker keeps its copy.

Each job gets new `input/` and `output/` directories. A named workspace can reuse generated files under `worktree/` from the last assignment on that worker for the same project, worktree path and name. A grant on another worker changes placement preference and preserves this worker’s history. Success, exit codes 1 through 124 and missing required output qualify. Higher codes can indicate a launch error or signal. Cancellation, timeout and worker errors discard the workspace. A failed job still blocks its dependents.

The worker checks the previous job ID, server, boot, image, external inputs and saved sources. A failed check gives the build a clean tree. For example, a prior job that changed permissions on a saved source file can invalidate the workspace. Changing the executable bit in the submitted sources is a normal edit. The worker updates the file and keeps the generated files. The build tool decides which generated files need rebuilding.

The worker streams logs and sends ordinary results after the job ends. Each stream retains up to 64 MiB across the beginning and end. The client reports truncation separately. Ordinary results have no fixed size cap.

Before recording success, the job helper syncs both retained streams, regular files under `output/` and their directories to the worker's disk. The helper restores access to the job directory and real output directories. For unreadable regular files, the helper adds owner read permission and preserves the executable bit. A sync error prevents success. The worker rejects links anywhere in a required path.

`status` reports execution and delivery separately. `wait` includes delivery. The worker sends the final log bytes before the result manifest. A read error delays delivery. When packing results, the worker checks the manifest for every regular file that a successful job required. If a required file or stream is missing, the worker reports incomplete delivery and keeps the recorded job outcome. A file or link in place of the output directory also makes collection fail. The client copies available files and reports the problem. For a missing stream, `logs --follow` prints any available bytes and exits 1.

Cleanup skips jobs awaiting delivery from registered workers, even offline. After the server confirms delivery, the worker renames the local job directory and syncs the parent directory before deleting any files. The worker can then move result files with no other hard links into its content cache. Each consumer gets a verified private copy. A restarted worker discards renamed directories without sending their contents. If the worker misses the confirmation, the server acknowledges the previous delivery even after cleanup.

The low-space threshold on each machine is the smaller of 5% of disk capacity and 20 GB. Below the threshold the server pauses uploads. A worker reclaims cached files, unused images that Podly fetched and idle workspaces, each oldest first. The worker refuses new jobs while space remains low. Explicit cleanup removes selected files and preserves job records.

The server records the time of each publication. Cleanup with `--images` forgets an image if the last publication and the last job with the image are old enough. The server keeps an image that has a name, is the default or belongs to an unfinished job. A project only gives up its own claim. The files go after the last claim. Cleanup of images waits for submissions in progress, because a submission checks the image before the server commits the job.

Cleanup removes the job's file references before deleting content in the background. After a restart the server checks all remaining jobs and published images before deleting unreferenced files. Uploads wait for this check. Workers resend any missing results. A client may need to repeat an interrupted upload. With `cleanup --logs`, the server records the deletion of both streams before removing either file. A restart finishes the deletion.

## Failure and recovery

**A job can start at most once.** The server commits one assignment before sending permission to the worker. The worker applies all cancellations in a server reply before processing new assignments. The worker commits a journal entry before launching the container. Only the original worker process receives permission to launch. A restarted worker can supervise a surviving job. A restart cannot recreate launch permission.

The worker records a new generation on disk at startup and numbers reports within each generation. The server ignores reports older than the latest accepted report. A late report cannot undo a drain. The stop command saves the stop request on the worker’s disk. The server confirms that the worker has no outstanding assignments. The worker records a completed stop only after the server confirms the last delivery. Automatic service starts respect a completed stop.

On restart the worker reports open jobs and pending deliveries first. While catching up, the worker alternates which records go first on each page, current updates or older records. The server must acknowledge a job report before the worker sends the corresponding logs or results. A drain waits for both queues.

If the supervisor has exited, the stop command obtains the worker lock and checks the journal. An empty journal can miss an assignment that the server saved before a crash. The stop command can ask the server about outstanding assignments without offering capacity. A cancellation records a refusal for each unaccepted assignment. A drain leaves the assignments for the supervisor. An explicit start reconciles any pending stop before offering new capacity.

The worker can resume shared folder preparation after a crash before journal acceptance. The worker requires an empty folder with a matching owner. Podman requires a marker specific to the volume and job when creating the mounts. The operator keeps the mount stable during container creation.

Every record of an ended job has a cause, such as an exit code or a cancellation, and a separate message for people. Every delivery has a state and a list of missing logs. No part of Podly reads the messages.

The job helper enforces explicit time limits locally while the worker waits for server replies. At the limit the helper kills the job at once. A canceled job receives SIGTERM and has ten seconds to finish. A disconnected worker can finish accepted work and deliver results later. A cancellation can take time to reach the worker. The worker waits for the launcher and container to disappear before reporting an end. An unreadable launcher lock delays that report. A crash can leave the outcome uncertain. A failure report can mean that the worker lost proof of success.

### Worker removal

Removing a worker invalidates the existing assignments in the same transaction that revokes the registration. The server remembers the job IDs and clears the corresponding workspace history. An earlier credential can identify jobs from a previous server. The server records proven earlier credentials too, so removal covers assignments that arrive on later pages of the worker’s journal. Before the first report, a successor cannot identify the worker’s earlier credentials.

A waiting job follows replacements and cannot start with an invalidated producer. The rule applies to both forms of `--after`, even after the worker delivers the results. Removal leaves earlier grants and their fixed inputs intact. A worker can rejoin with the same credential. The server evaluates new assignments normally.

Cleanup can close an incomplete delivery after the worker is removed and the server knows the exit. The server records the deletion and keeps the available log bytes unless the operator requests log deletion too. The server acknowledges late retries without accepting more log bytes or restoring the files.

### Lost submission reply

The client includes the original server identity in the retry option. The original server checks the job ID and settings before asking for input files. Repeating a confirmed submission leaves cleaned files deleted. A replacement server rejects the retry. The client never resubmits a job automatically.

### Lost server disk

A replacement server learns job records from workers. Loss of the server database also loses that server’s removal and cleanup decisions. A successor cannot infer those decisions from a job record. Copies of completed jobs keep the project and the producer IDs recorded at assignment. Copies omit the command and environment. A replacement server can check the project for resubmission even when the original worker is missing. The server waits for a running producer without reevaluating the dependencies that allowed the producer to start.

A copied assignment alone reserves no capacity. An open journal entry reserves resources and the named incremental workspace until the worker reports an outcome. The worker proves ownership with a credential. A different machine that reuses the worker name cannot claim the original job.

The replacement server waits for the full job description before offering the worker’s remaining capacity. The replacement server cannot assign jobs accepted by the old server. A lost job might still run on a missing worker.

Loss of the server disk can destroy inputs and finished results. A worker that already delivered and deleted a result reports the loss. A consumer that needs the missing files cannot start. A consumer that only requires a successful exit can still run.

### Explicit replacement

`resubmit ID` creates a new job with a complete new specification. A queued replacement takes the original job’s queue position. A waiting consumer that named the original job now waits for the replacement. An assigned consumer keeps the producers recorded at the grant. The server checks for dependency loops through unassigned jobs, including canceled queue entries. The check stops at a grant even if a successor lacks the replacement history.

For a lost assignment, the server records cancellation of the original job in the transaction that creates the replacement. A replacement server records cancellation even when the only surviving copy shows a queued job with no worker. The worker refuses an unstarted job and stops a running job when the worker receives the cancellation. A completed job keeps the recorded outcome. The server handles results and cleanup as for any other cancellation.

The [protocol models and tests](../verification/cluster/README.md) describe the failure assumptions. Restoring old state or running two copies of a state directory breaks the guarantee.
