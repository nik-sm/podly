# Cluster design

See [Run jobs](jobs.md) for examples and [Operate a cluster](cluster-operations.md) for setup and recovery.

## Machines and trust

One trusted operator runs a server for several projects. Workers request work from the server. Workers never connect to one another. The server stores jobs in a local SQLite database and stores file contents separately. Each worker keeps a local SQLite journal.

Workers use TLS 1.3 on one server port. An invitation identifies the server by a digest of the server's public key. A client checks the key before sending a credential. Each joining machine receives a separate credential.

| Caller | Access |
|---|---|
| Server operator | All jobs, images and cluster administration |
| Joined machine | Inspect all jobs, logs and results. Run assigned jobs under local resource settings |
| Agent sandbox on the server | Inspect worker capacity and utilization. Build images and manage jobs in one project |
| Job | Run offline in a private container with the assigned files and devices |

The operator grants an agent a project socket with `podly run --cluster`. The server identifies the project by the socket. The server keeps host credentials and the host Podman socket outside the sandbox. The sandbox runs a separate rootless image builder. The sandbox network policy governs build downloads. Workers use the immutable image ID recorded at submission.

Podly assumes cooperative agents and trusted machines. Project scopes prevent accidental cross-project operations. All projects share worker capacity. Every job can read the optional shared volume, including live output from other projects.

## Scheduling

The server scans one queue in submission order. A job becomes ready after successful dependencies deliver the requested files and the previous job in the same named workspace finishes. The server and worker account for assigned jobs, including jobs that still need files. The server allocates whole GPUs. The worker enforces CPU and RAM limits unless the operator accepts accounting alone.

**One 30-second interval starts when the job becomes ready.** Suppose a ready job needs eight CPUs and only two CPUs are free. For 30 seconds the server can assign smaller jobs to those two CPUs. After 30 seconds the server holds back new assignments behind the waiting job on one suitable worker. Running jobs finish normally. Another worker can still take the eight-CPU job first. An impossible request reserves no worker.

An incremental build prefers the worker that completed the previous build with the same image during that same interval. An offline or unsuitable worker gets no preference. The server restarts the timers after a server restart.

## Files and builds

The client captures the submitted files. A long shell script travels as a file. The server limits the size of each batch of assignments and job updates. A manifest lists paths, file metadata and content hashes. The server and workers request missing content and check the bytes before use. The server accepts a submission only after the server has the inputs. Dependencies reference the producer's stored results.

Each job gets new `input/` and `output/` directories. A named workspace can reuse generated files under `worktree/`. Only the last successful build for the project, worktree path and name qualifies. The worker checks the previous job ID, server, boot, image, external inputs and saved sources. A failed check, including a source permission change, gives the build a clean tree. Podly updates submitted sources. The build tool decides which generated files need rebuilding.

The worker streams logs and sends ordinary results after the job ends. Each stream retains up to 64 MiB across the beginning and end. The client reports truncation separately. Ordinary results have no fixed size cap. The worker deletes the local job directory after the server confirms delivery.

The low-space threshold on each machine is the smaller of 5% of disk capacity and 20 GB. Below the threshold the server pauses uploads. A worker reclaims idle workspaces, oldest first, and refuses new jobs while space remains low. Explicit cleanup removes selected files and preserves job records.

## Failure and recovery

**A job can start at most once.** The server commits one assignment before sending permission to the worker. The worker commits a journal entry before launching the container. Only the original worker process receives permission to launch. A restarted worker can supervise a surviving job. A restart cannot recreate launch permission.

The worker records a new generation on disk at startup and numbers reports within each generation. The server ignores reports older than the latest accepted report. A late report cannot undo a drain. The worker records a stop request on disk before acknowledging the request.

The worker can resume shared folder preparation after a crash before journal acceptance. The worker requires an empty folder with a matching owner. Podman requires a marker specific to the volume and job when creating the mounts. The operator keeps the mount stable during container creation.

The job helper enforces explicit time limits locally while the worker waits for server replies. A disconnected worker can finish accepted work and deliver results later. A cancellation can take time to reach the worker. The worker waits for the launcher and container to disappear before reporting an end. A crash can leave the outcome uncertain. A failure report can mean that the worker lost proof of success.

A retry after an unanswered submission includes the original server identity. A replacement server rejects the retry. A replacement server learns job records from workers. A copied assignment alone reserves no capacity. An open journal entry reserves resources until the worker reports an outcome. The server waits for the full job description before offering the remaining capacity. A worker that already delivered and discarded a result reports the loss. A consumer that requires the missing files cannot start. A success-only dependency remains valid. The replacement server cannot assign jobs accepted by the old server. A lost job might still run on a missing worker. Only an explicit resubmission creates a replacement with a new ID. A replacement can redirect waiting dependencies. Losing the server disk can destroy inputs and finished results.

The [protocol models and tests](../verification/cluster/README.md) describe the failure assumptions. Restoring old state or running two copies of a state directory breaks the guarantee.
