# A Podly cluster with one server and independent workers

**Design proposal, updated 29 December 2026.** Steps 1 and 2 are done, and the old cluster is removed. An independent review of the design is worked in.

This replaces the unreleased 0.4.0 cluster. The old design is on the local branch `archive/nfs-mailbox` at `cb99b3a7fc9f2edcffd55c74bad8aaeab5d7af81`. Choose the release number after deciding the compatibility boundary.

[Goals](#what-we-need-to-make-easy) · [Daily use](#setup-and-daily-use) · [Failures](#when-something-fails) · [Security](#boundaries) · [Shared volume](#shared-volume) · [Files](#reuse-files-without-sharing-writable-builds) · [Starting a job](#how-a-job-starts-at-most-once) · [Confidence](#confidence-plan) · [Performance](#performance-gates) · [Migration](#what-to-keep-and-what-to-retire) · [Order](#implementation-order)

## Decision in brief

One small server inside the `podly` binary schedules jobs, serves immutable files and keeps its job list in a local SQLite database. Each worker connects to it and runs each job in its own rootless Podman container. The server can be on the development machine, a worker or a third machine. Only the server needs a listening LAN port.

- **A worker owns a job once it has accepted it.** The worker finishes the job with or without the server, and keeps the results until the server has them.
- **A job starts at most once.** Podly never retries a job by itself.
- **There is no backup to set up.** Every worker keeps a copy of the job list. If the server is gone for good, set up a new one and let the workers join it.
- **Machines need no shared folder.** Programs, code and small results travel through Podly with the job. A cluster can have a shared volume for large files.
- **There is one of everything.** One protocol, one kind of storage and one kind of record. No database service, broker, election, backup service or cache service.

`podly run` and `podly tmp` stay independent of the cluster. The shared mailbox and the custom database are retired.

**The first milestone is reached:** a running job survives the complete loss of its server, shown with real processes and containers.

## What we need to make easy

1. **Compile once, compute many times.** Build in a development sandbox. Send an executable and datasets to several workers, run for hours, disconnect, then retrieve results. Repeating the same computation on purpose must be easy. A lost reply must never repeat it.
2. **Edit, test and inspect.** Several agents edit independent worktrees. Each sends the actual files on disk, runs a build, test or capture, and sees diagnostics and selected files quickly. A second machine should improve the time until the agents have *correct* answers, including the first build on a new worktree.

### What we measured

On 28 December we ran 48 jobs on the mailbox setup. Odin was local to storage and Mimir was across Wi-Fi. The example checkout was at `1fe3057`. The deployed build preceded `cb99b3a`. These figures are a baseline for experiments. The new server has not been measured.

| Workload | Odin | Mimir |
|---|---:|---:|
| Same three Python tests, 0.39 MB input | 2.02 s | 2.07 s |
| Same tests, 52 MB input | 2.29 s | 13.54 s |
| Same tests, 205 MB input | 2.87 s | 71.06 s |
| Send a 48.6 MB compressed executable, time from submission to script entry | 0.54 s | 17.66 s |
| Large Rust game, cold build with dependencies already downloaded | 126 s | 279 s |
| Same build, only third-party artifacts retained | 28 s | 52 s |
| Same build, one warm in-place edit | 2.21 s | 3.05 s |

The test rows are end-to-end medians over a first submission, repeat and same-size edit. The remote 205 MB case spent 69.50 s before the script started. The last three rows time commands inside one private job per machine. A target folder occupied 4.25 GiB.

For one Rust edit in the large tree, a local simulation estimated about 102 KB of index and new compressed files, instead of a 179 MB archive. Independent compression added about 0.26 MB to the cold payload.

## Setup and daily use

```sh
# On the server machine, once. Prints an invitation.
podly cluster init --shared-data /mnt/nfs/podly     # leave the option out if you have no shared volume

# On each other machine. Paste the invitation when asked.
podly cluster join --shared-data /mnt/nfs/podly

# On the server machine, where the agents work
podly cluster workers
podly run --cluster
```

`init` starts the server and offers to make this machine a worker too. `join` shows what jobs may use (CPUs, memory, scratch space, GPUs, image and network), asks for approval and starts the worker. Only the server's machine can submit, resubmit and cancel jobs. Every other machine can look at the jobs, their output and the dashboard, also without running jobs. `podly cluster invite` prints another invitation. After a reboot, everything starts again by itself.

Support a foreground mode and user services on Linux. Show whether jobs survive logout and whether the service starts at boot, and how to fix it if not. `doctor` checks the connection, Podman, resource limits and storage without scheduling a job. Never silently open the firewall or relax a sandbox setting.

To set up many machines, send the invitation over SSH. Podly itself does not need SSH, and workers never connect to each other.

```sh
invitation=$(podly cluster invite)
for host in node1 node2 node3
do
  ssh "$host" podly cluster join --shared-data /mnt/nfs/podly <<< "$invitation"
done
```

**Networks that allow only SSH.** The guide describes a tunnel. Each worker keeps `ssh -N -L 7312:localhost:7312 SERVER` running and uses `localhost:7312` as the address of the server. Podly has no SSH feature of its own.

### From inside the agent sandbox

```sh
# The program was built in this sandbox. Intentional repeats get distinct IDs.
for seed in 1 2 3 4
do
  podly cluster submit --input ./solver --cpus 8 --env "SEED=$seed" \
    --cmd './input/solver --seed "$SEED" > output/result.json'
done

# Run from the agent's worktree and bring the outputs back to a fresh directory.
podly cluster submit --worktree . --wait --collect ./review/run-17 --json \
  --cmd 'cd worktree && ./test-and-capture.sh ../output'
```

Keep `--dry-run`, worker discovery, explicit resource and image constraints, queue inspection, log following, wait, cancel, drain, dependencies, output selection, cleanup and the dashboard. Give agents stable JSON, plain IDs and raw logs. Say why a job waits. Distinguish a client timeout, a disconnected worker, an exit code and a missing file. A timed-out wait changes nothing on the worker.

`--collect` fetches verified files into a new folder and never overwrites one. It works for selected paths and log tails, also after a failure. An agent can pass the output of one job to the next by ID, without downloading it. A returned program does nothing until somebody runs it in a sandbox.

## When something fails

| What happens | What you do | What happens to the jobs |
|---|---|---|
| The server crashes, or its machine reboots | Nothing, it starts again | The queue continues. Running jobs notice nothing |
| The network is down | Nothing | Running jobs finish. Waiting jobs wait, and nobody can submit |
| A worker crashes | Nothing, it starts again | Its jobs keep running, and it finds them again |
| A worker's machine reboots | Nothing | The jobs that ran there have failed |
| A worker is gone for good | Remove it with one command | Its open jobs are listed as lost |
| The server's machine or disk is gone | `podly cluster init` on another machine, then `podly cluster join` on each worker | Running jobs continue, waiting jobs are listed as lost, and results that were already copied to the old server are gone |

### Lost jobs

When a worker joins a new server, it hands over its own jobs and its copy of the old job list. If an old job was waiting and no worker has it, the new server shows it as `lost`. `podly cluster resubmit ID` starts it again as a new job. Jobs that wait for it then wait for the new one.

- **The new server never starts a lost job by itself.** A worker that has not joined yet could be running it. Podly names the workers that have joined and do not have the job. If those are all your workers, the job has not started.
- **The list has the command and settings, not the input files.** If those were only on the lost disk, resubmit from the project folder with `--worktree .`.
- **A job submitted just before the loss can be missing.**

The old server does not have to be off. If it still runs, it reaches only the workers that have not moved yet, and still no job starts twice.

### The one thing not to do

**Never restore, copy or share the folder of a server or a worker**, also not with a snapshot of a virtual machine. A job can then start twice. A new folder is always safe. Podly notices most mistakes: only one process can use a folder, and a server grants nothing any more once a worker knows of a job or grant that the server forgot.

## Shared volume

A cluster has a shared volume or not. If it has one, the server and every worker must have it, so that every job can count on it. Without one, everything works except sharing large files. Podly needs only a folder that all machines see, for example on NFS.

| A job sees | Content |
|---|---|
| `output/` | Small results. They come back through Podly |
| `shared-output/` | Large results, written directly to the volume, in a folder that belongs to this job |
| `/shared-data/` | The whole volume, read-only: datasets, and the results of other jobs in `output/JOB-ID/` |

- **The agent puts datasets there itself,** outside Podly. Programs and code belong to the job. Otherwise a rebuilt program would change jobs that still wait.
- **A job can write only to its own folder.** It cannot change datasets or the results of other jobs. We tried these mounts with a real container on a local folder. NFS still needs a test.
- **Large results are visible while the job runs.** A new job can continue from the files of a failed one.
- **The worker ends a job whose folder exceeds a limit.** Neither Podman nor NFS limits the size of one folder.
- **A marker file shows that all machines see the same folder.** If the volume is not mounted after a reboot, the worker waits. Otherwise jobs would read an empty folder, or write results to the local disk.
- **Each worker names the folder itself.** The server cannot choose what a worker mounts.
- A volume that hangs must not stop the worker from watching its other jobs.

## Boundaries

```text
agent in podly run --cluster
      │ project-scoped Unix socket
host client proxy ────────────► Podly server ─── job list and files
                                     ▲
                outbound authenticated connections, one LAN listener
                      ┌──────────────┴──────────────┐
                   worker                        worker
             journal and results           journal and results
                  │          │                        │
               job A      job B                    job C
             separate rootless containers, each with private writable state
```

Start with one trusted operator. Trust the participating hosts and Podly itself. Treat scripts, repositories, file names, artifacts, logs and agent requests as untrusted. A compromised worker can lie about its own results. A compromised server can request jobs within the policy of each worker. Neither can run commands on another host outside its sandbox. Container isolation still depends on the kernel, Podman and device drivers.

| Actor | Can | Cannot |
|---|---|---|
| Local host administrator | Join, remove, configure policy, delete | Administer other hosts by default |
| Agent through the proxy | Submit within project quotas, inspect and control permitted jobs, stream authorized files | Use administrator or worker rights, name host paths, open network connections |
| Server | Decide assignments, keep records and verified files | Use a host shell or Podman, run submitted scripts |
| Other machine | Look at all jobs and results, run the jobs it gets, enforce local policy | Submit, change or cancel jobs, administer the cluster |
| Job | Use its inputs, private scratch space, outputs and approved devices | Reach credentials, the journal, other jobs, the proxy or Podman |

**No part of a job ever becomes part of a command line or a container option.** The worker builds the launch from its own policy, checked numbers and IDs. The script and its data reach the container only as files. A submitted `.podly` folder cannot select mounts, entrypoints, runtime flags, image builds or network access. Prepare toolchains through a separate action on the trusted host.

The proxy accepts a small typed protocol. The client inside the sandbox reads and streams its own files, so a path in a request never makes the proxy open a host file. The socket belongs to one sandbox and one project. The cluster adds no LAN destination to the agent's allowlist. Processes under the same host account share its rights, so keep the server in its own data folder without access to worker sockets or keys, and test that.

### Joining

An invitation contains the server's IP address and name, the fingerprint of its public key and a random secret of 128 bits. `join` asks for it at a prompt, which keeps it out of the shell history and the process list.

- An invitation works for ten minutes and for all machines that you want to add. They all get the same rights: look at everything, and run jobs.
- Only the server has a key pair. A machine checks the server's key before it sends anything, so there are no certificates to renew.
- Each machine makes a random token when it joins, and shows it with every request. The server stores only a digest of the token. This digest is the worker's ID in all records.
- A worker leaves its old server only when the new one has confirmed. If the same server gets a new address, a new invitation changes only the address.
- To remove a machine, delete it on the server. This cannot stop a job that already runs there.

### One container per job

Default to no network, private namespaces, a read-only base, a private writable home and temporary space, dropped capabilities, [no new privileges](https://docs.podman.io/en/latest/markdown/podman-run.1.html), and the host's security labels and syscall filters. Enforce CPU, memory, process, scratch, log and output limits locally. Pass GPUs only through an approved profile. Reject profiles that the host cannot enforce. Start with Linux workers. Leave nested Podman, arbitrary volumes and unrestricted network access for later.

**Podman isolates, Podly remembers.** For each job, a small helper process runs `podman run`, saves the output up to a limit and writes down how the job ended. It outlives the worker. Podly needs only three things from Podman: the exit code of `podman run`, `podman rm --force` and `podman container exists`. It never reads container states, because those can be wrong after a crash and differ by version. After a logout, for example, Podman can report exit code 0 for a job that was killed. The crash tests pass with Podman 4.3, 5.4 and 5.8.

**Each worker checks Podman when it starts.** It runs a tiny job and compares the exit code, the output, the network, the capabilities and the read-only base. If an update of Podman changes any of this, the worker takes no jobs and says why.

A systemd unit for the worker needs `KillMode=process`. Otherwise a restart of the worker would kill its jobs.

Keep the paths `worktree/`, `input/`, `output/`, `tmp/`, `task.json` and `runtime.json`. Collect outputs after the container has ended, with bounded operations that cannot follow a link out of the folder. Reject absolute or escaping paths, collisions, special files, set-ID modes, oversized expansions and unsafe links on upload, staging and collection. Render untrusted terminal text safely, and keep raw streams for explicit retrieval.

## Reuse files without sharing writable builds

1. **Snapshot.** Preserve `--worktree` semantics for tracked changes, new files, ignores, deletions and `--exclude`. Hash the bytes actually captured, also after a same-size edit with an old time. A manifest lists paths, types, executable bits, relative link targets, sizes and digests. Report files that changed during the capture.
2. **Transfer.** Send only files that the other side does not have. Verify length and digest before a file is installed. Files belong to a project, and knowing a digest gives no right to read. Measure the extra hop when all three machines differ.
3. **Stage.** Create exactly the listed files on fast local storage, as private copies or copy-on-write clones. Never expose a writable hard link into a cache. A long download must not reserve every CPU. Prefer workers that already have the files, without starving other jobs.
4. **Return.** Use the same mechanism for outputs, datasets and programs. Keep logs independent of bulk transfer. Show per job how long it waited, staged, ran and collected, and how many bytes were sent.

**The regression that blocks release.** With two different Rust snapshots, the second build returned the first program with exit status zero. This can happen sequentially with a shared Cargo target, or separate targets and a shared intermediate build directory. Mutual exclusion does not repair stale build decisions. Never adjust timestamps to persuade a particular tool to rebuild.

Start with new writable build folders for every job. Share verified immutable files and image layers. This prevents contamination but leaves the 126–279 second cold build problem open. Treat acceptable edit latency as a separate release decision.

Run two controlled experiments before adding a cache feature.

- **Compiler-managed reuse.** Compare clean builds with a project-selected compiler cache such as sccache, using private outputs. A cache that arbitrary jobs can write to can poison later builds.
- **Repeated edits in a private workspace.** Compare an exclusive sequence of edits on one worker with fresh files. Apply additions, replacements and deletions by content. Never hand writable state to another agent. Reset on uncertainty.

Keep these experiments out of the base protocol. Compare actual programs, tests and captures with clean builds. Drop any optimization that can silently change the answer.

## How a job starts at most once

1. The client makes up a random job ID. If it gets no answer, it sends the same request again. The server stores the job before it answers.
2. The server grants the job to one worker, once and for all, and stores that before it tells the worker. No other server can ever grant it.
3. The worker writes the job into its journal before it starts it. This gives it one permission to start, only in memory. A restarted worker does not get it back.
4. The worker locks the job's folder and starts the helper, which starts Podman. Both inherit the lock. As long as it is held, something may still start or run.
5. Once the lock is free, the worker removes the container until it is gone. Then it writes down how the job ended, once. If the helper left no result, the job has failed, even if it perhaps never ran.

[The model](../verification/cluster/README.md) lists each rule, what goes wrong without it, and what the rules assume. The code is in [`src/cluster`](../src/cluster/mod.rs).

**Local disk.** The folders of the server and of a worker must be on a local disk. SQLite does not support this mode on a network file system, and file locks can get lost there. The server and the worker refuse to start on one, and `doctor` says the same.

**Storage.** The server's list, a worker's journal and a worker's copy of the list are SQLite files with the same table. Each is used by one process at a time, with [WAL](https://www.sqlite.org/wal.html) and [FULL synchronization](https://www.sqlite.org/pragma.html#pragma_synchronous). The database itself refuses to delete a job or to change a grant or an end. Cleanup deletes files, never records. Copies drop the command of a job that is over, because it can contain secrets. Files of another version are refused.

**Messages.** Each request is one connection over TLS 1.3 with a line of JSON, maybe followed by bytes. The answer has the same form. Every half second, a worker sends what changed in its journal and gets new grants, cancellations and changes of the job list. If the worker has just joined, the same message carries its old jobs and its copy of the old list. So there is no separate recovery protocol. Only the worker that had a job can say how it ended. Different versions refuse to talk to each other. Each request has a time limit, and strangers can only send 4 KB.

**Scheduling.** Placement and dependencies are pure rules without clocks or I/O. Enforce CPU, RAM, GPU, scratch, tags, exclusivity and drain, also for running jobs of an old server. Keep the check for loops and the rule that a job and its replacements succeed at most once. A cancellation after the grant is a wish. Report what really happened.

**Files.** The server and each worker store files under the SHA-256 of their content, in [`files.rs`](../src/cluster/files.rs). A list names the files of a folder, and is stored like a file.

- **Submission.** The server accepts a job only if the server has all files of the job, written to disk and verified.
- **Before the start.** The worker gets missing files in the background, verifies each file while copying it into the job's folder, and only then writes the job into its journal.
- **Results.** When a job has ended, the worker sends the contents of `output/`, the smallest results first. The worker deletes the job's folder after the server has confirmed that all files are on its disk.
- **Size.** Results have no size limit. The server stops accepting files when less than 5% of its disk is free, or less than 20 GB on a large disk. Results then wait on the worker, and `status` says so. A worker with an almost full disk takes no new jobs.
- **Deletion.** `podly cluster cleanup ID` deletes the inputs and results of a finished job, except files that another job needs. The server never deletes the files of a job by itself.

## Confidence plan

Nobody should have to read the code to trust it. So the checks have to cover the program itself, not only the design.

| Check | What it shows | State |
|---|---|---|
| [Model](../verification/cluster/README.md), checked with TLC | The rules hold in every state of a small cluster, and each rule is needed | Done |
| [Rust test](../src/cluster/tests.rs) of every state | The real code and database do exactly what the model does | Done |
| `cargo mutants` | A test fails for every small mistake put into the rules | Done |
| [Crash tests](../tests/cluster.rs) | Real processes and containers, killed at each step and at random moments. A witness outside Podly counts the starts | Done |
| Sandbox tests | A job cannot reach the network, host files, credentials, other jobs or Podman | Step 3 |
| [Virtual machines](../verification/machines/test.py) | Three complete systems with real NFS. Cables are cut and the power fails at random moments | Started. Logout, services and replacing the server are missing |
| Physical machines | The same on Odin and Mimir | Step 4 |
| Long runs | 24 hours of mixed jobs through reconnects and full disks | Step 4 |

Placement and dependencies get the same treatment when they move over: the test of every state for the real rules exists already in `tests/scheduler_rules.rs` on the archive branch.

## Performance gates

Use a reproducible public or synthetic fixture suite independent of the example repository. Repeat the original local and Wi-Fi comparisons with small scripts, many small files, large assets, Rust and C++ builds, a headless capture, a prebuilt executable and large returned outputs. Compare one and four agents against local worktrees on the same machines. Include cold, identical, same-length edit, rename, deletion and changed binary cases.

| Check | Evidence to require |
|---|---|
| Correctness | Every expected marker, output and exit status matches the clean reference across all cache states. Zero duplicate starts. |
| Bytes | Zero repeated file payload for a warm identical snapshot or binary. Under 1 MB per hop for the small source edit in the 205 MB fixture, including metadata. |
| Interactive latency | Median under 3 s and p95 under 5 s for warm remote submission through collection of the tiny test on the large tree, idle worker, at least 30 runs. |
| Throughput | Show time to all four correct answers, CPU-seconds, peak RAM, scratch use and transferred bytes for local and distributed agents. Demonstrate a worthwhile improvement on the intended workloads before recommending remote builds. |
| Compute | A long offline job finishes on its original worker. Reconnecting publishes one result even after interrupted transfers. Reusing the executable incurs no repeat payload on a warm worker. |

The numbers are initial targets, subject to calibration on the two hosts. Report cold launch and file scanning separately. Publish regressions as well as wins.

## What to keep and what to retire

| Keep or adapt | Retire |
|---|---|
| Standalone sandbox, CLI conventions, project trust checks and image tooling | Mailbox mount, NFS setup, shared UID assumptions and mailbox polling |
| Placement rules, resource accounting, dependencies and resubmission | Revision retries, a schedule rebuilt by every client and coordination through shared files |
| Tests with real Podman and real processes | Long-lived shared job container, the old job supervisor, shared writable caches |
| Models of dependencies and placement | Mailbox and database models, share probes and the NFS test machines |
| One Rust binary, now with SQLite inside | `crates/podly-db`, `podly db`, their guides and release steps |

Remove stale examples, packaging, CI and instructions together with each retired component.

**Migration.** Drain the old mailbox with the old binaries, export needed logs and results, stop its workers and keep the mailbox. Start a new cluster. The new program rejects an old mailbox configuration and says what to do. Nothing is converted.

## Implementation order

1. **Rules.** Model the smallest useful cluster and break each rule on purpose. *Done.*
2. **Recovery demonstration.** A job survives the loss of its server, with real processes and containers. *Done.*
3. **Replace the old cluster.** The standalone sandbox works at every step.
   1. Remove the old components, and give the new commands their final names. *Done.*
   2. Refuse folders on network file systems. Remember which address of the server works. *Done.*
   3. Files that travel with a job: `--input`, `--worktree`, `output/`, `collect` and `cleanup`. *Done.*
   4. The shared volume.
   5. CPU, memory and GPU limits, placement and dependencies. Port the rules and their exhaustive test from the archive.
   6. Access for agents in sandboxes through the proxy.
   7. `init` and services that start at boot, `doctor`, log following, `wait`, cleanup and the dashboard.
4. **Harden and measure.** Retention, several machines, long runs, performance and cache experiments. Then write the new guides against the actual commands.
