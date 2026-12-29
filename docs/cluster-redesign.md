# A Podly cluster with one server and independent workers

**Design proposal · 28 December 2026 · No implementation yet**

This is the starting point for redesigning the unreleased 0.4.0 cluster. All new commands, defaults and guarantees below are proposals. The reference implementation of the old design is on the local branch `archive/nfs-mailbox` at `cb99b3a7fc9f2edcffd55c74bad8aaeab5d7af81`. Choose the release number after deciding the compatibility boundary.

[Workloads](#what-we-need-to-make-easy) · [Setup](#operator-experience) · [Security](#boundaries-and-authority) · [File reuse](#reuse-files-without-sharing-writable-builds) · [Job protocol](#authority-persistence-and-the-start-of-a-job) · [Recovery](#replacing-the-server-while-jobs-run) · [Verification](#confidence-plan) · [Migration](#what-to-keep-and-what-to-retire) · [First steps](#implementation-order)

## Decision in brief

Run one small server inside the existing `podly` binary. It schedules jobs, serves immutable files and owns a local SQLite database. Each worker makes an outbound connection and runs each job in a separate rootless Podman container. The server can be on the development machine, a worker, or a third machine. Only the server needs a listening LAN port.

**A worker owns a run once authorized.** It can finish the run, keep the result and attach to a replacement server even if the old server's disk is gone. During an outage, new submissions and scheduling pause. Replacement is an explicit operator action. We accept that an uncertain job can remain unresolved indefinitely to avoid starting it twice. Jobs known only to the lost server can disappear between backups.

Keep ordinary `podly run` and `podly tmp` independent of the cluster. Retire the shared mailbox and the custom database from the active project. Ship one cluster protocol and one storage implementation. No separate database daemon, shared mount, broker, election service or cache service is required.

**The first milestone is one job surviving complete loss of its server**, with a checked model of the protocol and a repeatable failure test.

The trade is one reachable service in exchange for removing shared filesystem setup, distributed database recovery and polling on every client. A single writer gives each scheduling decision a clear commit point. SQLite cannot make launching a process on another machine atomic. That gap, and what happens when either machine disappears, should be the focus of the verification effort.

## What we need to make easy

1. **Compile once, compute many times.** Build in a development sandbox. Send an executable and datasets to several workers, run for hours, disconnect, then retrieve results. Repeating the same computation intentionally must be easy. Losing a reply must never repeat it accidentally.
2. **Edit, test and inspect.** Several agents edit independent worktrees. Each sends the actual files on disk, runs a build, test or capture, and sees diagnostics and selected files quickly. A second machine should improve the time until the agents have *correct* answers, including the first build on a new worktree.

### What we measured

On 28 December we ran 48 jobs on the development mailbox setup. Odin was local to storage and Mimir was across Wi-Fi. The example checkout was at `1fe3057`. The deployed build preceded `cb99b3a`. These figures are a baseline for experiments, with no measurements of the proposed server yet.

| Workload | Odin | Mimir |
|---|---:|---:|
| Same three Python tests, 0.39 MB input | 2.02 s | 2.07 s |
| Same tests, 52 MB input | 2.29 s | 13.54 s |
| Same tests, 205 MB input | 2.87 s | 71.06 s |
| Send a 48.6 MB compressed executable, time from submission to script entry | 0.54 s | 17.66 s |
| Large Rust game, cold build with dependencies already downloaded | 126 s | 279 s |
| Same build, only third-party artifacts retained | 28 s | 52 s |
| Same build, one warm in-place edit | 2.21 s | 3.05 s |

The test rows are end-to-end medians over a first submission, repeat and same-size edit. The remote 205 MB case spent 69.50 s before script entry after submission. The last three rows time commands **inside one private job per machine**. A target occupied 4.25 GiB. These observations separate transfer costs from the value of compiled state. They do not establish a speedup for multiple remote agents.

A local simulation for one Rust edit in the large tree estimated about 102 KB of index and new compressed entries versus a 179 MB archive. Independent compression added about 0.26 MB to the cold payload in this example. Measure the real protocol, including scanning and materialization, before choosing more elaborate chunking.

## Operator experience

Proposed first use on a trusted home LAN, with Podly and rootless Podman installed on worker hosts.

```sh
# Server host, once. Choose the LAN interface interactively.
podly cluster init

# On the first worker, paste the command printed by init.
podly worker join odin:7312 --pin '<public-server-fingerprint>'
# Enter the short code at the private prompt. Confirm the worker on Odin.

# On Odin, get a fresh invitation for each additional worker.
podly cluster invite

# On the development host, here also Odin.
podly cluster workers
podly run --cluster
```

`init` starts the server, saves its settings and offers to start a local worker. It prints the first invitation and whether off-host backup is configured. `join` checks the host, asks the operator to approve the local execution profile, saves the identity and starts the worker. Show CPU, memory, scratch, devices, image and network policy before approval. Supply a small safe default profile. A remote development host pairs once in the client role. An ordinary reboot needs no code.

Support a foreground mode and managed user services on Linux. Show whether jobs survive logout, whether boot startup is enabled and how to fix missing prerequisites. `doctor` should diagnose reachability, identity, delegated resource controllers, Podman, storage and backup health without scheduling a job. Never silently open the firewall or relax a sandbox setting.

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

Keep `--dry-run`, worker discovery, explicit resource and image constraints, queue inspection, log following, wait, cancel, drain, dependencies, output selection, cleanup and the terminal dashboard. Give agents stable JSON, plain IDs and raw logs. Return a job ID at acceptance, a resumable log cursor, result manifest, elapsed phases and explicit reasons for waiting. Distinguish a client timeout, a disconnected worker, an exit code and an unavailable artifact. A timed-out wait changes nothing on the worker.

`--collect` fetches verified files into a fresh destination using a temporary sibling and a no-replace install. Allow selected paths and log tails, even on failure. A later `cluster fetch ID` resumes without rerunning the job. An agent can pass a prior output by ID to dependent jobs without downloading and uploading it. A returned executable stays inert until a caller runs it in a sandbox.

## Boundaries and authority

```text
agent in podly run --cluster
      │ project-scoped Unix socket
host client proxy ────────────► Podly server ─── local SQLite and file store
                                     ▲
                outbound authenticated connections, one LAN listener
                      ┌──────────────┴──────────────┐
               worker controller             worker controller
               local journal and spool       local journal and spool
                  │          │                        │
               job A      job B                    job C
             separate rootless containers, each with private writable state
```

Start with one trusted operator and one administrative domain. Trust the participating hosts, controller software and server for correct scheduling and reports. Treat scripts, repositories, file names, artifacts, logs and agent requests as untrusted. A compromised worker can lie about its own results. A compromised server can request jobs within local policy and lie about state. Neither should have an API to run commands on another host outside its sandbox. Container isolation still depends on the kernel, Podman and device drivers.

| Actor | Allowed through the protocol | Excluded |
|---|---|---|
| Local host administrator | Pair, revoke, configure policy, recover, approve deletion | Remote administration by default |
| Agent via proxy | Submit within project quotas, inspect and control permitted jobs, stream authorized files | Admin and worker credentials, arbitrary host paths, generic network proxying |
| Server | Decide assignments, retain metadata and verified bytes | Host shell, Podman API, execution of submitted scripts |
| Worker controller | Pull its grants and inputs, enforce local policy, observe local jobs, upload their results | Other projects' files and cluster administration |
| Job | Its declared inputs, private scratch, outputs and approved devices | Server credentials, controller journal, sibling storage, proxy and runtime sockets |

These are API boundaries. Processes running under the same host account share its privileges. Keep the network-facing server confined to its own data directory and listener, with no access to worker sockets or credentials. Test that confinement explicitly when roles share a host.

The proxy accepts a small typed protocol. The client **inside** the sandbox enumerates and streams its own files. A path in a request must never cause the proxy to open a host file. Scope the socket to the sandbox lifetime and project. Enabling the cluster adds no LAN destinations to the agent allowlist. Keep the [Podman API](https://docs.podman.io/en/latest/markdown/podman-system-service.1.html) entirely outside both agent and job containers.

### Pair once, reconnect automatically

- Generate each host's private key locally. The command copied from the trusted server terminal includes the fingerprint of its public key. Verify the pinned server over TLS before sending a code. A short code alone cannot tell a worker which server it reached.
- Use a random, single-use code such as `A7KM-P3QF` per invitation, five minutes and five total guesses as initial limits. Bind the invitation to role and scope. Prompt privately, keep secrets out of arguments, logs and shell history, throttle globally and invalidate outstanding invitations on restart. See the [short-code safeguards in RFC 8628](https://www.rfc-editor.org/rfc/rfc8628.html#section-5.1).
- Have the operator verify the joining key on both terminals. Atomically consume the invitation and enroll exactly that key after proof of possession. A lost reply can recover only that enrollment. Require a new invitation for a different key.
- Use maintained TLS and certificate libraries, mutual authentication for enrolled hosts, explicit protocol versions, renewal, immediate session revocation and authorization on each operation. Disable [TLS early data](https://www.rfc-editor.org/rfc/rfc8446.html#section-8). Rekeying or revoking a disconnected worker cannot stop a running process. Handle it as unresolved until local evidence arrives.

### One container per job

The controller constructs a fixed launch from a locally approved image digest and policy. Only the script and its data cross into the container. A submitted `.podly` folder cannot select host mounts, entrypoint hooks, runtime flags, image builds or network policy. Prepare toolchains through a separate trusted host action. Advertise the resulting image and architecture so incompatible jobs stay queued with an explanation.

Default to no network, private namespaces, a read-only base, a private writable home and temporary space, dropped capabilities, [no new privileges](https://docs.podman.io/en/latest/markdown/podman-run.1.html), and host security labeling and syscall filters. Enforce CPU, memory, process, scratch, log and output limits locally. Pass only assigned GPU devices through an approved profile. Mark GPU access as an additional trust decision. Reject profiles the host cannot enforce. Start with Linux workers. Defer nested Podman, arbitrary volumes and unrestricted network access.

Keep the current in-container paths for `worktree/`, `input/`, `output/`, `tmp/`, `task.json` and `runtime.json`. Never execute a submitted script to prepare files on the host. Collect after the process tree has exited. Use bounded, descriptor-relative operations that cannot follow a link out of the tree. Reject absolute or escaping paths, collisions, special files, set-ID modes, oversized expansions and unsafe links on upload, staging and collection. Render untrusted terminal text safely while preserving raw streams for explicit retrieval.

## Reuse files without sharing writable builds

1. **Snapshot.** Preserve `--worktree` semantics for tracked changes, new files, ignores, deletions and `--exclude`. Include explicit `--input` files. Hash the bytes actually captured, including same-size edits with old or equal timestamps. A canonical manifest binds paths, types, executable bits, safe relative link targets, sizes and content digests. Detect concurrent changes where possible and report them. A coherent multi-file edit still requires a quiet worktree or a caller-provided snapshot.
2. **Transfer.** Batch offers and missing-file replies. Stream many independently compressed files per connection with bounded parallelism and backpressure. Key by digest of uncompressed bytes. Verify length and digest before durable installation. Scope lookup, deduplication and reads to authorized projects. Knowing a digest grants no read authority. Both hops, client to server and server to worker, skip present bytes. Measure the extra hop when all three machines differ.
3. **Stage.** Materialize exactly the manifest on fast worker-local storage. Use private copies or copy-on-write clones. Never expose a writable hard link into a cache. Pin files while staging. Bound staging bandwidth, scratch and concurrent preparations separately so a long download need not reserve every CPU. Prefer workers that already hold the input when otherwise comparable. Age waiting jobs to avoid starving cold work.
4. **Return.** Use the same mechanism for output files, datasets and binaries. Keep log streaming independent of bulk transfer. Make the deduplication hit rate, wire bytes, queue time, staging, launch, execution and collection observable per job.

**The regression that blocks release.** With two different Rust snapshots, the second build returned the first program with exit status zero. This can happen sequentially with a shared Cargo target, or separate targets and a shared intermediate build directory. Mutual exclusion does not repair stale build decisions. Never adjust timestamps to persuade a particular tool to rebuild.

Start with fresh writable build directories for every job. Share verified immutable content and image layers. This prevents cross-job contamination but leaves the 126–279 second cold build problem open. Treat acceptable edit latency as a separate release decision.

Run two controlled experiments before adding a cache feature.

- **Compiler-managed reuse.** Compare clean builds with a project-selected compiler cache such as sccache, using private outputs. Measure eligible work, misses, linking, cache fill time and cross-worktree reuse. Isolate cache writers by trust domain. A cache writable by arbitrary jobs can poison subsequent builds.
- **Repeated edits in a private workspace.** Compare an explicit, exclusive sequence of edits on one worker with fresh materialization. Apply additions, replacements and deletions by content. Never transfer writable state to another agent. Require a project-defined invalidation contract and reset on uncertainty. A stable path, worktree name or unchanged timestamp alone proves nothing about build validity.

Keep these experiments out of the base protocol. Compare actual binaries, tests and captures with clean builds using known markers and deterministic fixtures. Include non-Rust builds and pure compute jobs. Drop any optimization that can silently change the answer.

## Authority, persistence and the start of a job

Use a single serialized SQLite writer on server-local storage with [WAL](https://www.sqlite.org/wal.html), foreign keys and [FULL synchronization](https://www.sqlite.org/pragma.html#pragma_synchronous). Keep network and file streaming outside transactions. Require storage that honors sync and atomic replacement. Use a separate local SQLite journal per worker with the same durability settings and an exclusive controller lock. After journal loss or rollback, retire the identity and inspect any surviving processes before re-enrollment.

A **generation** identifies one continuous history of server decisions. A normal restart keeps it. A restore or replacement always creates a fresh one. A **worker incarnation** identifies one registered execution environment on a host. Reusing a friendly worker name confers no rights over an old grant.

| Durable record | Minimum content |
|---|---|
| Server identity and members | Cluster ID, fresh generation ID, protocol version, approved keys, roles, scopes and revocations |
| Requests | Generation, principal, request ID, canonical request digest and outcome |
| Jobs and edges | Globally unique ID including origin generation, immutable spec, input manifest, resources, dependencies, replacement links and cancellation intent |
| Grants and reservations | Unique job ID, authorized worker identity and incarnation, grant ID, spec digest, resources and state |
| Files and results | Manifest references, durable pins, exit status, log ranges, publication state, retention and deletion records |
| Worker journal | Trusted generation, local capacity, grant and job description, consumed starts, runtime identity, exit and cleanup evidence, buffered logs, output manifest and receipts |

Generate a request ID once before sending a mutation. Store it durably on the caller side for ambiguous submissions. Commit the decision and reply record together. Repeating the same request returns its prior outcome. Reject a changed body under the same ID. Keep compact deduplication records after cleanup, or reject the entire retired request namespace. Never silently reissue an old request in a new generation.

Use one versioned API with separate permissions for client, worker and local administrative operations. Keep control messages responsive while files stream. Use resumable event subscriptions for status and log following. On a gap, read an authoritative snapshot and continue from its sequence number. Heartbeats guide placement and the display of stale workers. They confer no authority to start, retire or replace a job.

### State transitions

| Step | Decision and durable evidence |
|---|---|
| Accept | After all input bytes are durable, commit the immutable snapshot and queued job. It no longer depends on the submitter's filesystem. |
| Prepare | Choose an eligible worker for staging. A preparation has no authority to start. Obsolete preparations can be discarded. |
| Authorize | In one transaction recheck current worker identity, staged manifest, dependencies, cancellation, available capacity and exclusive devices. Reserve resources and insert the job's only grant. Commit **before** sending it. |
| Consume | The worker validates the exact grant against its current binding and local policy. Atomically reserve locally, save recovery metadata and mark the job ID consumed. Sync **before** the single winning caller may invoke the launcher. |
| Run | A local supervisor owns the process and timeout independently of the network and controller connection. Disable runtime restarts. Report the observed runtime ID, stream sequenced logs and spool locally. |
| Finish | Record exit evidence and prove the entire process tree is gone. Seal outputs and the final log positions locally. Release compute capacity on verified cleanup, account for retained disk separately. |
| Publish | Verify durable output files, then commit one immutable result for the matching grant. Repeat uploads and acknowledgments safely. Success is visible to dependents only at this commit. |

A timeout or lost launcher response can leave **zero** starts or a live process. Only the original winner may issue one launch call. No library retry, container restart or journal replay may issue another. Create and persist the unique runtime name before invocation so a lost response leaves something to inspect. On restart, check the local supervisor, boot identity, Podman account, storage and container identity. If launch or cleanup is uncertain, quarantine the reservation and report `cleanup_unconfirmed`. A missing heartbeat or an empty process listing from the wrong host proves nothing.

Cancellation before authorization rules out a start. After authorization it records intent. The worker serializes cancellation with local consumption, durably refusing an unused grant or stopping and reaping the job. A disconnected worker may continue and finish first. Report the observed outcome. Never promise a remote kill based on a server write.

Keep placement and dependency checks as pure deterministic rules. Enforce CPU, RAM, GPU, scratch, tags, exclusivity and drain on admission. Maintain the existing cycle check and atomic replacement semantics. Explicit resubmission creates a **new ID** only for a provably unstarted queued job or a confirmed terminal non-success. A successful, live, uncertain or unreconciled job cannot be replaced. No automatic job retries. Retransmitting an identical message is safe.

### Files and retention

Write to a bounded temporary file, verify it, sync, install atomically, sync the parent directory, then commit a database reference. Serialize collection of unreferenced files with new pins. A crash can leave an orphan for later cleanup. Missing or corrupt referenced bytes cause a visible error and repair from a verified copy. Never publish partial results as complete.

Pin inputs for queued and active jobs, upstream files needed by downstream jobs, active transfers and backups. Workers retain the recovery record and result independently after server acknowledgment until explicit cleanup or confirmed off-host protection under the retention policy. Default to explicit cleanup for unprotected results. Preserve consumed-ID and deletion records across cleanup. Show where copies exist, what is protected, and the oldest unprotected result.

Bound the offline spool. Reserve space for journal and exit records, reject new work before exhaustion, and enforce per-job limits without waiting for a network connection. Report truncation or failed output capture explicitly. If durable state cannot be written, stop admissions and leave the outcome uncertain. Never discard the only unprotected result to admit another job.

## Replacing the server while jobs run

**Recovery means reconnecting to the original process or retrieving its retained result.** There is no process migration. When the server machine is also a worker, losing that machine can lose its local jobs. A separate worker needs no contact with the server to finish an authorized run.

### Three cases

| Event | Operator action | Expected behavior |
|---|---|---|
| Server process stops, current disk intact | Restart Podly against the same exclusive data directory | Same generation. Workers reconnect, replay reports and missing files, and continue. No worker restarts. |
| Planned move to a different machine | Stop new submissions, let queued work start if desired, freeze grants, take a verified backup and disable the old service | Running jobs continue through the replacement procedure. Remaining queued jobs are frozen. |
| Server machine or disk lost | Isolate the old authority, recover on a new host with the latest backup or directly from workers | Reattach surviving runs under their original IDs. Recover retained results. History can have gaps. |

A restored snapshot, even from five seconds ago, uses the replacement procedure. Running two writable copies or rolling back a live database in place breaks the assumptions. The software should make the supported path easy and flag unexpected host or storage identity changes.

### Replacement runbook

1. **Fence the old server.** Ensure it cannot accept clients or issue grants now or after reboot. Power it off and control restart, or isolate its network and disable its service. Retire its credentials and data directory before reconnecting it. A higher generation number, new DNS entry or failed ping cannot fence a machine. If unsure, permit only isolated, read-only inspection of saved data. No promotion.
2. **Start recovery on the new host.** Create a fresh authority, generation and keys. Load a verified backup into an isolated import area if available. Never activate restored credentials, invitations, queues or pending commands. With no backup, use the operator-approved surviving workers as the source of records.
3. **Reconnect each surviving controller.** Use a new invitation and pin. On the worker host, pause admission, serialize with any in-flight launch, durably retire the old binding and discard delayed grants before enabling the new connection. Keep local supervisors alive. Verify continuity against the previous worker key when available. Without a trusted roster, require explicit local operator identification and mark the provenance of recovered history.
4. **Reconcile before admitting work.** Exchange an inventory of grants, consumed IDs, local runtime observations, cancellation and cleanup evidence, retained results and deletion records. Match by original job ID, grant, worker key and spec digest. Reserve capacity for surviving runs first. Resume logs by offset and upload only missing verified files. Lost acknowledgments or a crash during import must be safe to replay.
5. **Review and resume.** Display attached jobs, retrievable results, incomplete history, missing workers, conflicts and disk usage. Reapprove project access and reconnect clients. Resume scheduling fresh IDs only on reconciled workers. Late workers must go through the same barrier. Keep unresolved records visible through subsequent replacements.

```sh
# On the replacement host, after isolation of the old server
podly cluster recover --from /media/backup/podly
# Alternative when the server disk and backup are both gone
podly cluster recover --from-workers

# On each surviving worker, using its existing journal and a fresh invitation
podly worker reconnect freya:7312 --pin '<new-public-server-fingerprint>'

# On the replacement host
podly cluster recovery-status
podly cluster resume
```

### The rule that makes stale backups safe

**A replacement may observe, request cancellation and accept results for an inherited ID. It can never grant it a start.** Enforce this in the scheduler, storage constraints and worker admission. Apply it transitively across repeated recoveries. An old grant might be in transit or waiting on a disconnected worker. The job could still start until the worker has retired that binding and accounted for any launch in progress.

Consider a backup recording job J as queued. The old server then commits a grant for W, W starts J, and the server dies before the start report arrives. The replacement imports J as frozen. W reports the original grant and process, so the replacement attaches to J. If W finished while disconnected, it republishes the result. If W never reports, J remains unresolved. The same rules cover a grant lost before delivery.

| Evidence | What the replacement can safely do |
|---|---|
| Live process on a verified worker | Monitor, request cancellation, collect the eventual result, account for resources |
| Finished during outage, worker still has the files | Restore the original ID, status, logs and verified files even if the backup predates submission |
| Retained result only in a backup | Report the backup timestamp and verify content. Quarantine until the operator resolves access and any later deletion. |
| Backup says queued, no positive evidence of current state | Show frozen. Never infer that the job did not run. |
| Complete, trusted cutover evidence that a job could never start | Offer explicit submission under a new ID with intact inputs and reviewed dependencies |
| Worker absent, journal rolled back, conflicting reports, or output missing everywhere | Keep uncertainty or loss explicit. Never synthesize success or retry. |

A safe first version can require a planned, quiesced export proving no grant for the new-ID option. In disaster recovery, absence from a partial inventory is insufficient. Never automatically rebuild dependency graphs from incomplete history or redirect old waiters to a new job. Show unresolved cancellation requests and require confirmation before sending recovered commands. Reattachment without a backup cannot recover jobs only known to the server, the full client request history, or an authoritative list of missing workers.

### Backup without another service

Offer scheduled encrypted exports to an operator-selected independent disk or backup destination. Use the [SQLite online backup API](https://www.sqlite.org/backup.html), protect files from collection while taking the snapshot, enumerate and pin its file graph, then copy and verify the referenced bytes. Publish a complete backup manifest last. Preserve the last verified backup through interrupted updates. Use established authenticated encryption and store recovery material separately from the server. Test a restore on another host.

Show the time and scope of the last verified backup. A second copy on the same physical machine provides no protection against losing that machine. Acknowledge submissions on local durable commit for latency. **There is a real window of potential loss** for queued jobs between exports. If zero loss of acknowledged submissions becomes a requirement, revisit synchronous replication and its availability cost.

## Confidence plan

Retain an executable TLA+ specification, exhaustive counterexample searches with TLC, and implementation trace replay. Add machine-checked inductive proofs for the core safety rules using [TLAPS](https://proofs.tlapl.us/doc/web/content/Home.html). Write the first proof and failure traces before settling the database schema. Use separate small models with explicit contracts and a composed model to check their interactions.

### Proof obligations

| Model | Required property | Deliberately break it in a test |
|---|---|---|
| Requests and grants | One committed outcome per request, one immutable worker binding per job, no start after pre-grant cancellation | Send grant before commit, then crash |
| Launch and cleanup | At most one launch per ID across all workers, no release while descendants may remain | Allow a second launcher after lost acknowledgment or release on timeout |
| Replacement | Imported jobs never gain start authority, local cutover rejects earlier messages, repeated imports preserve results | Restore a stale queue as runnable or accept an old grant after reconnect |
| Placement and dependencies | Reservations fit, exclusive devices never overlap, no dependency cycles, replacements cannot undo success | Skip the capacity recheck when two grants race for the last GPU or accept a cyclic replacement |
| Files and backups | Visible complete results reference durable bytes, pinned files survive collection, incomplete backups cannot be promoted | Drop the final transfer pin before publication |
| Enrollment and access | An invitation binds at most one key and role, revoked sessions lose authority, project boundaries hold | Separate checking from consuming an invitation in racing joins or accept a stale session after revocation |

**Start with an unbounded safety theorem.** For every job ID, the number of external launch events in the entire execution history is at most one. Model history separately from what a restored database remembers. The intended inductive argument is short.

1. Only the origin generation may grant the ID. Its single durable decision binds one worker. A replacement cannot mint another grant for it.
2. Only that worker can consume the grant. A synchronized, durable transition from unused to consumed gives exactly one live caller permission for one launcher invocation. Crashes may destroy that permission.
3. No action recreates permission. This includes reconnect, cancellation, pruning, a stale backup, a second recovery and repeated network delivery.

Prove these lemmas for arbitrary jobs, workers and generations. Then prove the concrete protocol refines the abstract transitions, including intermediate crash states. Next prioritize request uniqueness, cancellation, cleanup and file publication. Record any unproved obligation explicitly. No proof should assume that delivery implies execution or that an unanswered launch failed.

For the first refinement, use the following correspondence. Keep the launch permission in volatile model state so a restart cannot reconstruct it from the durable record.

| Abstract action | Observable implementation boundary | Required crash test |
|---|---|---|
| Grant | Commit the unique server grant row | Before commit, no message has escaped. After commit, a repeat can name only the same worker. |
| Consume | Commit a unique worker row keyed by the full job ID | Kill the winner after commit, before launch. Replay the grant and witness zero starts. |
| Launch | Spend the volatile permission at the external invocation | Lose its response, restart the controller and witness at most one start. |
| Adopt | Commit a verified inherited record with dispatch disabled | Interrupt every import step and repeat from a backup predating the grant. |

The trusted assumptions include a single unforked authority per generation, correct fencing, non-cloned worker identities and durable journals, storage honoring sync, faithful runtime observations, a single invocation starting at most one container, and correct authentication. Make these assumptions visible in the operator guide and test their failure modes. The proofs cover the specified protocol. SQLite, Rust, TLS, Podman, kernel behavior and operator actions still need separate evidence.

TLC should explore dropped, duplicated, reordered and delayed messages, independent crashes at every persistence boundary, queued snapshots older than grants, overlapping cancellation, and two successive replacements. Require a counterexample for every deliberately weakened rule above. Check progress separately under eventual connectivity, stable storage, fair service, sufficient capacity and terminating jobs. Permanent partitions may legitimately leave work unresolved.

### From the model to the running product

- **Every change.** Map each model action to a production Rust decision, SQL transaction or launcher boundary. Keep the scheduler free of clocks and I/O. Compare generated transition sequences with the real decision functions and a temporary SQLite database. Replay model traces in Rust and check recorded implementation traces against allowed model steps. Preserve minimized counterexamples as tests. Run the proofs, bounded checks, negative controls, formatting, linting and workspace tests in CI.
- **Persistence and protocol.** Inject failures before and after commit, file sync, rename, launch, publication, acknowledgment, pruning and cutover. Kill and restart real processes. Include disk full, partial uploads, malformed frames, version mismatches, concurrent requests with conflicting bodies, interrupted upgrades and backward clock jumps. Fuzz manifest, path, log and protocol parsers. Test that corrupted state fails closed.
- **Real containment.** Use disposable Linux hosts with rootless Podman. Verify actual mounts, network reachability, device access, resource enforcement, descendant cleanup, logout and reboot behavior. Check that a repository cannot acquire host credentials or modify a sibling, and a project cannot fetch another project's file by digest. Test simultaneous pairing, expiration, revocation and unauthorized proxy requests. Include a real GPU run on supported hardware.
- **Multi-machine recovery.** Use independent VMs for the server, replacement and at least two workers. Partition links, power off hosts and restore stale backups. Count actual launcher and script-entry events with a test harness outside the server database. Validate output markers and digests independently. Repeat with no backup, one missing worker, a job ending offline, lost publish acknowledgments, a late old grant, a second takeover and an attempted restart of the isolated old service.
- **Soak and review.** Run mixed short and long jobs for at least 24 hours through reconnects and storage pressure. Track leaks, stalled transfers, lost logs, idle CPU, fairness and unexplained reservations. Review the failure model, privilege boundaries and recovery procedure independently before release. Record tool versions, model bounds, seeds, host configuration and results with the release candidate.

### Performance gates

Use a reproducible public or synthetic fixture suite independent of the example repository. Repeat the original local and Wi-Fi comparisons with small scripts, many small files, large assets, Rust and C++ builds, a headless capture, a prebuilt executable and large returned outputs. Compare one and four agents against local worktrees on the same machines. Include cold, identical, same-length edit, rename, deletion and changed binary cases.

Proposed initial targets, subject to calibration on the two hosts, are below.

| Check | Evidence to require |
|---|---|
| Correctness | Every expected marker, output and exit status matches the clean reference across all cache states. Zero duplicate starts. |
| Bytes | Zero repeated file payload for a warm identical snapshot or binary. Under 1 MB per hop for the small source edit in the 205 MB fixture, including metadata. |
| Interactive latency | Median under 3 s and p95 under 5 s for warm remote submission through collection of the tiny test on the large tree, idle worker, at least 30 runs. |
| Throughput | Show time to all four correct answers, CPU-seconds, peak RAM, scratch use and transferred bytes for local and distributed agents. Demonstrate a worthwhile improvement on the intended workloads before recommending remote builds. |
| Compute | A long offline job finishes on its original worker. Reconnecting publishes one result even after interrupted transfers. Reusing the executable incurs no repeat payload on a warm worker. |

Report cold launch and file scanning separately. Publish regressions as well as wins. If repeated clean compilations dominate, decide whether a proven compiler cache or private persistent workspace is worth its additional guarantees before calling the game development workflow ready.

## What to keep and what to retire

| Keep or adapt | Retire from the active design |
|---|---|
| Standalone sandbox, CLI conventions, project trust checks and image tooling | Cluster mailbox mount, NFS setup, shared UID assumptions and mailbox polling |
| Pure scheduling rules, resource accounting, dependency and cancellation semantics | Distributed revision retries, schedule reconstruction on every peer and shared-file coordination |
| Local supervisor, process-tree cleanup evidence and conservative worker death rules, revalidated for per-job containers | Long-lived shared job container, arbitrary shared writable caches and implicit host volume inheritance |
| TLA+ models for applicable invariants, mutation checks, Rust trace replay and real-host test infrastructure | Mailbox-specific database models, share probes and NFS VM matrix once the new path replaces them |
| One Rust distribution and a bundled local SQLite dependency | `crates/podly-db`, its workspace and release wiring, `podly db`, old storage commands and their guides |

Use the archived [scheduler design](internals.md) and [verification inventory](../verification/README.md) as sources of properties to port. Track each property as retained, replaced with evidence, or obsolete with a reason. Remove stale examples, packaging, CI and agent instructions in the same change as each retired component. The archive remains available for independent database work.

**Migration boundary.** Drain the old mailbox with matching old binaries, export needed logs and results, stop its workers and preserve the mailbox separately. Start a fresh cluster and pair hosts. The new program should reject old mailbox configuration with migration guidance. No automatic conversion of running mailbox jobs or simultaneous operation against the old storage. Recovery above applies to jobs launched by the new protocol.

## Implementation order

1. **Specify the smallest useful system.** Model two workers, two successive servers, one job, one cancellation and one stale backup. Check the failure trace above, break the safeguards deliberately, then prove the general at-most-once theorem. Write the state and evidence mapping before adding transport features.
2. **Build the recovery demonstration.** In disposable hosts, pair one worker, run a long marker-producing script in a real sandbox, kill the server after authorization and adopt the process on another host. Repeat with completion offline and with a stale backup. Require a single witnessed start and byte-identical results. No shared filesystem.
3. **Replace the old cluster.** Port pure decisions, resource and dependency rules, approved execution profiles, proxy, CLI, verified transfers, log cursors and collection. Remove the obsolete components. Keep the standalone sandbox usable at each step.
4. **Harden and measure.** Add scheduled backup, retention, failure injection, fleet tests, recovery drills, performance fixtures and cache experiments. Run the gates above in a clean checkout, test installation and packaging, then write the new operator and agent guides against the actual command tree.

For a fresh working session, start at step 1. The central design question to settle first is whether the conservative recovery contract is sufficient. It preserves surviving work and makes uncertain history visible. Seamless automatic failover, guaranteed survival of every queued submission and transparent reuse of arbitrary build directories are outside this proposal.
