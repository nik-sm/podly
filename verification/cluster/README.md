# The cluster protocol

The rules of the [cluster](../../docs/cluster-design.md) for starting a job at most once.

- [Cluster.tla](Cluster.tla) models the steps that can change permission to start a job or report an outcome. TLC visits all states of a small cluster: two workers, two servers one after the other, one job, one cancellation and an old copy of the job list. The script also checks that TLC finds a counterexample for each fault.
- [src/cluster](../../src/cluster/mod.rs) is the real code. [Its tests](../../src/cluster/tests.rs) take it through the same cluster, with real SQLite databases, and must find exactly as many states and transitions. Both read the numbers in [states.txt](states.txt).
- [Supply.tla](Supply.tla) models several jobs that depend on each other. [Its test](../../src/cluster/serve/supply.rs) compares every transition of the real server with the model. See [below](#several-jobs).
- [The crash tests](../../tests/cluster.rs) run real processes and containers, and kill them at each step and at random moments. Each script adds a line to a file that Podly does not know. So the tests can compare what Podly says with what really happened.
- `cargo mutants` changes one expression at a time in the [configured modules](../../.cargo/mutants.toml). The default selection covers storage, scheduling, transfer helpers and the core protocol. The process tests cover worker supervision and request handling.

```sh
./verification/check.sh                # all cluster models
cargo test --locked --lib cluster::    # the rules in Rust
cargo test --release --locked --lib serve::supply -- --ignored --test-threads=1    # more jobs and workers
cargo test --locked --test cluster -- --ignored --test-threads=2    # the crash tests. They need rootless Podman and `podly build`,
                                                    # or another image in PODLY_TEST_IMAGE
cargo mutants -j 4                     # do the tests notice mistakes? Install with `cargo install --locked cargo-mutants`
```

If you change a rule, change the model first. TLC then reports the new number of states.

## Promises

| Name | Promise |
|---|---|
| `Once` | A job starts at most once, on all workers together |
| `Over` | Once a server shows how a job ended, nothing of the job runs, and it never starts again |
| `Never` | A job shown as "not started" never ran and never will |
| `Honest` | A job shown as succeeded did succeed |
| `Agree` | No two servers show different ends of one job |
| `Final` | A server never takes back an end that it has shown |
| `Certain` | If every worker has joined a new server and none has a job of the old one, that job has not started |

"Failed" promises less. After a crash or a power failure it can mean that the job never ran, or that it succeeded and the proof is lost.

## Rules

| Rule | Without it | Shortest example |
|---|---|---|
| A retry names its original server | Second start | `retarget` |
| Only the server that accepted a job can grant it | Second start | `adopt`, 15 steps |
| A job is granted once, even if nobody answers | Second start | `regrant`, 13 |
| The grant is on disk before the server sends it | Second start | `sendFirst`, 11 |
| The journal entry is on disk before the worker launches the job | Second start | `startFirst`, 10 |
| The permission to launch is only in memory. A restarted worker does not get it back | Second start | `relaunch`, 10 |
| A worker reports an end only when no launcher and no process is left | A job runs after its end | `concludeEarly`, 9 |
| "Not started" needs proof. An empty process list is no proof | A false "not started" | `guess`, 11 |
| Only the server that accepted a job can cancel it for good | A false "not started" | `cancelFinal`, 10 |
| A late report never replaces a result | A result disappears | `overwrite`, 10 |

## Assumptions

1. A folder of a server or worker can be lost at any time. **It never returns to an older state, and is never used twice.** A restored backup, a copied folder and a virtual machine snapshot all break this, and a job can then start twice (`oldServer`, `oldWorker`). For the same reason, cleanup deletes files but never the record of a job.
2. What is committed survives a power failure. So the server and the workers refuse to keep their records on a network file system.
3. Random IDs and tokens are unique, and nobody can guess a token.
4. One `podman run` starts at most one container, and Podman never restarts it.
5. A lock is free only when all processes that inherited it have ended. After `podman rm --force`, `podman container exists` is right.
6. `podman run` returns exit code 0 only if the script did.

**Not assumed:** that an old server has stopped, that messages arrive, or that clocks are right.

## From the model to the code

| Model | Code |
|---|---|
| `origin` | `Job::server`. Every record names the server that accepted the job |
| `rows`, `copies` | The table `jobs` of a server, and of a worker's copy of the list |
| `grants` | The scheduler sends assignments through `Server::held` after `Server::assign` or `Server::assign_build` commits |
| `said` | The records in a worker's journal. `Server::learn` adds them to the list, if the worker proves that it had the job |
| `Read` | `Server::learn` with a record from a copy. It does not say how a job ended |
| `key` | The digest of the worker's token. `Journal::join` makes a token, and `Journal::joined` puts it to use |
| `jobs`, `permit` | The table `jobs` of the journal, and the `Permit` that `Journal::accept` returns |
| `flight`, `proc` | The lock on the job's folder, held by the helper and by Podman, and then the container |
| `Conclude` | `Containers::look` returns a `Gone` if the lock is free and the container is gone. Only that allows `Journal::finish` |
| `starts` | The witness of the crash tests |

## Several jobs

[Supply.tla](Supply.tla) covers dependencies, replacement, cancellation, worker removal and rejoining, delivery, cleanup and a server that loses its disk. TLC and the Rust test explore five setups.

| Setup | Jobs | Workers | What can happen besides submitting, replacing, canceling and running jobs |
|---|---|---|---|
| `small` | 2 | 1 | Files travel, workers leave and rejoin, the server loses its disk |
| `plain` | 4 | 1 | Nothing |
| `workers` | 3 | 2 | Workers leave and rejoin |
| `files` | 3 | 1 | Files travel, cleanup deletes them, workers leave and rejoin |
| `lost` | 3 | 1 | Workers leave and rejoin, the server loses its disk |

The Rust test sends each request to the real server code in each state. A refused request must change nothing. Both sides sort all transitions and compute a digest. [states.txt](states.txt) contains the digests. So the server cannot allow a step that the model forbids, or refuse a step that the model allows.

TLC checks these properties.

| Name | Promise |
|---|---|
| `Fed` | Every producer of a started job has succeeded |
| `Kept` | Cleanup keeps the files of a producer until the jobs that got them have ended |
| `Fresh` | No new job uses a producer from a removed registration. A new server starts no job of the old one |
| `NoLoop` | No job waits for itself |
| `WayOut` | Somebody can unblock every blocked job by replacing its blocker, at once or after the blocker ends |
| `Clear` | A job that is not blocked waits for something that can still happen |

If a rule changes, change the model first and run `check.sh`. The script prints the new line for `states.txt`. If the Rust test then disagrees, set `SUPPLY_LINES` to a folder. The test writes its transitions there, one per line. `graph.py` prints the transitions of the model in the same form.

The test covers the decisions of the server for small numbers of jobs. The crash tests and virtual machines cover timing, the network, file contents and the worker.

## Other models and tests

The cluster check also runs the following models and verifies counterexamples with selected rules disabled. No test compares these models with the code step by step.

| Model | Rules |
|---|---|
| [Depends](Depends.tla) | Dependencies, replacement, queue order and recovery |
| [Membership](Membership.tla) | Recovery after worker removal, renaming and name reuse |
| [Batch](Batch.tla) | Cancellation before launch in both orders of a mixed reply, including an error while processing a grant |
| [Producers](Producers.tla) | Resolved producers, project identity and lost dependencies after server replacement |
| [Delivery](Delivery.tla) | Final log bytes, unreadable results, durable files, cleanup, submission retries and lost delivery acknowledgements |
| [Rejoin](Rejoin.tla) | Offline removal, lost job replacement, cancellation across a server restart, refusal of an unseen assignment and eventual termination after reconnection |
| [Recovery](Recovery.tla) | Former assignments, partial journal reports, temporary packing failures and lost results |
| [Replay](Replay.tla) | Alternating live updates and history when both queues have records and replies arrive |
| [Retire](Retire.tla) | Acknowledged result folders, interrupted deletion and redelivery after a worker restart |
| [Placement](Placement.tla) | Worker capacity, GPU allocation and backfilling around one protected job |
| [Affinity](Affinity.tla) | Bounded preference for the previous build worker |
| [Workspace](Workspace.tla) | Serial builds across recovery and per-worker reuse after normal exits or missing outputs |
| [Drain](Drain.tla) | Assignments in transit, late reports, refusal without a supervisor, separate termination, result delivery, confirmation and explicit restart |
| [Volume](Volume.tla) | Shared volume identity, enabling sharing after submission, interrupted preparation and mount changes before launch |
| [Reclaim](Reclaim.tla) | Cleanup commits, interrupted deletion, log visibility, shared files, cleanup of images during a submission and new uploads after restart |

The [SharedOutput model](SharedOutput.tla) checks the decision to report success during one worker process. A periodic scan can finish after the command exits. The worker waits for the pending scan and remembers any excess. A periodic read error leaves the final check responsible for the decision. The final check must read the original volume and find the output within the limit. The model assumes a stable job directory after exit. A worker crash can lose an observation held only in memory. The restarted worker checks the original directory again before reporting success.

The volume model assumes the mount stays stable while Podman creates the container. The models use small clusters and abstract file contents. The [virtual machines](../machines/test.py) exercise real transfers, network storage, services, reboots, power loss and disconnection. A virtual power failure cannot reproduce every physical disk failure.

### Replacement of a lost job

The server can assign replacement B while worker Oak is offline. Original job A might still start or finish on Oak before Oak receives the cancellation. A successor server may have only a copy of the queue from before the assignment. The server records cancellation of A in the same transaction as B, even when the server has no record of Oak yet. The server sends the cancellation when Oak reports the open job or asks for the undelivered assignment. After synchronization the worker refuses any new launch of A and stops a running A. A completed A keeps the recorded outcome.

\`Rejoin.tla\` checks that a restart preserves cancellation and that A eventually stops after Oak rejoins. The progress check assumes that communication resumes and Podman can stop the container. The model allows A and B to overlap while Oak is disconnected. The model does not guarantee immediate remote cancellation.

### Regression tests for recovery

| What can go wrong | Model fault | Rust test in [the process suite](../../tests/cluster.rs) |
|---|---|---|
| A later job takes reserved resources or a workspace, or a busy GPU blocks independent builds | Placement `bypass`, `workspace`, `drain` | [The GPU reservation test](../../src/cluster/serve/tests.rs) |
| Changing an earlier job hides an unfinished job on the next page | Depends `offset` | [The queue pagination test](../../src/cluster/serve/tests.rs) |
| A job leaves an unreadable build that blocks cache eviction | Workspace `scan` | [The cache trimming test](../../src/cluster/work/cache.rs) |
| A worker rejoins between lookup and selection in `wait --any` | Delivery `rejoin` | [The wait test](../../src/cluster/cli/inspect.rs) |
| A sandbox mount and the host checkout use separate keys | Workspace `mount` | `host_and_sandbox_builds_share_each_checkout_but_keep_subdirectories_separate` |
| A returning build no longer has the latest grant and another build starts | Workspace `rejoin`, `journal` | `a_returning_build_blocks_new_grants_even_after_another_worker_finished_a_build` and [the grant tests](../../src/cluster/workspace.rs) |
| An incomplete journal changes registration before sending details | Workspace `membership` | [The partial recovery test](../../src/cluster/serve/tests.rs) |
| A restart loses report times and permits immediate removal | Rejoin `restart` | `a_server_restart_guards_existing_registrations_and_a_new_report_extends_the_guard` |
| The server removes a worker with a recent report | Rejoin `online` | `a_job_is_lost_if_its_worker_is_gone_for_good` |
| An earlier grant starts a canceled job | Batch `early` | `a_mixed_reply_cancels_preparation_before_launch_in_either_order` |
| A successor reports a false dependency failure or follows the wrong edges during replacement | Producers `traverse`, `cycle`, `canceled` | `a_successor_uses_the_recorded_producer_and_waits_for_the_surviving_job` |
| A copied job loses the project identity | Producers `project` | `an_indirect_copy_allows_replacement_only_in_the_original_project` |
| A removed worker’s success still allows new grants | Membership `bare`, `wait`, `rejoin`, `name` | `removal_blocks_both_kinds_of_dependencies_even_after_rejoin_until_explicit_replacement` |
| A replacement redirects an assigned consumer, or a delayed report bypasses removal | Membership `retarget`, `late` | [The removal test](../../src/cluster/tests.rs) |
| A rejoined worker reuses an invalidated build | Workspace `removed` | `private_workspaces_reuse_failed_builds_and_validate_the_saved_sources` |
| A canceled or timed-out build leaves files for the next job | Workspace `interrupted` | `interrupted_builds_leave_no_reusable_files` |
| A log prefix looks complete or grows after cleanup | Delivery `prefix`, `deleted`, `append` | `cleanup_after_worker_removal_is_final_even_if_the_worker_returns` |
| A power cut loses the only copy of finished output or logs | Delivery `unsynced` | [The virtual machine delivery test](../machines/test.py) |
| A server acknowledges a file whose name disappears on power loss | Delivery `dedup` | [The directory sync test](../../src/cluster/serve/tests.rs) |
| Recovery accepts missing files or streams after success | Delivery `required`, `log` | `recovery_reports_missing_results_and_logs_after_success` |
| A job replaces the output directory with a file or link | Delivery `root` | `collect_reports_an_invalid_output_directory` |
| A worker silently drops unreadable results | Delivery `empty` | `files_travel_with_a_job_and_back` |
| Cleanup races the last upload | Delivery `early`, `redeliver` | `cleanup_skips_unfinished_delivery_and_a_lost_ack_never_recreates_cleaned_results` |
| A submission retry restores cleaned inputs | Delivery `retry` | `retry_advice_is_only_for_a_lost_reply_and_names_the_original_server` |
| A worker starts a replaced job after receiving cancellation | Rejoin `launch` | `replacing_a_lost_job_stops_the_original_when_its_worker_rejoins` |
| The successor has only a queue entry when the operator replaces a lost job | Rejoin `stale` | `a_replacement_cancels_an_assignment_missing_from_a_recovered_queue` |
| The worker delivers files to a successor and returns to the original server | Recovery `origin` | `the_original_server_knows_when_another_server_received_the_results` |
| A packing failure briefly hides a pending delivery | Recovery `hidden` | `a_temporary_packing_error_does_not_report_lost_results` |
| History delays new outcomes or the worker sends logs before reporting a job | Replay `historyFirst`, `liveFirst`, Recovery `ahead` | `a_restarting_worker_reports_pending_output_before_replaying_history` |
| A worker sends a partially deleted result after a crash | Retire `inPlace`, `unsynced`, `startup` | `a_worker_never_sends_partially_deleted_results` |
| A failed deletion after delivery keeps the worker from stopping | Retire `hold` | `a_failed_removal_after_delivery_does_not_block_drain` |
| Restart forgets cleanup or needs an already deleted manifest | Reclaim `forget`, `manifest`, `shared` | `cleanup_never_reports_a_confirmed_skip_after_losing_the_reply` |
| A live file keeps a worker’s partial upload with the same digest after restart | Reclaim `duplicate` | [The duplicate upload test](../../src/cluster/files.rs) |
| A deleted log appears to be complete | Reclaim `logs` | `interrupted_log_cleanup_never_exposes_a_partial_pair_of_streams` |
| A queued job gains shared storage without a limit | Volume `upgrade` | `enabling_shared_storage_applies_only_to_new_jobs` |
| The worker checks a surviving job against a different volume | SharedOutput `wrongVolume` | `a_surviving_job_uses_its_original_shared_volume_for_the_final_check` |
| A short job exceeds the limit between periodic scans | SharedOutput `skip` | `shared_output_limits_apply_to_new_jobs_even_after_a_server_restart` |
| Stop overlooks an assignment that the worker never received | Drain `localOnly` | `stop_reconciles_an_assignment_that_never_reached_the_journal` |

The [volume tests](../../src/cluster/volume.rs) exercise both orders of periodic scan processing and job exit. The tests use real files and directories for an empty output, the exact limit, an excess of one byte and a missing directory.
