# Job scripts and task.json

This page describes how to write, submit and check a job. `podly cluster submit --help` lists all options. `podly commands --json` lists all commands.
JSON fields and environment variables use the word "task" for a job.

## Quick start

```sh
podly cluster workers --json                                          # list the workers
podly cluster submit --dry-run --json --cmd 'echo ready'              # check that a worker could run it
id=$(podly cluster submit --quiet --cmd 'echo ready > output/note')   # prints only the ID
podly cluster wait "$id" --timeout 10m --json                         # blocks, then prints the result and output_directory
```

An empty directory becomes a mailbox when the first worker starts. Until then, `podly cluster workers --json` exits with code 1, explains the problem on stderr and leaves stdout empty. An initialized mailbox with no visible workers returns `[]` and exits with code 0.

Exit codes of `wait` and `submit --wait`:

| Code | Meaning |
|---|---|
| 0 | Succeeded |
| 1 | Failed or timed out. For `submit`, also if no machine matches |
| 2 | Canceled or `replaced`, or its worker is lost, crashed or `cleanup_unconfirmed`. Also an invalid option |
| 3 | The job was not visible (`task_not_visible`) or the mailbox was not readable (`mailbox_unreadable`) for 60 seconds. If the mailbox folder does not exist or is from v0.3.0, `wait` exits immediately |
| 4 | No live worker could run it for 60 seconds (`no_worker`). It stays queued |
| 5 | An upstream job did not succeed (`blocked`). The job stays in the queue. Resubmit the upstream job or cancel this job |
| 124 | Your `--timeout` expired. The job continues |

After an error, look at `podly cluster status ID --json` before you submit again. After 4, 5 or 124 the job still exists.

`wait` also exits with 2 or 4 if an upstream job is lost or no worker can run an upstream job. If you wait for several jobs, 4 and 5 mean that none of the unfinished jobs can start without your help.

## The script

Any script works if its first line names a program in the worker's image, such as `#!/usr/bin/env python3`.
Without a shebang line, it runs in Bash. `--cmd` takes a Bash command instead of a script, and runs it with `set -euo pipefail`.

It starts in a new folder on the worker's local disk. Every job sees its own folder as `/podly-scratch/job`, so that build tools can reuse earlier work. With `--nested-podman`, the path is different in every job.

```text
run.sh        your script, always under this name
worktree/     a copy of the git folder you passed with --worktree
input/        copies of what you passed with --input
output/       files written here are copied back
data/         copies of what you named with --shared-data
tmp/          the same as /tmp, private to this job
task.json     the job as submitted
runtime.json  worker, cpus, ram_gb, gpus, exclusive, started_utc
```

| Variable | Value |
|---|---|
| `PODLY_TASK_ID` | The job's ID |
| `PODLY_CPUS`, `PODLY_RAM_GB` | The CPUs and RAM it reserved |
| `CUDA_VISIBLE_DEVICES` | Its GPUs, such as `0,1`. Empty without `--gpus` |
| `CUDA_DEVICE_ORDER` | `PCI_BUS_ID`, so that numbers match `nvidia-smi` |
| `TMPDIR` | `/tmp` |

Jobs also get the variables from the worker's `env.txt`. Variables from `--env` override all of these, so do not use the names above.

```sh
#!/usr/bin/env bash
set -euo pipefail
my-tool --threads "$PODLY_CPUS" --config input/config.json --data data/datasets/my-data --out output/
```

**Outputs.** If the script exits by itself, all files in `output/` are copied back, whatever the exit code. Empty folders are not copied.
Links are copied as links, so write the files themselves to `output/`.
If a file cannot be read or its name is not UTF-8, the other files are copied, the job fails and the file stays on the worker.
With `--require-output FILE`, the job fails if that file is missing.

**Files of upstream jobs.** `--after ID/FILE` copies the file or folder `FILE` from the `output/` of job `ID` to `input/`. `FILE` is relative to `output/`, as in `output_files`. If job `ID` succeeded without writing `FILE`, the downstream job fails.

**Your project.** A job cannot access the folder from which you submitted it. `--worktree DIR` copies a folder of a git repository, as it is on disk, to `worktree/`. The copy includes uncommitted and new files. The copy excludes deleted files, ignored files, `.git` and every `--exclude PATH`. Links are copied as links. All files get new modification times.

**Inputs.** `--input PATH` copies a file or folder to `input/`. Links are replaced by the files they point to. Each input needs a different name.

**Shared data.** `--shared-data PATH` copies a dataset, relative to the worker's shared data folder, to `data/`. The copy counts against the time limit and the scratch disk.
To read a large dataset without copying it, use the path `/shared-data`, and select workers that have it with `--worker` or `--tag`.

**Background processes.** End the script with `wait`. Processes still running 30 seconds after the script exits are stopped, and the result has a warning.

**Stopping.** On cancellation or at the time limit, the script receives `SIGTERM`, and `SIGKILL` 15 seconds later. Its outputs stay on the worker. `podly cluster status ID` shows how to get them.
[Stop a job](jobs.md#5-stop-a-job) describes the effect in each state.

**Limits.** Reservations decide which jobs fit on a machine. They are not enforced. A job that uses more RAM than it reserved can cause other jobs to fail.

**Isolation.** Jobs on a machine can read each other's files in the scratch folder. They cannot access the mailbox. They cannot access each other's processes, except with `--nested-podman`.

### Share a build cache

Jobs can share a folder on a volume of the worker, such as the target folder of Cargo. Create `.podly/volumes.txt` with `target:/home/dev/target` and `.podly/env.txt` with `CARGO_TARGET_DIR=/home/dev/target` in the project of the worker, then restart the worker.

**Jobs that build at the same time can get the program of another job, without an error.** Cargo compares file times. If job B is unpacked before job A builds, Cargo treats the files of job B as already built and keeps the program of job A. Another job can also replace a program in the shared folder before you run it. Therefore take a lock, make your files newer than the last build, and copy the program before you release the lock:

```sh
cd worktree
exec 9>"$CARGO_TARGET_DIR/lock" && flock 9     # one build at a time on this worker
find . -type f -exec touch {} +                # newer than the last build
cargo build
cp "$CARGO_TARGET_DIR/debug/app" ../output/
flock -u 9                                     # other jobs can build now
../output/app --selftest
```

All jobs that use the folder must do this. A job that waits for the lock keeps its reservation. If the job ends or is canceled, the lock is released.

## Which option do I need?

| Situation | Use |
|---|---|
| A job needs the result or a file of another job, such as testing a build | `--after ID/FILE`. The downstream job starts only if the upstream job succeeds |
| A job needs the whole machine, such as a benchmark | `--exclusive`. No other job runs on the worker at the same time, not even one that needs only the GPU |
| A heavy job should run next to light jobs, but not next to other heavy jobs | `--cpus` and `--ram-gb`. A job starts only if its reservation fits |
| Two jobs must not use the same folder at the same time, such as a shared build cache | [`flock` in the script](#share-a-build-cache) |
| A queued job needs a change, or a failed job needs another try | `podly cluster resubmit ID` |

## Submitting

- `--time-limit` defaults to `4h` and includes copying inputs and outputs.
- `--name` is only a label. Other commands take the ID that `submit` prints.
- `submit` fails if no online machine matches. `--force` queues the job anyway, with the same requirements.
- `--dry-run` copies and queues nothing. `--dry-run` checks that all files to send can be opened, but does not read their contents.
- `submit --json` prints the ID and the matching workers. `submit --wait --json` immediately prints `submitted ID` to stderr. When the job has finished, `submit --wait --json` prints the result to stdout, as a single JSON object.

Omitted settings come from `.podly/cluster_config.toml` in the project, then from the built-in defaults: 1 CPU, 4 GB RAM, 1 GB scratch, no GPU.
Options override `task.json`, which overrides both.

### task.json

`podly cluster submit --spec task.json ./run.sh` reads settings from a file. All fields are optional. Unknown or repeated fields are errors.

```json
{
  "name": "my-task",
  "target_worker": null,
  "after": ["brisk-fern-482/app"],
  "resources": {
    "cpus": 16,
    "ram_gb": 64,
    "gpus": 0,
    "disk_gb": 100,
    "exclusive": false,
    "nested_podman": false,
    "require_tags": ["avx2"]
  },
  "time_limit_sec": 14400,
  "shared_data": ["datasets/my-data/"],
  "outputs": {
    "required_files": ["metrics.jsonl"]
  },
  "env": {
    "DATASET_KEY": "my-data"
  }
}
```

- `"target_worker": null` clears a project's default worker.
- `after` has the same format as `--after`: `ID`, `ID/FILE` or `ID/FILE:NAME`.
- `--tag` replaces `require_tags`. `--env` changes single variables. `--shared-data` and `--require-output` add to their lists.
- Paths are relative, without `.` or `..`.
- `task_id` is optional. By default each submission gets a new ID. An ID can be used only once. Set it if the submitting program could exit before it reads the ID.

## Will my job have to wait?

Jobs start in submission order when they fit.
Smaller jobs can repeatedly start before a large one. `--exclusive` prevents this, because one machine then stops taking jobs submitted later.

- `--worker NAME`: only that worker.
- `--gpus N`: only machines with enough free GPUs. Each GPU goes to one job at a time.
- Without `--gpus`: machines without GPUs first, then the others.
- `--tag TAG`: only machines with that tag. Workers set `x86_64` or `aarch64`, `avx2`, `avx512`, and `cpu` or `gpu` automatically.
- `--exclusive`: no other job runs on the machine at the same time. If all machines are busy, one finishes its jobs first and takes no later ones.
- `--nested-podman`: for jobs that run Podman. Each capable machine runs one of these at a time, alongside ordinary jobs.
  Containers and volumes are removed afterwards. Images are kept. Write results to `output/`, for example with `podman run -v "$PWD/output:/results" …`.
  Use Podman only with this option, and only with its default storage.

The JSON of `submit`, `--dry-run` and, while the job is queued, `status` lists the workers:

| Field | Meaning |
|---|---|
| `matching_workers` | Online and able to run it at some point |
| `available_workers` | Could start it now |
| `blocked_workers` | Match, but cannot start it yet, with the reason, such as `nested_podman_busy` |
| `mismatches` | Cannot run it, with the reason |

In `status ID --json` these are under `scheduling`. These commands reserve nothing.
While a job is queued, `status ID --json` also has `queue_position` and `ahead`, the IDs of the queued jobs that come first. Only jobs that compete for the same workers count. A smaller job behind this job can still start first.

`workers --json` has these fields for the resources of a worker:

| Field | Meaning |
|---|---|
| `cpus_free`, `ram_gb_free`, `gpus_free` | Resources that new jobs can reserve. 0 or empty while `exclusive_task` runs, even if that job leaves resources unused |
| `cpus_used`, `ram_gb_used` | Current usage of the worker and all its jobs |
| `task_usage` | For each job, the current usage and the reservation (`cpus_reserved`, `ram_gb_reserved`). A job can use more than it reserved |

The JSON of `--dry-run` and `status ID` also describes the submission:

| Field | Meaning |
|---|---|
| `command` | The text given with `--cmd`. Null if you submitted a script. `spec.script` has the name of the script |
| `worktree` | `files` and `bytes` of the `--worktree` folder, or null. `--dry-run` also lists `skipped`: git repositories inside the folder that `submit` does not send |
| `inputs` | `name`, `files` and `bytes` of each `--input` |

In `status ID`, `worktree` and each entry of `inputs` also have a `sha256`. Two jobs with the same digest received the same files. The digest covers:

- **An input file:** the contents, so the digest equals the output of `sha256sum`.
- **An input folder:** the path under `input/`, size and contents of every file.
- **A worktree:** the relative path, contents and executable bit of every file, and the target of every link.

## Reading the state

Read `state` in `podly cluster status ID --json`.

| `state` | Meaning |
|---|---|
| `queued` | Can start as soon as a worker has room |
| `waiting` | An upstream job has not finished |
| `blocked` | An upstream job did not succeed. Resubmit the upstream job or cancel this job |
| `starting`, `staging`, `running`, `finishing`, `publishing` | A worker has it |
| `lost` | Its worker stopped reporting or was replaced. The job may still finish |
| `cleanup_unconfirmed` | Some of its processes may still be running. Check that machine |
| `succeeded`, `failed`, `timed_out`, `canceled` | Finished |
| `crashed` | Its worker died. The script may have run partly |
| `replaced` | `resubmit` replaced the job before the job started |

`needs` lists the upstream jobs with their current states. If an upstream job was resubmitted, `needs` lists the new job. `needed_by` lists the downstream jobs that have not started. After `resubmit`, the old job has `resubmitted_as` and the new job has `replaces`.

**A job never runs twice.** To run the same work again, check what the first job did, then use `podly cluster resubmit ID`. In the JSON of `resubmit`, `now_waiting` lists the downstream jobs that now wait for the new job.

Once `result` is not null, it is final:

| Field | Meaning |
|---|---|
| `status` | `succeeded`, `failed`, `timed_out`, `canceled` or `crashed` |
| `exit_code`, `error` | The script's exit code, and the reason as text |
| `output_files`, `output_sizes` | The files copied back, and their sizes in bytes in the same order |
| `warnings` | Problems that did not change the result |
| `output_error` | Why output files or part of the log could not be copied |
| `local_artifacts_dir` | The folder on the worker with files that were not copied, or null. In the worker, `/podly-scratch` is the scratch folder |
| `stdout_tail`, `stderr_tail` | The last lines of output |
| `elapsed_sec`, `finished_utc` | Empty or zero for a crashed job |
| `copy_in_sec`, `script_sec`, `copy_out_sec` | The parts of `elapsed_sec`: copying inputs to the worker, running the script, and copying outputs back. Null if the script did not start |

`wait --json` prints one result for one ID, and a list of results for several IDs. Each result has an `output_directory`. `output_directory` is null if the job wrote no files or `cleanup` deleted the files. `status ID --json` has `output_directory` next to `result`.

If `wait --json` stops early, it prints an object with these fields:

| Field | Meaning |
|---|---|
| `error` | Why `wait` stopped, such as `wait_timeout` |
| `finished` | The results of finished jobs, by ID |
| `unfinished` | The last known `state` and `worker` of all other jobs, by ID. Queued jobs also have `scheduling`. The state is `unknown` for a job that was never visible |

**Lost workers.** If a worker has not reported for 90 seconds, its jobs have the state `lost`. This check compares the clocks of two machines, so `wait` does not rely on it. `wait` exits with 2 after it has observed no report for 3 minutes. If your `--timeout` is shorter, `wait` exits with 124. In that case, check `unfinished` for the state `lost`.

## Other commands

```sh
podly cluster status [--all] [--mine]        # running jobs, the next 20 queued and the latest 10 finished
podly cluster logs ID [-f] [--stderr] [--tail 50]
podly cluster wait ID1 ID2 --any             # returns when the first one finishes
podly cluster cancel ID... --json
podly cluster cleanup ID... --dry-run        # delete inputs and outputs, keep logs and results
podly cluster cleanup --older-than 30d --yes # add --logs to delete the logs too
```

To list every job, pass `--all`, also with `--json`. To find the newest job with a given name:

```sh
podly cluster status --all --json | jq -r 'map(select(.name == "build")) | max_by(.submitted_utc).task_id'
```

If queued jobs are omitted, a message on stderr says so.

`cancel` and `cleanup` process each ID separately and exit 1 if any fails. With `--json` they print one outcome per ID:
`canceled_queued`, `signaled_running` or `already_finished` for `cancel`, and `would_remove`, `removed` or `nothing_to_remove` for `cleanup`.
Copy the outputs you need before a cleanup. Podly never deletes them automatically.

## Files in the mailbox

Use the commands to read jobs. Folders can be incomplete or unused, and only the schedule records which ones are valid. Do not edit files in the mailbox.

| Path | Purpose |
|---|---|
| `schedule-v2/` | Every decision about jobs and workers, in a [Podly database](database.md) |
| `bookmark/current` | A copy of the current state, so that commands start faster. Safe to delete |
| `bundles/` | Submitted scripts and inputs |
| `live/` | Heartbeats, and logs of jobs that still run |
| `delivery/` | Results, final logs and outputs |
