# Run jobs with Podly

A **job** runs one command in a private, offline container. The **server** holds the queue and results. A **worker** runs jobs. One machine can run both roles. See [cluster operations](cluster-operations.md) for setup.

An operator can submit jobs from the server. An agent can use the project's jobs inside a sandbox that the operator started with `podly run --cluster`. Stopping a sandbox leaves jobs, results and published images on the server.

The examples use Bash, a Git worktree, the default Podly image and a worker with at least two CPUs and 6 GB of RAM. Use a new directory for the examples. Run `podly info --json` to check `cluster_access` and `podly cluster workers` to check capacity.

## Submit and collect

```sh
job_id=$(podly cluster submit --cmd 'echo started; echo hello >output/message')
podly cluster logs --follow "$job_id"
podly cluster collect "$job_id" first-result
cat first-result/message
```

The client prints a job ID on standard output. The job starts in `/job`. The worker streams stdout and stderr. After the job ends, the worker returns the files in `output/`, including after failure.

The `collect` command waits for the files and creates a new directory on the client machine. The client refuses to overwrite a directory. To submit and download in one command, use `submit --collect DIR`. To download only some files, use `collect ID DIR --only bin/app`. This copies `output/bin/app` to `DIR/bin/app`.

**The default request is 1 CPU, 4 GB RAM, 1 GB scratch space and no GPU.** A job has no default time limit. CPU limits can slow a parallel build. The kernel can terminate a job that exceeds the memory limit. Workers marked **accounting only** reserve capacity without enforcing CPU and RAM limits.

```sh
podly cluster workers
podly cluster submit --cpus 2 --ram-gb 6 --time-limit 30m --wait \
  --cmd 'echo "$PODLY_CPUS CPUs, $PODLY_RAM_GB GB"'
```

These options select a worker.

| Option | Effect |
|---|---|
| `--gpus N` | Reserve whole GPUs. Add `--gpu-model L4` or `--gpu-memory-gb 20` to restrict the kind |
| `--worker NAME`, `--tag TAG` | Run on this worker, or on a worker with every given tag |
| `--exclusive` | Run alone on a worker |
| `--scratch-gb N` | Reserve local space on workers with a scratch budget. A job can exceed the reservation |

When no online worker can run the job, submission fails. A busy worker counts as a match. Use `--dry-run` to check permissions, dependencies, local inputs and worker offers without uploading files. A preview reserves no capacity. Use `--force` to queue in any case. Forced jobs can wait indefinitely.

At the time limit, and after a cancellation, the job receives SIGTERM and has ten seconds to save something. Then the worker kills the job.

## Scripts and files

```sh
printf '#!/usr/bin/env python3\nprint("ready")\n' >run.py
chmod +x run.py
podly cluster submit --wait ./run.py
podly cluster submit --wait --input ./run.py --cmd './input/run.py'
printf 'echo from-stdin\n' | podly cluster submit --wait -
printf '#!/bin/sh\necho "$1"\n' >build.sh
chmod +x build.sh
podly cluster submit --wait --input ./build.sh --entrypoint /job/input/build.sh -- --test
```

The first submission sends the executable to `input/run.py` and runs the file with its shebang interpreter. The next submission shows the equivalent explicit paths.

A command or standard input runs in Bash with `set -euo pipefail`. A failed pipeline fails the job. Use `${NAME:-default}` for an optional variable.

Use `--env NAME=VALUE` once per variable. `HOME` is `/job` unless you set another value. Podly reserves names starting with `PODLY_`. Each job receives its ID in `PODLY_TASK_ID` and its request in `PODLY_CPUS` and `PODLY_RAM_GB`.

- `--input PATH` copies a file or directory to `input/` and follows symbolic links.
- `--worktree DIR` copies tracked and unignored files of a Git worktree to `worktree/` and preserves symbolic links. If a link replaces a directory, the client skips the files Git still tracks under that directory.
- `--exclude PATH` omits a path of the worktree. Repeat the option on every submission.

Each submission selects the files again. A positional script has a separate copy, so `podly cluster resubmit JOB_ID --worktree . ./run.sh` refreshes both. The client and worker transfer only missing content. Each job gets private writable copies.

## Build once and test several times

```sh
build_id=$(podly cluster submit --require-output app --cmd \
  'printf "#!/bin/sh\necho ready\n" >output/app; chmod +x output/app')
a=$(podly cluster submit --after "$build_id/app:runner" --cmd './input/runner')
b=$(podly cluster submit --after "$build_id/app" --cmd './input/app | grep ready')
podly cluster wait "$a" "$b" --timeout 60s
```

Each `--after` waits for the success of another job, the **producer**.

| Option | Files |
|---|---|
| `--after ID` | None |
| `--after ID/bin/app` | Copies `output/bin/app` to `input/app` |
| `--after ID/bin/app:runner` | Copies `output/bin/app` to `input/runner` |

Paths are relative to `output/`. For example, `output/foo` selects `output/output/foo`. The same applies to `--only PATH` and `--require-output PATH`. Repeat `--after` for several inputs. Two inputs cannot have the same name.

Use `--require-output app` to fail the producer unless `output/app` is a regular file. Otherwise a missing file fails the job that needs the file. A failed or lost producer blocks the jobs that wait for the producer. [Replace the producer](#replace-a-job) to unblock them.

## Reuse a build directory

Run this example in a Git worktree with a Makefile.

```sh
podly cluster submit --worktree . --incremental game --cpus 2 --wait \
  --cmd 'cd worktree; echo "$PODLY_INCREMENTAL"; make -j"$PODLY_CPUS"'
```

A normal build starts clean. With `--incremental NAME`, the next build finds the generated files of the last successful build under `worktree/`. Podly applies source edits, additions, renames and deletions. The build tool must track dependencies and remove obsolete products, just as in a local build.

Keep build products inside the worktree. For example, Cargo can use its default `target/` directory. Keep dependencies available offline in the image or inputs.

The job sees `PODLY_INCREMENTAL=fresh` or `reused`. A build starts fresh after any of these events.

- The previous build failed.
- Another worker runs the build. Podly waits up to 30 seconds for the previous worker.
- The previous worker rebooted, lost the files or was removed from the cluster.
- The image ID or the files from `--input` and `--after` changed.

Builds with the same project, worktree path and name run in sequence. Different worktrees can build concurrently. A sandbox and the host share a workspace for the same checkout, because Podly ignores the leading `/workspaces` of a sandbox path. If you replace a checkout or mount another directory at the same path, use a different name.

## Build a job image

Run the next example inside the agent sandbox. The sandbox needs the base image in its Podman store or permission to reach the registry. The operator controls the allowlist. Keep the job recipe separate from the sandbox recipe.

```sh
mkdir game-image
cat >game-image/Containerfile <<'BUILD'
FROM docker.io/library/debian:trixie-slim AS tools
RUN echo ready >/message
FROM scratch AS files
COPY --from=tools /message /message
FROM tools
ENTRYPOINT ["cat", "/message"]
BUILD
image_id=$(podly cluster build --image game game-image)
podly cluster submit --image "$image_id" --image-entrypoint --wait
podly cluster submit --image game --entrypoint /bin/echo --wait -- ready
podly cluster build --target files --output type=local,dest=./export game-image
```

Give `cluster build` a name with `--image`, a local export with `--output`, or both. The builder prints an immutable ID. A successful rebuild moves the name `game` to the new ID. Queued jobs keep the image that the name meant at submission. A failed build leaves the name unchanged.

`submit --image` accepts a published name or a `sha256:` ID. Omit `--image` for the cluster default, which the server pins at startup. Workers fetch missing layers on demand.

- `--image-entrypoint` runs the entrypoint of the image, and `--entrypoint` an absolute path inside the container. Both accept literal arguments after `--`.
- `--shm-size` sets the size of private shared memory.
- `--mount output:/results` gives the program another path to a job directory. The source can be `input`, `worktree`, `output`, `tmp`, `shared/data`, `shared/output` or `shared-output`.

The root file system of a job is read-only. A path that the image declares as a `VOLUME` is writable, uses the memory of the job and disappears with the job.

## Inspect, recover and clean up

```sh
podly cluster status "$job_id" --json
podly cluster logs "$job_id" --stderr --tail 20
bad=$(podly cluster submit --cmd 'exit 7')
podly cluster wait "$bad" || true
fixed=$(podly cluster resubmit "$bad" --cmd 'echo fixed')
podly cluster wait "$fixed"
podly cluster cleanup --older-than 7d --dry-run
podly cluster cleanup "$bad"
```

`wait` returns when the job is over. The worker can still be uploading results. Use `collect` to wait for the files. The client's `--timeout` limits waiting and downloads, and leaves the job running. The job's `--time-limit` ends the job. Use `podly cluster cancel ID` to request cancellation.

Check the exit code before reading a job ID. See the [reference](#reference) for exit codes and JSON fields.

### Replace a job

**Run `resubmit ID` in the original project and supply the complete new job.** Repeat the command, inputs, dependencies, image and resource options that the new job needs. Omitted options get the same defaults as for `submit`.

You can replace a queued job, and a job that failed, was canceled or is lost. For a running job, wait or cancel first. A successful job can be replaced only after [worker removal](#lost-jobs-and-removed-workers).

The replacement gets a new ID. Waiting jobs follow the replacement. Jobs that already received an assignment keep their inputs. A queued replacement keeps the original queue position. The status shows the original and current producer IDs.

### Free disk space

The server keeps inputs, results, logs and images until a cleanup command removes the selected data. Plan periodic cleanup. **On the server host, cleanup by age covers every project.** A sandbox can clean up only its own project. Preview the selection before adding `--yes`.

| Option | Removes |
|---|---|
| None | Inputs and results of the selected jobs |
| `--logs` | Also stdout and stderr |
| `--clean-shared-output` | Also the shared output of the jobs. Check for active readers first |
| `--images` | With `--older-than`, also images that nobody has published or used for that long |

Cleanup keeps the records of jobs, the files that an unfinished job still needs, and results that a registered worker has not delivered yet. Cleanup with `--images` keeps every image that has a name, the cluster default and the images of unfinished jobs.

### Lost jobs and removed workers

A **lost** job was assigned to a worker that the operator has removed, or waited on a server that lost its disk. Replacing a lost job also requests cancellation of the original. The original worker can keep running the job until the worker reconnects. Check the original worker first if overlap would cause problems.

If the operator removes a worker, new and waiting jobs cannot use that worker's earlier jobs with `--after`, not even successful ones. The status JSON includes `"invalidated": true`. Rejoining the worker can recover missing output for inspection. Only a replacement unblocks the waiting jobs.

After removal, `logs` prints the available bytes and warns on stderr. Cleanup of a finished job then permanently ends an incomplete delivery. If you need the remaining bytes, rejoin the original worker before cleanup.

### Repeat a submission without a reply

If a submission loses the reply, check the job ID with `podly cluster status JOB_ID`. To repeat the same submission, copy the entire `--id JOB_ID@SERVER_ID` option from the error. Use the original files and settings. A submission without `--id` creates a separate job.

If `cluster build` loses the reply, the server may have moved the name. The error includes the new image ID. Use that ID with `--image` to request the exact build.

## Reference

### Project

On the host, Podly searches the current directory and its parents for `.podly`, stopping at the Git root. The nearest directory with `.podly` identifies the project. Without `.podly`, the current directory identifies the project, so changing to a subdirectory changes the project. A sandbox keeps the project selected at launch. The `--worktree` option leaves the project unchanged.

### Exit codes

| Code | `submit --wait` and `wait` | `collect` and `submit --collect` | `logs --follow` |
|---|---|---|---|
| 0 | All jobs succeeded | The job succeeded and all promised files arrived | The log is complete |
| 1 | A job failed | The job was unsuccessful, the delivery is incomplete or the download failed | The log is incomplete |
| 2 | A job was canceled, never started or is lost | | |
| 3 | A job or the cluster registration was not found | | |
| 4 | No worker has matched a queued job or one of its producers for 60 seconds, and no other named job can progress | | |
| 5 | Only blocked jobs remain | The job is blocked | The job is blocked |
| 124 | The client's `--timeout` expired. The jobs are unchanged | The same | |

`wait` with several jobs returns the highest code of the jobs. `status` returns 3 for an unknown job. Other commands return 1 for an error. A mistake in the command syntax returns 2.

### Job fields in JSON

`status`, `wait` and `collect` accept `--json`. Use the fields `state`, `cause`, `exit_code` and `results` in programs. The texts in `reason` and `problem` are for people and can change.

The `state` is `queued`, `waiting` for other jobs, `blocked`, `starting`, `running`, `succeeded`, `failed`, `not started` or `lost`. A job that is over also has a `cause`.

| `cause` | The job |
|---|---|
| `exited` | Ended by itself. `exit_code` has the code |
| `canceled` | Was canceled |
| `timed_out` | Reached `--time-limit` |
| `missing_output` | Ended without a file from `--require-output` |
| `missing_dependency` | Never ran, because a producer left no such file |
| `other` | Read `reason` |

| `results.delivery` | Files |
|---|---|
| `complete` | The server got everything. If `problem` is not empty, the worker skipped files that cannot be sent |
| `incomplete` | A required file, the `output/` directory or a log is missing. `results.missing_logs` lists the logs |
| `lost` | A server that lost its disk had the only copy |

A successful job stays successful after an incomplete delivery. The client still copies the available files. The fields `resolved_after`, `replaced_by` and `finished_at` contain the current producers, the replacement and the finish time in Unix seconds. Worker names reflect current registrations.

### Output streams

After the server accepts a job, `submit` uses these output streams.

| Submission options | Standard output | Standard error |
|---|---|---|
| No wait option or `--collect DIR` | Job ID | Diagnostics |
| `--wait` | Final status | Job ID and diagnostics |
| `--quiet --wait` | Job ID | Diagnostics |
| `--json` | JSON with the job ID | Diagnostics |
| `--wait --json` or `--collect DIR --json` | One JSON status or error | Job ID and diagnostics |

A rejected submission prints the reason on standard error. With `--json`, the client also writes an object with `"id": null` and an `error` message to standard output. Command syntax errors use only standard error.

### Several jobs at once

`wait`, `cancel` and `cleanup` accept several IDs. Give each ID only once. With `--json`, the client reports each job separately, in the order of the arguments.

- `wait --json` prints one object for one ID and an array for several IDs.
- `wait --any` selects the earliest finish time, then the lowest ID. `wait --any --json` always prints an array. The selected job has `selected: true`.
- `cleanup --json` has the fields `server`, `shared` and `logs` for each group of files. `true` means removed, or selected in a dry run. `false` means skipped. `null` means the client could not confirm the result. In a row with `image: true`, `id` is the ID of a removed image.

### Symbolic links

- The worker returns relative links that stay inside `output/` and skips all others. A target may start with `../`. The worker skips a target such as `dir/../file`, because `dir` could be another link.
- With `--only`, the client copies the link itself. Select the target separately.
- With `--after`, each link must point inside the selected directory. The target may be missing. Select a directory that contains the link and the target.
- A path for `--after` cannot contain a colon.

### Limits

The server retains the first and last parts of long logs, up to 64 MiB each for stdout and stderr. `logs` then warns on standard error. Results have no size limit.
