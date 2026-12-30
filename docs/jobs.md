# Run jobs with Podly

A **job** runs one command in a private, offline container. The **server** holds the queue and results. A **worker** runs jobs. One machine can run both roles. See [cluster operations](cluster-operations.md) for setup.

An operator can submit jobs from the server. An agent can use the project's jobs inside a sandbox that the operator started with `podly run --cluster`. The examples use Bash, a Git worktree, the default Podly image and a worker with at least two CPUs and 6 GB of RAM. Use a new directory for the examples.

On the host, Podly searches the current directory and its parents for `.podly`, stopping at the Git root. The nearest directory containing `.podly` identifies the project. If Podly finds no `.podly`, the current directory identifies the project. In that case, changing to a subdirectory changes the project. A sandbox keeps the project selected at launch. The `--worktree` option selects source files and leaves the project unchanged.

Run `podly info --json` to check `cluster_access` and `podly cluster workers` to check capacity. Stopping a sandbox leaves jobs, results and published images on the server.

## Submit and collect

```sh
job_id=$(podly cluster submit --cmd 'echo started; echo hello >output/message')
podly cluster logs --follow "$job_id"
podly cluster collect "$job_id" first-result
cat first-result/message
```

The client prints a job ID on standard output. The job starts in `/job`. The worker streams stdout and stderr and returns `output/` after the job ends, including after failure. The `collect` command waits for the files and creates a new directory on the client machine. To submit and download in one command, use `submit --collect DIR`. Use `collect ID DIR --only bin/app` to copy `output/bin/app` to `DIR/bin/app`. The client preserves relative symbolic links. With `--only`, select each link target separately to download the target. The worker skips absolute links and links that can leave `output/`. A target may start with `../` if the target stays inside `output/`. The worker skips targets such as `dir/../file` because `dir` could be another link. Check `results.problem` in `cluster status ID --json` for skipped files. Both download forms accept `--timeout` and `--json`. The client refuses to overwrite a directory and exits 1 for an unsuccessful job.

A successful job can still have an incomplete delivery. The worker reports a missing required file or log stream when preparing a successful job’s results. Replacing the `output/` directory with a file or symbolic link also makes delivery incomplete. Podly never follows a link in place of the directory. Both `collect` and `submit --collect` copy available files and exit 1 for incomplete delivery. The same exit code applies when `collect --only` selects an intact file. Check `results.problem` in the JSON. The recorded job outcome stays unchanged.

**The default request is 1 CPU, 4 GB RAM, 1 GB scratch space and no GPU.** A job has no default time limit. CPU limits can slow a parallel build. The kernel can terminate a job that exceeds the memory limit. Workers marked **accounting only** reserve capacity without enforcing CPU and RAM limits.

```sh
podly cluster workers
podly cluster submit --cpus 2 --ram-gb 6 --time-limit 30m --wait \
  --cmd 'echo "$PODLY_CPUS CPUs, $PODLY_RAM_GB GB"'
```

Use `--gpus` for whole GPUs, `--gpu-model` for a model such as L4 and `--gpu-memory-gb` for minimum memory per GPU. Use `--worker` or repeated `--tag` options to select workers. Use `--exclusive` to run alone on a worker. Use `--scratch-gb` to reserve local space on workers with a scratch budget. A scratch reservation affects scheduling. A job can exceed the reservation.

A busy worker counts as a match. When no online worker can run the job, submission and resubmission fail. Use `--dry-run` to check permissions, dependencies, local inputs and worker offers without uploading files. The preview counts local regular files and bytes separately from dependencies. File counts exclude directories and symbolic links. The preview lists matching workers and shows the current producer for each dependency. If a dependency blocks an accepted job, Podly names the blocker on stderr. A preview reserves no capacity. Use `--force` to queue despite the warning. Forced jobs can wait indefinitely.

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

The first submission sends the executable to `input/run.py` and runs the file with its shebang interpreter. The next submission shows the equivalent explicit paths. A command or standard input runs in Bash with `set -euo pipefail`. A failed pipeline fails the job. Use `${NAME:-default}` for an optional variable.

Use `--env NAME=VALUE` once per variable. Shell commands and direct programs both default to `HOME=/job`. Set `--env HOME=/custom` to override the default. Podly reserves names starting with `PODLY_`. Each job receives its ID in `PODLY_TASK_ID` and its resource request in `PODLY_CPUS` and `PODLY_RAM_GB`.

The client follows symbolic links in `--input`. With `--worktree`, the client sends tracked and unignored files to `worktree/` and preserves symbolic links. If a link replaces a directory, the client skips the files Git still tracks under that directory.

Each new `--worktree` selects files again. Repeat `--exclude bar` to omit `bar` on every refresh. A positional script has a separate copy. Use `podly cluster resubmit JOB_ID --worktree . ./run.sh` to refresh both copies. The client and worker transfer only missing content. Each job gets private writable copies.

## Build once and test several times

```sh
build_id=$(podly cluster submit --require-output app --cmd \
  'printf "#!/bin/sh\necho ready\n" >output/app; chmod +x output/app')
a=$(podly cluster submit --after "$build_id/app:runner" --cmd './input/runner')
b=$(podly cluster submit --after "$build_id/app" --cmd './input/app | grep ready')
podly cluster wait "$a" "$b" --timeout 60s
```

Each `--after` requires success. A bare ID transfers no files. A path selects a file or directory relative to `output/`. For example, `--after ID/bin/app` copies `output/bin/app` to `input/app`. The suffix in `--after ID/bin/app:runner` changes the destination to `input/runner`. Repeat the option for several inputs. Podly rejects duplicate names. A colon separates the path and the new name, so `--after` cannot select a path containing a colon. Each symbolic link must point inside the selected directory. Podly checks the target path without following the link. A link to a missing file inside that directory stays dangling. Select a parent directory to transfer a link and its target together. Selecting the link and target separately with two `--after` options fails.

A failed or lost producer blocks downstream jobs. A missing requested file fails a waiting consumer. Use `--require-output app` to fail the producer unless `output/app` is a regular file. The options `--after ID/PATH`, `--only PATH` and `--require-output PATH` interpret `PATH` relative to `output/`. For example, `output/foo` selects `output/output/foo`.

If the operator removes a worker, waiting and new jobs cannot use that worker’s previous assignments with either form of `--after`. A successful job keeps its exit status and available files. The status JSON includes `"invalidated": true`. Rejoining can recover missing output for inspection. Only an explicit [replacement](#replace-a-job) can unblock waiting consumers. Jobs that already received assignments keep their inputs.

## Reuse a build directory

Run this example in a Git worktree with a Makefile.

```sh
podly cluster submit --worktree . --incremental game --cpus 2 --wait \
  --cmd 'cd worktree; echo "$PODLY_INCREMENTAL"; make -j"$PODLY_CPUS"'
```

A normal build starts clean. Podly identifies a workspace by project, canonical worktree path and `--incremental` name. In a sandbox, Podly strips one leading `/workspaces` from the path. For example, `/workspaces/home/me/game` matches `/home/me/game` on the host. A sandbox path outside `/workspaces` stays separate from the same path on the host. Each subdirectory selected with `--worktree` gets a separate workspace. If you replace a checkout or mount another directory at the same path, use a different `--incremental` name.

A named workspace keeps generated files under `worktree/`. Podly applies source edits, additions, renames and deletions. The build tool must track dependencies and remove obsolete products, just as in a local build. Keep build products inside the worktree. For example, Cargo can use its default `target/` directory. Keep dependencies available offline in the image or inputs.

Jobs using the same workspace run in sequence. Different worktrees can build concurrently. Removing a worker can allow another build to start while the disconnected worker still runs the first build. A returning build blocks further starts until the build ends. Podly waits up to 30 seconds for a suitable previous worker. Removal of the previous worker forces a fresh workspace, even after rejoining. A worker change, reboot, new image ID, changed external inputs, failed build or lost cache also forces a fresh workspace. The job sees `PODLY_INCREMENTAL=fresh` or `reused`. Omit the flag for a clean reference build.

## Build a job image

Run the next example inside the agent sandbox. The sandbox needs the base image in its Podman store or permission to reach the registry. The operator controls the allowlist. The base image can be any image compatible with the worker. Keep the job recipe separate from the sandbox recipe.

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

Omit `--image` for the cluster default. The server pins that image at startup. An explicit `--image` accepts a published project name or a registered `sha256:` ID. A local Podman tag such as `localhost/podly-base:latest` belongs in the operator’s startup command.

Give `cluster build` a name with `--image`, a local export with `--output`, or both. When publishing an image, the builder prints an immutable ID. A successful rebuild moves the project name `game` to the new ID. Job 1 keeps image A even if the agent publishes image B before job 1 starts. A later submission by name gets B. A local build failure leaves the name unchanged. If the client loses the publication reply, the server may have updated the name. The error includes the new image ID. Use that ID with `--image` to request the exact build. Workers fetch missing layers on demand. Agents can build several names per project and submit many jobs per image.

Give `--entrypoint` an absolute path inside the container. The image entrypoint and an explicit entrypoint accept literal arguments after `--`. Neither form needs a shell. Use `--shm-size` for private shared memory. A custom mount can use only `input`, `worktree`, `output`, `tmp`, `shared/data`, `shared/output` or `shared-output`. For example, `--mount output:/results` gives the program another path to the job's results.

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

The dashboard’s **Local inputs** tab lists files sent at submission. The **Job** tab shows `--after` dependencies. Worker names in status and the dashboard reflect current registrations. A name disappears when the operator removes the worker. If the worker rejoins with the same identity under a new name, earlier jobs show the new name.

Check the exit code before reading a job ID. A rejected submission or replacement returns a nonzero code and prints the reason on stderr. With `--json`, the client also writes an object with `"id": null` and an `error` message on stdout. A lost reply leaves acceptance uncertain. Read the retry instructions in the message. Command syntax errors occur before Podly runs the command and use stderr only.

After the server accepts a job, the client uses the following output streams.

| Submission options | Standard output | Standard error |
|---|---|---|
| No wait option or `--collect DIR` | Job ID | Diagnostics |
| `--wait` | Final status | Job ID and diagnostics |
| `--quiet --wait` | Job ID | Diagnostics |
| `--json` | JSON with the job ID | Diagnostics |
| `--wait --json` or `--collect DIR --json` | One JSON status or error | Job ID and diagnostics |

`--quiet` changes the output only with `--wait`. The client’s `--timeout` limits waiting and collection, including downloads. On timeout the client exits 124 and leaves the job running. An incomplete download leaves the destination absent. The job’s `--time-limit` tells the worker when to end a job. Use `podly cluster cancel ID` to request cancellation.

`wait --any` selects the earliest recorded finish time in Unix seconds. The lowest job ID breaks ties. `wait --any --json` always prints an array, even with one job. The selected job has `selected: true`. Ordinary `wait --json` prints one object for one ID and an array for several IDs. The worker can still be uploading results when `wait` returns. Use `collect` to wait for the files. A lookup error, including a missing cluster registration, returns exit code 3. A batch preserves the other job statuses.

If only jobs with blocked dependencies remain, `wait` returns exit code 5. If a queued job or any required producer has no matching worker for 60 seconds, `wait` returns exit code 4 once no other job named in the command can progress. The timer continues even while another producer runs or uploads results. A producer that already has an assignment needs no new match. The server keeps the jobs in the queue.

Give each ID only once to `wait`, `cancel` and `cleanup`. Podly rejects a duplicate before acting on any job in the batch. With `--json`, the client reports the error for each ID in argument order, including when the client cannot open the local registration. When a dependency blocks a job, `logs --follow` exits 5 and names the producer on stderr. Standard output contains only log bytes.

For a missing log stream, `logs` prints any available bytes and warns on stderr. The `--follow` option exits 1 for the missing stream. Use `--stderr` to select the job’s standard error stream.

If the operator removes a worker before delivery finishes, `logs` prints the available bytes and warns on stderr. The `--follow` option exits 1 until delivery finishes. A registered but offline worker can still deliver after reconnecting, so `--follow` keeps waiting.

### Replace a job

**Run `resubmit ID` in the original project and supply the complete new job.** Repeat the command, inputs, dependencies, image and resource options that the new job needs. Podly applies the same defaults as `submit`. For example, omitting `--worker` removes the worker restriction. Omitting `--image` selects the current cluster default. A queued replacement keeps the original queue position.

The replacement gets a new ID. Waiting consumers of the original job follow the replacement. Consumer status and submission previews show the original and current producer IDs. JSON includes `resolved_after`, `replaced_by` and the finish time `finished_at` in Unix seconds. For a running job, wait or cancel first. A successful job can be replaced only after worker removal. To repeat any other successful job, submit a new job. Replacing a lost job requests cancellation of the original. The original worker can keep running the job until the worker reconnects. Both jobs can run at the same time during a disconnection. Check the original worker first if overlap would cause problems.

If a submission loses the reply, check the job ID with `podly cluster status JOB_ID`. To repeat the same submission, copy the entire `--id JOB_ID@SERVER_ID` option from the error. Use the original files and settings. Podly rejects a retry on a different server. A fresh submission creates a separate job.

**On the server host, bulk cleanup covers every project.** A sandbox can clean up only the project associated with the sandbox. Preview the selection before adding `--yes` to an age-based cleanup.

Plan periodic cleanup. The server keeps inputs, results and logs until a cleanup command removes the selected data. Ordinary cleanup protects unfinished consumers and keeps logs and shared output. The server retains the first and last parts of long logs, up to 64 MiB each for stdout and stderr. Add `--logs` or `--clean-shared-output` explicitly. Check for active readers before deleting shared output. Cleanup preserves job records and published images. If a registered worker still has logs or results to deliver, cleanup skips the job, reports an error and continues with the other jobs. Retry cleanup after delivery.

**After worker removal, cleanup of a finished job permanently ends any incomplete delivery.** The rule applies to cleanup by ID and by age. The server keeps partial logs unless you request `--logs`. If you need the remaining bytes, rejoin the original worker before cleanup.

With `cleanup --json`, the server reports each job separately. The fields `server`, `shared` and `logs` describe each group of files. A value of `true` means cleanup removed the files or a dry run selected the files. A value of `false` means cleanup skipped the group. A value of `null` means the client could not confirm the result. Read `error` before retrying.
