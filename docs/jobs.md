# Run jobs with Podly

A **server** holds the queue and results. A **worker** runs each job in a private, offline container. Submit on the server or in a sandbox started there with `podly run --cluster`. Jobs survive closing the sandbox.

**Need a local cluster?** On a Linux host with rootless Podman, run `podly build` and then `podly cluster init`. In a second terminal, run `podly cluster invite | podly cluster join --name oak`. Leave both running.

## Run a job and collect its output

Use Bash in a new directory. In a sandbox, `podly info` shows cluster access. Use `podly cluster workers` to check capacity. Run `podly worker doctor` on the worker host.

```sh
podly cluster workers
job=$(podly cluster submit --cmd 'echo started; echo hello >output/message')
podly cluster status "$job"
podly cluster logs --follow "$job"
podly cluster collect "$job" first-result
cat first-result/message
```

`submit` prints the job ID. Jobs start in `/job`. Write results under `output/`. The worker streams logs and returns files even after failure.

- `podly cluster status` lists active jobs, the whole queue and ten recent finishes. Add `--all` for older jobs. Use `status ID` for details or `podly cluster dashboard` for continuous updates.
- `podly cluster wait "$job" --timeout 60s` waits for execution, final logs and results to reach the server. A timeout leaves the job unchanged. Use `podly cluster cancel "$job"` to stop it.
- `submit --wait` and `resubmit --wait` wait for the same delivery and print final status. Use `logs` for stdout and `logs --stderr` for stderr.
- `collect` waits for delivery and creates a new directory. It never overwrites one. The directory defaults to the job ID. On timeout, `collect` reports the last known queue position if available.

Select individual paths with `--only`. For a new job, `submit --collect DIR` waits and copies the results. Omit `--wait`.

```sh
podly cluster collect "$job" selected --only message
podly cluster submit --collect second-result --cmd 'date >output/when'
```

## Scripts and files

```sh
printf 'hello\n' >message.txt
printf '#!/usr/bin/python3\nimport sys\nprint(open(sys.argv[1]).read().strip())\n' >run.py
chmod +x run.py
script=$(podly cluster submit --input message.txt ./run.py -- input/message.txt)
podly cluster logs --follow "$script"
printf 'echo from-stdin\n' | podly cluster submit --wait -
```

- **Script.** Podly uploads and runs `./input/run.py` directly. The image needs the interpreter in its shebang. Put arguments after `--`.
- **Bash.** Use `--cmd` or `-` for standard input. Both use Bash with `set -euo pipefail`. A failed pipeline fails the job. Use `${NAME:-default}` for optional variables.
- **Image program.** Use `--entrypoint /absolute/path` or `--entrypoint default` for the image's own entrypoint. For example, `podly cluster submit --entrypoint /bin/echo -- ready`.

Put Podly options before `--`. Everything after it passes literally to the program or script.

`--input PATH` copies a file or directory into `input/` and follows symbolic links. `--worktree DIR` copies tracked and unignored Git files into `worktree/` and preserves links. Repeat `--exclude PATH` to omit worktree paths. Each job gets private writable copies.

## Build and distribute an image

Jobs use the cluster default image unless you specify `--image`. They do not inherit sandbox tools, settings or mounts. Package dependencies for offline use.

Build **inside a sandbox started with `podly run --cluster`**. `FROM` uses the sandbox's Podman store or an allowed registry. The cluster default and published names are for job submission. The host's `localhost/podly-base` is absent from a fresh sandbox. Load it there or use a registry reference.

For the Debian example, run `podly allow .docker.io .docker.com deb.debian.org` on the host if needed. Docker Hub can redirect to a storage host. Allow that hostname too if the proxy blocks it.

```sh
mkdir job-image
echo ready >job-image/message
cat >job-image/Containerfile <<'EOF'
FROM docker.io/library/debian:trixie-slim
COPY message /message
ENTRYPOINT ["/bin/cat", "/message"]
EOF
image=$(podly cluster build --image demo job-image)
podly cluster images
podly cluster submit --dry-run --image demo --mount output:/results --entrypoint default
demo=$(podly cluster submit --image demo --entrypoint default)
podly cluster logs --follow "$demo"
podly cluster submit --image "$image" --cmd 'cat /message >output/copy' --collect from-image
cat from-image/copy
```

For Debian packages, add this after `FROM`. A private group for `_apt` avoids the unmapped group ID 65534 in a nested build.

```dockerfile
RUN groupadd --system apt-download && usermod -g apt-download _apt \
    && apt-get update && apt-get install -y --no-install-recommends make \
    && rm -rf /var/lib/apt/lists/*
```

`cluster build --image demo` publishes the image for this project and prints its immutable `sha256:` ID. Workers fetch missing layers automatically. Rebuilding updates the name `demo`. Queued jobs keep the original ID.

`cluster images` lists the default ID and this project's published names and IDs. `submit --dry-run` shows the resolved ID and any extra mounts. For example, `--mount output:/results` makes `output/` available at `/results` too.

For a local export, use `--output type=local,dest=./export` with or without `--image`. Podly confirms the destination on stderr. Use `--target STAGE` to select a build stage.

## Chain jobs

Queue two tests. Each waits for the build and gets a private copy of its result.

```sh
build=$(podly cluster submit --require-output app --cmd \
  'printf "#!/bin/sh\necho ready\n" >output/app; chmod +x output/app')
a=$(podly cluster submit --after "$build/app:runner" --cmd './input/runner')
b=$(podly cluster submit --after "$build/app" --cmd './input/app | grep ready')
podly cluster wait "$a" "$b" --timeout 60s
```

`--after ID` waits for success. Append `/app` to copy `output/app` to `input/app`. Append `:runner` to rename the copy. Repeat `--after` for several inputs with distinct names.

Paths for `--after`, `--only` and `--require-output` are relative to `output/`. With `--require-output app`, the build fails unless `output/app` is a regular file. If Podly already knows a requested file is missing, it rejects the submission. If it learns this later, the consumer fails with `missing_dependency` before launch.

A producer must succeed. To keep build artifacts available when tests fail, submit the build and tests as separate jobs. To send a smaller executable, use `strip -o output/game worktree/target/debug/game` in an image with `strip`.

## Diagnose a failure

This job exits with code 7. Read stderr, inspect the job and replace it.

```sh
bad=$(podly cluster submit --cmd 'echo "missing input" >&2; exit 7')
podly cluster wait "$bad" || podly cluster logs "$bad" --follow --stderr
podly cluster status "$bad" --json
fixed=$(podly cluster resubmit "$bad" --cmd 'echo fixed')
podly cluster wait "$fixed"
```

| Symptom | Check |
|---|---|
| Rejected | Preview with `--dry-run`. Omit `--wait`, `--collect`, `--timeout` and `--quiet` |
| Queued | Read the reason in `podly cluster status ID`. Check capacity, tags and exclusive jobs |
| Starting | Check `status ID` for image or input downloads. The time estimate covers the current transfer |
| Waiting or blocked | Inspect the producer. Replace a failed producer to unblock consumers |
| Failed | Check `cause`, `exit_code` and both log streams |
| Missing program | Check the job image, interpreter and executable bit |
| Missing files | Check `results.delivery` and `results.problem`. Collect available files even after failure |

`resubmit ID` takes a **complete new job**. Repeat the command and all necessary options in the original project. Podly reads the current files. Waiting jobs follow the replacement. Podly never retries automatically.

## Choose a worker

The default request is **1 CPU, 4 GB RAM, 1 GB scratch space and no GPU**. Jobs have no default time limit.

```sh
podly cluster submit --dry-run --cpus 2 --ram-gb 6 --cmd 'echo ready'
podly cluster submit --cpus 2 --ram-gb 6 --time-limit 30m --wait \
  --cmd 'echo "$PODLY_CPUS CPUs, $PODLY_RAM_GB GB"'
```

`--dry-run` checks files, permissions, dependencies and worker offers without uploading or reserving resources. A **matching** worker could run the job when idle. An **available** worker has room now. The preview explains why a match must wait (`unavailable_workers` in JSON).

In `podly cluster workers`, **exclusive** means one assigned job has the worker to itself. **Reserved** means the worker sets aside resources for one ready job that has waited 30 seconds. Later jobs can use the remaining capacity. For example, a CPU build can run while a graphics job waits for a GPU.

- `--worker NAME` selects one worker. Repeat `--tag TAG` to require several tags. `--exclusive` runs the job alone.
- `--gpus 1 --gpu-model L4 --gpu-memory-gb 20` requests one GPU with at least 20 GB. A mismatch shows each worker's models and memory per GPU in MiB. Use the full model name. Matching ignores case and accepts names without the NVIDIA prefix.
- `--scratch-gb N` reserves space on workers with a scratch budget. A job can exceed this reservation.
- `--force` queues a job even if no online worker matches. It can wait indefinitely.

Set build parallelism with `$PODLY_CPUS`. `nproc` can count the whole machine. CPU limits can slow a build. Exceeding the RAM limit can kill it. Workers marked **accounting only** reserve CPU and RAM without enforcing limits. At `--time-limit` the worker kills the job immediately. Cancellation allows ten seconds after SIGTERM.

## Reuse a build directory

In a Git worktree with a Makefile, run this twice. The worker needs at least two CPUs and the image needs `make`.

```sh
inc=$(podly cluster submit --worktree . --incremental game --cpus 2 \
  --cmd 'cd worktree; echo "$PODLY_INCREMENTAL"; make -j"$PODLY_CPUS"')
podly cluster logs --follow "$inc"
podly cluster wait "$inc"
```

Keep generated files under `worktree/`. Podly applies source edits, additions, renames and deletions. **A failed build can leave files for the next run.** Write to a temporary file and rename it on success, or use `.DELETE_ON_ERROR:` in a Makefile.

Each worker keeps its own last build. You can alternate branches in one workspace. Podly refreshes submitted sources and keeps generated files. Use separate names if your build tool misses source changes or the builds need independent generated files.

The first run prints `fresh`. The next prints `reused` if it kept the previous build's files. After delivery, `podly cluster status ID` shows the decision (`workspace_reuse` in JSON). Expect `fresh` in these cases.

- The previous build on this worker changed a submitted source, was canceled, timed out or had a worker error.
- Its exit code was 125 or higher (`workspace_previous_exit_code` in JSON). Podly keeps builds after exit codes 0 through 124 and missing required output.
- The saved directory is missing (`missing`) or the worker host rebooted (`host_rebooted`). Restarting the worker service alone preserves saved builds.
- The image ID, uploaded script, `--input` files or files copied with `--after` changed. An ordering dependency (`--after ID`) adds no files.

Saved builds have no fixed expiry. The worker can evict them to meet its cache limit or free disk space.

Once dependencies and the workspace are ready, Podly waits up to 30 seconds for the previous worker if it is online, matches the request and ran the same image. The worker checks for the saved build only after assignment.

Builds with the same project, worktree path and name run in sequence. A sandbox and its host share the workspace for the same checkout. Use a different name if you replace a checkout at the same path.

## Clean up

Preview cleanup first. On the server, cleanup by age covers **every project**. A sandbox can clean up only its own project.

```sh
podly cluster cleanup --older-than 7d --dry-run
podly cluster cleanup "$bad" --dry-run
```

Collect what you need before removing results. For one job, run `podly cluster cleanup ID`. For cleanup by age, replace `--dry-run` with `--yes`.

## Reference

### Job environment

The job starts in writable `/job` with `HOME=/job`. Use `--env NAME=VALUE` for each variable. Podly reserves `PODLY_` names and sets `PODLY_TASK_ID`, `PODLY_CPUS` and `PODLY_RAM_GB`.

The image root is read-only. Use `--mount tmp:/home/dev` for an empty writable directory or `--mount output:/results` for another path to `output/`. A mount hides the image files at its destination. Image `VOLUME` paths use memory and disappear after the job. `--shm-size 512m` sets the private shared memory size.

Mount sources are `input`, `worktree`, `output` and `tmp`. With shared storage enabled, `shared/data` and `shared/output` are read-only. `shared-output` is writable by this job.

### Project

The host uses the nearest `.podly` up to the Git root, or the current directory if none exists. A sandbox keeps the project selected at launch. `--worktree` leaves the project unchanged.

Each submission refreshes the script and inputs. The client and worker transfer only missing content. If a symlink replaces a worktree directory, Podly skips files Git still tracks under it.

### Replace a job

Replace queued, failed, canceled or lost jobs. For running jobs, wait or cancel first. A successful job can be replaced only after worker removal. Replacements get new IDs and keep the original queue position if still queued. Already assigned jobs keep their inputs.

### Free disk space

| Option | Removes |
|---|---|
| None | Inputs and results of the selected jobs |
| `--logs` | Also stdout and stderr |
| `--clean-shared-output` | Also the shared output of the jobs. Check for active readers first |
| `--images` | With `--older-than`, also images that nobody has published or used for that long |

Cleanup keeps job records, files needed by unfinished jobs and pending deliveries from registered workers. It keeps named images, the cluster default and images of unfinished jobs.

### Lost jobs and removed workers

A job can be **lost** after worker removal or server disk loss. Replacing it requests cancellation, but the original can keep running until its worker reconnects. Check the worker first if overlap would cause problems.

Worker removal invalidates earlier assignments (`"invalidated": true`). New and waiting jobs cannot use them with `--after`, even after success. Only a replacement unblocks waiting jobs.

After removal, `logs` prints available bytes and warns on stderr. Rejoin the original worker to recover missing files before cleanup permanently ends delivery.

### Repeat a submission without a reply

Check `podly cluster status JOB_ID`. To repeat the same submission, copy `--id JOB_ID@SERVER_ID` from the error. Use the original files and settings. Omitting `--id` creates a separate job.

If `cluster build` loses the reply, the server may have moved the name. The error includes the new image ID. Use that ID with `--image` to request the exact build.

### Exit codes

| Code | `submit --wait` and `wait` | `collect` and `submit --collect` | `logs --follow` |
|---|---|---|---|
| 0 | All jobs succeeded and delivery completed | The job succeeded and all promised files arrived | The log is complete |
| 1 | A job failed, including `missing_dependency`, or delivery failed | The job was unsuccessful, the delivery is incomplete or the download failed | The log is incomplete |
| 2 | A job was canceled, is `not started` or is lost | | |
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
| `replaced` | Was replaced while queued |
| `timed_out` | Reached `--time-limit` |
| `missing_output` | Failed because a required output was absent. Delivery of the remaining files can still be complete |
| `missing_dependency` | Failed before launch because a producer left no such file |
| `other` | Read `reason` |

| `results.delivery` | Files |
|---|---|
| `complete` | The server got everything. If `problem` is not empty, the worker skipped files that cannot be sent |
| `incomplete` | The worker found an invalid `output/` directory or a required file or log went missing after success. `results.missing_logs` lists the logs |
| `lost` | A server that lost its disk had the only copy |

`replaced_by` gives the immediate replacement's ID when known. Jobs that already finished keep their original cause. `resolved_after` lists the current producers.

A successful job stays successful after an incomplete delivery. The client still copies the available files. `submitted_at`, `assigned_at` and `finished_at` give server times in Unix seconds, or `null` when unknown. Assignment reserves resources before downloads. Finish marks the end of execution.

`queue_position` counts from 1 among the `queue_size` visible unassigned jobs, including waiting and blocked jobs. Resources and dependencies can change start order. `workspace` names the incremental build. Worker names reflect current registrations.

### Transfer sizes

- `submit --dry-run` estimates downloads before cache savings. It counts local files and bytes, selected dependency files (`dependency_bytes`) and image blobs (`image_bytes`). Unknown sizes are `null`. In `status ID`, `details.input.size` is the size of the file manifest.
- During a download, `incoming` shows `received`, `bytes` and the rate in `bytes_per_sec` when known. `image` is true for an image download. A timed-out `wait` keeps the last report.
- After delivery, `stats` shows preparation, execution and delivery times in milliseconds when known. `stats.inputs` counts local and upstream files by path (`bytes`) and by content (`unique_bytes`). `downloaded_bytes` and `cached_bytes` exclude images and manifests.

`results.files` and `results.bytes` cover the whole job. With `collect --json` or `submit --collect DIR --json`, `collected` describes the local copy after any `--only` selection. It appears only when the client creates the destination, even if the job failed.

```json
{"collected":{"destination":"pictures","files":1,"bytes":783758}}
```

Totals count regular files once per path. The destination is the supplied path or the job ID by default. A non-UTF-8 path appears as `null`.

On a collection error or timeout, `error` accompanies the last known job status. If the client received no status, `state` is `error`.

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
- `wait --any` considers jobs whose wait is over. It selects the earliest recorded finish time, then the lowest ID. `wait --any --json` always prints an array. The selected job has `selected: true`.
- `cleanup --json` has the fields `server`, `shared` and `logs` for each group of files. `true` means removed, or selected in a dry run. `false` means skipped. `null` means the client could not confirm the result. In a row with `image: true`, `id` is the ID of a removed image.

### Symbolic links

- The worker returns relative links that stay inside `output/` and skips all others. A target may start with `../`. The worker skips a target such as `dir/../file`, because `dir` could be another link.
- With `--only`, the client copies the link itself. Select the target separately.
- With `--after`, each link must point inside the selected directory. The target may be missing. Select a directory that contains the link and the target.
- A path for `--after` cannot contain a colon.

### Logs and limits

`podly cluster logs` writes raw bytes. The dashboard displays ANSI colors from the job. For example, use `cargo test --color=always` in a job or `NO_COLOR=1 podly cluster dashboard` for a plain view.

The server retains the first and last parts of long logs, up to 64 MiB each for stdout and stderr. `logs` then warns on standard error. Results have no size limit.
