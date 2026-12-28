# Changelog

<!-- At release time, rename Unreleased to `vA.B.C - YYYY-MM-DD`
     The release workflow copies that section into GitHub Releases. -->

## Unreleased

- **"Worker" replaces "node" everywhere.** `podly cluster nodes` is now `podly cluster workers`, and `submit --node` is `--worker`. In JSON, `task.json` and `runtime.json`, `node` is now `worker`, `target_node` is `target_worker`, and `matching_nodes`, `available_nodes` and `blocked_nodes` end in `_workers`. In `.podly/cluster_config.toml`, `default_node` is `default_worker`. The old names no longer work.
- **Job dependencies.** `submit --after ID` starts a job after job `ID` has succeeded. `--after ID/FILE` also copies `FILE` from the `output/` of job `ID` to the `input/` of the new job. If an upstream job fails, its downstream jobs are `blocked` and keep their places in the queue.
- **`resubmit` replaces the old job.** `resubmit ID` accepts the options of `submit`, so you can send fixed code or change a queued job. Downstream jobs of the old job then wait for the new job. Running and successful jobs can no longer be resubmitted. In JSON, the field `copy_of` is now `replaces`.
- **Project upload.** `submit --worktree DIR` sends a git folder as it is on disk. Uncommitted and new files are included. Files that git ignores are not. `--exclude PATH` leaves out a file or folder.
- **Mailbox on NFS.** Commands and workers on the NFS server no longer fail with `Resource temporarily unavailable (os error 11)` when another machine has just written a record. Podly now waits until the record is readable. Errors about unreadable records name the schedule database, and warnings from `wait` name the job.
- **Faster builds.** Every job sees its own folder at the same path, `/podly-scratch/job`. Cargo, CMake and ccache can therefore reuse earlier work from a shared build cache. In a test with Cargo, the time to rebuild a project's own crates fell from 3.5 s to 0.7 s. The job reference explains how jobs can share a build cache safely.
- **Environment.** Workers now read `env.txt`, like sandboxes. All jobs on a worker can read these variables. An empty `.podly/env.txt` in the worker's project sets no variables.
- **Base image.** New tools include `make`, `patch`, `rsync`, `sqlite3`, `unzip`, `xz` and `zstd`, and Python's pip, venv and YAML. tmux now comes from Debian backports, so that pasting several lines into Claude Code no longer inserts `[27;5;106~`. Run `podly build` to update the image. The sandbox guide and `podly init` show how to add compilers and Node.js to a project.
- **Dashboard.**
  - A colored frame marks the active list. Shift+Tab selects the previous list. Only Enter opens an item, and only Esc or Backspace goes back.
  - Space shows or hides the charts of the selected worker in the overview. `e` shows or hides the charts of all workers. All charts in the overview have the same size and time axis.
  - The job list contains all queued jobs. ↓ on the last job loads older finished jobs. The list shows when each job started and the last error line of failed scripts.
  - On a job page, ← and → switch between logs, files and script, and `d` and `u` scroll by half a page. Page Up and Page Down no longer skip lines. The page shows when the job was submitted, started and finished, in UTC.
- **JSON.**
  - `submit --wait --json` immediately prints `submitted ID` to stderr. stdout still contains only the result.
  - `wait --json` and `submit --wait --json` include `output_directory`. If `wait` stops early, the output contains the last known state of each unfinished job.
  - `status ID --json` and `submit --dry-run --json` show the command and the inputs. For submitted jobs, each input and the worktree have a SHA-256 digest.
  - `status ID --json` no longer has the field `queued`. Use `state`, which has the new values `waiting`, `blocked` and `replaced`.
  - The job list has `submitted_utc`, `started_utc` and `finished_utc`. `worker` is null, not `-`, for a job that no worker has claimed.
  - `cpus_used` and `ram_gb_used` replace the percentages, for each worker and for each job. While an exclusive job runs, its worker reports no free CPUs, RAM or GPUs.
  - `podly commands --json` describes every argument and option. `podly commands cluster submit --json` describes one command. The field `flags` is now `options`.
- **`wait`.** The exit code is 5 for a blocked job, and 3 if the mailbox folder does not exist. While a worker is silent, `wait` reports its jobs as `lost`, like `status`.
- **Stopping.** `podly stop` and `podly worker stop` finish even if Podman reports an error after it has removed a container. On Ubuntu 26.04, Podman reports `kill network process: permission denied` when the last container stops.
- **Job details.** `status ID` shows the queue position and the jobs ahead, the project folder from which the job was submitted, and how much of the time was spent on copying. `status --mine` lists only jobs submitted from the current project folder. In JSON, the new fields are `queue_position`, `ahead`, `submitted_from`, `copy_in_sec`, `script_sec` and `copy_out_sec`.
- **Job output.** `status`, `wait` and the job list remove color codes from the last lines of a job. Previously, they showed codes such as `[31m`. `GPU IDs` replaces `GPUs` for the numbers of the assigned GPUs.
- **Inside a sandbox.** `podly info` refers to the host instead of showing wrong values. `podly cluster spec` links to the documentation on GitHub.
- **Error checks.**
  - `submit --dry-run` refuses inputs that `submit` would refuse, such as unreadable files.
  - `status`, `logs`, `cancel` and `cleanup` refuse an empty mailbox folder, such as a share that is not mounted. Previously, these commands reported that there were no jobs.
  - If another worker already uses the scratch folder, `worker start` names that worker. Previously, `worker start` suggested killing the process of that worker.

**Upgrading from v0.3.0.** Podly 0.4.0 refuses mailboxes from v0.3.0. Replace `/mnt/cluster` with the path of your share on each machine.

```sh
# 1. Once: wait until no job is queued or running. Podly does not move jobs to the new mailbox.
#    The container of the worker still has podly 0.3.0, even if you have already installed 0.4.0.
worker=$(podman ps --filter label=podly.kind=worker --format '{{.Names}}')
podman exec "$worker" podly cluster status

# 2. On every machine: stop the worker and remove its container.
worker=$(podman ps --filter label=podly.kind=worker --format '{{.Names}}')
podman stop -t 90 "$worker" && podman rm "$worker"

# 3. On every machine: stop each sandbox that was started with --cluster.
#    Until then, the sandbox keeps podly 0.3.0 and the old mailbox.
podly ls
podly stop NAME

# 4. On every machine: install podly 0.4.0. Then update the images, in the project folder of the worker.
cargo install --locked --git https://github.com/nik-sm/podly --bin podly
podly build

# 5. On every machine: remove secrets from these files. All jobs can now read the variables.
cat ~/.config/podly/env.txt .podly/env.txt

# 6. Once: create a new mailbox folder. Workers refuse an empty folder at the old path.
mkdir /mnt/cluster/mailbox-0.4

# 7. On every machine: start the worker, in the same project folder. --save stores the new mailbox path.
#    If your shell settings set PODLY_MAILBOX, change the path there too.
podly worker start --mailbox /mnt/cluster/mailbox-0.4 --save

# 8. Once: check that all workers are online and can run a job.
podly cluster workers
podly cluster submit --cmd 'podly --version' --wait

# The outputs of old jobs stay in the old mailbox.
ls /mnt/cluster/mailbox/delivery/*/output
```

If `.podly/cluster_config.toml` of a project has `default_node`, rename it to `default_worker`.

## v0.3.0 - 2026-12-25

- **Sandbox.** `podly run` and `podly tmp` run commands and coding agents in rootless Podman, with network access limited to an allowlist. New or changed `.podly/` project settings need your approval.
- **Cluster.** `podly worker` and `podly cluster` run jobs on Linux machines that share a filesystem, without a server. A job starts at most once.
- **Database.** `podly db` keeps a transactional key-value map in ordinary files.

**Upgrading from v0.2.0.** Poddo is now Podly. Rename each project's `.poddo/` folder to `.podly/`. Under `~/.config/` and `~/.local/state/`, rename `poddo/` to `podly/` or merge the folders if both exist. Review your settings with `podly info` (formerly `poddo describe`). Use `podly run` for persistent sandboxes and `podly tmp` for disposable ones. Start cluster workers with a fresh mailbox.
