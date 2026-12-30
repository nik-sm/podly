# Changelog

<!-- The release workflow copies the section headed by the version tag. -->

## v0.4.0

**Upgrading from v0.3.0.** The new server cannot import jobs from the shared mailbox. Let queued and running jobs finish and copy the outputs you need. Use the old binary to stop each worker with `podly worker stop` and each sandbox with `podly stop`. Upgrade the server, workers and clients together to the same build. Podly cannot re-enter sandboxes that an older version started.

**Upgrading from a development build.** Podly refuses earlier development versions of the server and worker databases. Finish jobs and collect results with the old build. Stop the old cluster and use a fresh `PODLY_STATE_DIR` on each machine. Never copy the old cluster state.

- **Cluster setup.** A central server stores the queue in a local SQLite database. Workers connect over TLS on port 7312. `podly cluster init` and `podly cluster join` run in the foreground by default. Add `--install-services` to start at boot. See the [operator guide](docs/cluster-operations.md).
- **Jobs.** Each job runs offline in a private container. The default request is 1 CPU, 4 GB RAM, 1 GB scratch space and no GPU. Set `--cpus` and `--ram-gb` for larger builds. Workers enforce `--time-limit` locally. Jobs have no default time limit.
- **Builds.** Agents in `podly run --cluster` can build project images, submit commands and scripts, reuse named workspaces and pass results to other jobs with `--after`. The server pins the image ID at submission. Host and sandbox builds can share a workspace for the same checkout. See the [job guide](docs/jobs.md).
- **Worker settings.** Use `podly worker start --reset` for defaults and `--save` to keep changes. Workers require CPU and RAM limits unless the operator supplies `--no-enforce-resource-limits`. Use `--runtime` to select `runc`, `crun` or Podman’s default for jobs and startup checks. The worker tests each GPU the operator offers.
- **Monitoring.** The read-only dashboard shows workers, queue reasons, logs, file sizes, transfer rates and estimated time remaining. Completed jobs show phase times and input cache reuse. `podly cluster doctor` checks the local server. `podly worker doctor` checks the worker’s saved settings and accepts a worker service that you stopped on purpose.
- **Waiting.** `podly cluster wait` reports job outcomes. Use `collect` to wait for the files. Use `podly worker stop --drain --wait` to finish assigned jobs, confirm delivery with the server and wait for worker exit.
- **Recovery.** Podly never retries jobs automatically. If a submission loses its reply, the client prints a retry option for the original server. `podly cluster resubmit ID` takes a complete new job. Waiting consumers follow the new ID. A disconnected worker can keep running the original job until the worker receives the cancellation.
- **Worker removal.** Stop the worker before removal. The server refuses removal for ten seconds after each worker report and protects existing registrations for ten seconds after restart. Removal blocks new and waiting jobs that depend on any of the worker’s earlier assignments, including successes. Rejoining can recover files. Only explicit replacement can unblock those dependencies. Already assigned jobs keep their inputs.
- **Files and cleanup.** Workers stream logs and return results after success or failure. The optional shared volume exposes datasets and live output across projects. Cleanup skips pending uploads from registered workers. After removal, cleanup of a finished job permanently ends any incomplete delivery. Cleanup keeps logs and shared output unless you request deletion.
- **Images.** `podly cluster cleanup --older-than 7d --images` also removes published images that nobody needs. Workers remove unused images that Podly fetched when disk space is low.
- **JSON.** Job status has a `cause`, such as `exited`, `canceled` or `timed_out`, and `results.delivery`. The texts in `reason` and `problem` are only for people. `podly commands --json` describes every argument and option. The field `flags` is now `options`. A rejected submission with `--json` reports the error on both streams and exits with a nonzero code. `wait --any --json` always prints an array, even for one job.
- **Removed interfaces.** Podly no longer supports the shared mailbox, `podly db`, `podly-db`, `--spec`, `.podly/cluster_config.toml` and `worker_config.toml`. Use submission flags and save worker settings with `--save`.
- **Base image.** New tools include `make`, `patch`, `rsync`, `sqlite3`, `unzip`, `xz`, `zstd` and Python’s pip, venv and YAML. tmux from Debian backports fixes multiline pastes in Claude Code. Run `podly build` to update the image.
- **Sandboxes.** Removing a project's approved `.podly/` files now requires approval even when the whole folder disappears, and in every subfolder. `podly stop` finishes even if Podman reports an error after removing a container. Inside a sandbox, `podly info` directs you to the host for host settings.

## v0.3.0 - 2026-12-25

- **Sandbox.** `podly run` and `podly tmp` run commands and coding agents in rootless Podman, with network access limited to an allowlist. New or changed `.podly/` project settings need your approval.
- **Cluster.** `podly worker` and `podly cluster` run jobs on Linux machines that share a filesystem, without a server. A job starts at most once.
- **Database.** `podly db` keeps a transactional key-value map in ordinary files.

**Upgrading from v0.2.0.** Poddo is now Podly. Rename each project's `.poddo/` folder to `.podly/`. Under `~/.config/` and `~/.local/state/`, rename `poddo/` to `podly/` or merge the folders if both exist. Review your settings with `podly info` (formerly `poddo describe`). Use `podly run` for persistent sandboxes and `podly tmp` for disposable ones. Start cluster workers with a fresh mailbox.
