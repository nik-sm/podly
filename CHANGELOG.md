# Changelog

<!-- At release time, rename Unreleased to `vA.B.C - YYYY-MM-DD`
     The release workflow copies that section into GitHub Releases. -->

## Unreleased

- **Cluster setup.** A central server with local SQLite storage replaces the shared mailbox. Workers connect over TLS on port 7312. `podly cluster init` and `podly cluster join` run in the foreground by default. Add `--install-services` to start at boot. See the [operator guide](docs/cluster-operations.md).
- **Jobs.** Each job runs offline in a private container. The default request is 1 CPU, 4 GB RAM, 1 GB scratch space and no GPU. Set `--cpus` and `--ram-gb` for larger builds. Jobs have no default time limit. Workers need explicit `--no-enforce-resource-limits` consent when CPU and RAM enforcement is unavailable.
- **Builds.** Agents in `podly run --cluster` can build project images, submit commands and scripts, reuse named incremental workspaces and pass results to other jobs with `--after`. The server pins the image ID at submission. See the [job guide](docs/jobs.md).
- **Files.** Podly transfers missing file contents, streams logs and returns results after success or failure. The server keeps files until explicit cleanup. The optional shared volume exposes datasets and live output across projects.
- **Recovery.** `resubmit ID` takes a complete new job. Waiting consumers follow the new job ID. Replacing a lost job requests cancellation of the original when the worker reconnects. A lost submission reply includes a retry option tied to the original server. Workers enforce job deadlines locally. A drain verifies completion and delivery. Podly checks final shared output size before success.
- **Scripts.** Rejected submissions with `--json` report the error on both streams and return a nonzero exit code. `wait --any --json` always prints an array, including for one job.
- **Worker settings.** Use `podly worker start --reset` for defaults and `--enforce-resource-limits` to require CPU and RAM limits. Add `--save` to keep changes. The worker tests each offered GPU before accepting jobs.
- **Container runtime.** Use `--runtime runc` or `--runtime crun` on `cluster join` or `worker start` to select the runtime for jobs and worker checks. Add `--save` to keep the choice. Use `--runtime default` to restore Podman’s choice.
- **Recovery.** Workers apply cancellations before processing new assignments. A successor server keeps the recorded producers and project for recovered jobs. Lost producers block consumers. Cleanup skips uploads in progress. Retries preserve completed cleanup.
- **Worker removal.** The server refuses to remove online workers. Stop the worker first. Removal revokes registration and leaves running containers and shared files alone.
- **Operations.** The read-only dashboard shows workers, queue reasons, logs and transfers. Podly supports explicit resubmission, draining, startup checks, saved worker settings and cleanup previews.
- **Removed interfaces.** The shared mailbox, `podly db`, `podly-db`, `--spec`, `.podly/cluster_config.toml` and `worker_config.toml` are retired. Use submission flags and save worker settings with `--save`.
- **Base image.** New tools include `make`, `patch`, `rsync`, `sqlite3`, `unzip`, `xz` and `zstd`, and Python's pip, venv and YAML. tmux now comes from Debian backports, so that pasting several lines into Claude Code no longer inserts `[27;5;106~`. Run `podly build` to update the image. The sandbox guide and `podly init` show how to add compilers and Node.js to a project.
- **Stopping.** `podly stop` finishes even if Podman reports an error after it has removed a container. On Ubuntu 26.04, Podman reports `kill network process: permission denied` when the last container stops.
- **Inside a sandbox.** `podly info` refers to the host instead of showing wrong values.
- **JSON.** `podly commands --json` describes every argument and option. `podly commands cluster submit --json` describes one command. The field `flags` is now `options`.

**Upgrading from v0.3.0.** Podly does not move jobs to the new job queue. Before you install the new version, wait until no job is queued or running, copy the outputs that you need, and stop each worker with `podly worker stop`. Also stop each sandbox with `podly stop`, because the new version cannot enter a sandbox that an older version started.

## v0.3.0 - 2026-12-25

- **Sandbox.** `podly run` and `podly tmp` run commands and coding agents in rootless Podman, with network access limited to an allowlist. New or changed `.podly/` project settings need your approval.
- **Cluster.** `podly worker` and `podly cluster` run jobs on Linux machines that share a filesystem, without a server. A job starts at most once.
- **Database.** `podly db` keeps a transactional key-value map in ordinary files.

**Upgrading from v0.2.0.** Poddo is now Podly. Rename each project's `.poddo/` folder to `.podly/`. Under `~/.config/` and `~/.local/state/`, rename `poddo/` to `podly/` or merge the folders if both exist. Review your settings with `podly info` (formerly `poddo describe`). Use `podly run` for persistent sandboxes and `podly tmp` for disposable ones. Start cluster workers with a fresh mailbox.
