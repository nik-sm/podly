# Changelog

<!-- At release time, rename Unreleased to `vA.B.C - YYYY-MM-DD`
     The release workflow copies that section into GitHub Releases. -->

## Unreleased

- **A new job queue replaces the old one.** One machine runs a server, and workers join it with an invitation. The machines no longer need a shared folder, and need not know each other's names. A running job survives the loss of the server, and each job runs in a container of its own. `submit --input` and `--worktree` send files, `collect` gets the results, and unchanged files are never sent twice. The new job queue is not complete yet. The README says what is missing.
- **Removed:** the mailbox, `podly db`, the Rust library `podly-db`, `podly run --cluster`, `.podly/cluster_config.toml` and `worker_config.toml`.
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
