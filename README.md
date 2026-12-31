# Podly

<p align="center">
  <img src="docs/assets/logo.webp" alt="podly" width="288">
</p>

Podly runs coding agents in rootless Podman sandboxes. A Podly cluster lets several agents submit jobs to a pool of Linux machines. The local sandbox runs on Linux and macOS.

## Install

Put a [release binary](https://github.com/nik-sm/podly/releases) on your `PATH`. To build from a checkout with Rust 1.89 or later, run the following command in the repository root.

```sh
cargo install --path . --locked
```

Install [Podman](https://podman.io/docs/installation) 4.3 or later for the current user. On macOS, initialize and start the Podman machine. Run `podly` for an overview. Add `--help` to any command for details.

## Start a sandbox

Run the following command in the project folder.

```sh
podly run
```

The first start builds the images. Run your coding agent inside the sandbox. Type `exit` to leave the shell. The sandbox keeps running until the host reboots or the operator stops the sandbox.

From another host terminal in the project folder, inspect the settings, allow a site until the sandbox stops and run a disposable offline command.

```sh
podly info
podly allow docs.rs
podly tmp --offline -- whoami
podly stop
```

A Squid proxy limits network access to allowed hosts. The default list supports Claude Code and Codex. Run `podly init` for project settings. The [sandbox guide](docs/sandbox.md) covers sign-in, packages, volumes, local models and offline use.

## Start a cluster

For a server and two workers that keep running after logout, follow the [cluster setup runbook](docs/cluster-setup.md). It includes a connection test and shows how to join remote workers over SSH. Upgrading from v0.3.0? Read the [migration notes](CHANGELOG.md#v040) first.

On the server, build the default image and start the server in the foreground.

```sh
podly build
podly cluster init
```

Run `podly cluster invite` in another server terminal. On each worker, run `podly cluster join HOST` with the server name or IP address and enter the private ten-minute code. Workers fetch images from the server. Only the server needs an incoming TCP port, normally 7312. Podly uses TLS. The [operator guide](docs/cluster-operations.md) includes an SSH tunnel example, a single-machine setup and optional boot services.

Submit from the server or from an agent sandbox that the operator started with `podly run --cluster`.

```sh
podly cluster workers
job_id=$(podly cluster submit --cmd 'echo started; echo hello >output/message')
podly cluster collect "$job_id" results
cat results/message
```

Each job runs in a private offline container. **The default request is 1 CPU, 4 GB of RAM, 1 GB of scratch space and no GPU.** Increase `--cpus` and `--ram-gb` for large builds. Jobs have no default time limit.

The worker streams logs and sends results when the job ends. The server keeps files until explicit cleanup. Preview bulk cleanup carefully because host commands cover all projects. Each job starts at most once. Podly never retries automatically.

Use `podly ls` on the server to find a sandbox started with `podly run --cluster`. From any directory, `podly attach NAME -- podly cluster status` shows a summary of the project’s jobs. The [sandbox guide](docs/sandbox.md#2-leave-and-return) shows how to resume a tmux session over SSH.

- [Run jobs](docs/jobs.md) covers scripts, files, build images, dependencies, incremental builds and cleanup. Read it offline with `podly cluster guide`.
- [Operate a cluster](docs/cluster-operations.md) covers worker settings, limits, monitoring, shared storage and recovery.
- [Cluster design](docs/cluster-design.md) explains scheduling, isolation and failure guarantees.

## Safety and known limits

- **Project files.** Podly mounts the project folder writable. An agent can change source files, Git settings, editor settings and secrets. Host commands, including Git and editors, can run code an agent wrote. Review changes from an untrusted agent before using the project on the host.
- **Network access.** An agent can send readable files to any allowed site. Provider-side web search runs outside the sandbox proxy.
- **Sandbox images.** Host builds of the sandbox image have direct internet access, even with `--offline`. Review changes to `.podly/` on the host, including removed files. Podly applies changes only after approval. Avoid linking host settings to project files.
- **Job images.** The agent builds job images inside the sandbox under the sandbox network policy. Cluster access grants a project socket and the additional container permissions needed for rootless Podman. The agent cannot use the host Podman socket through Podly.
- **Shared state.** Sandboxes on one account share agent logins, transcripts and settings. Cluster workers are trusted. Joined machines can inspect every job and result. The optional shared volume exposes datasets and live output across projects.
- **Additional permissions.** Host mounts, devices, capabilities and custom security options can weaken isolation.
- **Cluster records.** Never copy, restore or share a live or old cluster state directory. Restoring a VM snapshot can let a job start twice. Save important results separately.

## Development

See [example settings](examples/README.md), [development instructions](AGENTS.md) and [models and tests](verification/README.md).

## Uninstall

1. Drain each worker with `podly worker stop --drain --wait`. Stop foreground servers with Ctrl+C. Run `podly cluster uninstall-services` on machines with installed services.
2. Use `podly ls` to find running sandboxes. Run `podly stop` in each project.
3. Remove the binary or run `cargo uninstall podly` for a Cargo installation.
4. Inspect `podman ps -a`, `podman volume ls` and `podman images`. Remove only Podly resources that you no longer need. Preserve volumes with project data.
5. Review `~/.config/podly` and `~/.local/state/podly` before deletion. These directories can contain settings, agent logins, transcripts and cluster results.
