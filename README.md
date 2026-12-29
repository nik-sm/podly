# Podly

<p align="center">
  <img src="docs/assets/logo.webp" alt="podly" width="288">
</p>

`podly` is a sandbox for coding agents (`podly run --help`), and a job queue for several machines (`podly cluster --help`).

The local sandbox runs on Linux and macOS. The job queue needs Linux.

## Install

Download a [release](https://github.com/nik-sm/podly/releases) and put it on your `PATH`, or install from source:

```sh
cargo install --locked --git https://github.com/nik-sm/podly --bin podly
```

Building from source needs Rust 1.89 or later.

The sandbox and workers also need [Podman](https://podman.io/docs/installation) 4.3 or later, without root.

```sh
sudo apt install podman     # Debian, Ubuntu
sudo dnf install podman     # Fedora and relatives
brew install podman         # macOS, then: podman machine init && podman machine start
```

Run `podly` for an overview and add `--help` to any command.

The examples have comments. If your zsh rejects them, run `setopt interactive_comments` first.

## Sandbox

```sh
cd ~/src/my-app
podly run                      # start the sandbox of this folder, or return to it
podly tmp --offline -- whoami  # run one command in a disposable sandbox
podly stop
```

The first sandbox start builds the images, which takes a few minutes. Then run `claude` or `codex` inside.
Leave with `exit`. The sandbox keeps running until `podly stop` or a reboot.

It can reach only the sites on an allowlist, enforced by a squid proxy. This defaults to the minimum needed for claude and codex.

```sh
podly allow docs.rs                # allow a site until podly stop
podly allow docs.rs --save         # allow it from now on
podly info                         # show settings, mounts and blocked sites
```

Run `podly init` to give a project its own allowlist, packages and volumes.
The [sandbox guide](docs/sandbox.md) covers settings, sign-in, local models, offline use and nested containers.

## Jobs

One machine runs the server. The others need no shared folder, and only the server needs a port that they can reach.
Run `podly build` once on each worker, for the image of the jobs.

```sh
podly cluster serve                          # on the server machine. Leave it open
podly cluster invite                         # prints an invitation. It works for ten minutes, for any number of machines

podly cluster join                           # on every other machine. Paste the invitation
podly worker run --slots 4                   # run up to four jobs at once. Leave it open

podly cluster submit --cmd 'echo hello'      # on the server machine
podly cluster status                         # on any machine
podly cluster logs ID

# Send a program and a git folder, wait for the job, and get its results
podly cluster submit --input ./solver --worktree . --cmd 'input/solver > output/result.json' --collect results
podly cluster collect ID                     # get the results later, on any machine
podly cluster cleanup ID                     # delete the files of a finished job on the server
```

A job starts in a folder of its own. `input/` and `worktree/` contain copies of your files from the moment of `submit`. Podly copies the contents of `output/` to the server when the job ends, and then deletes the job's folder on the worker.
Podly sends each file only once. After a small edit, only the changed file travels.
Results can have any size. While the disk of the server is almost full, results wait on the worker.

Only the machine of the server can submit and cancel jobs. All others can look at the jobs and their output, and run them.

**A job starts at most once,** even if a machine fails at the worst moment. Podly never repeats a job by itself.
Running jobs go on without the server. If its machine is gone for good, start a server elsewhere and let the workers join it. It lists the jobs that waited as lost.

Each job runs in a container of its own, without network access. **The job queue is being rebuilt and is not complete.** Limits for CPU and memory, dependencies, access from sandboxes and a dashboard are still missing. The [plan](docs/cluster-redesign.md) has the details.

## Safety and known limits

The sandbox limits what an agent can read and reach. It does not make it safe to run files written by an untrusted agent.
Treat a repo an agent has worked on as you would treat code from a stranger.

**What the sandbox protects**

- Only the current podly project folder is mounted (if a parent directory has a `.podly` dir, that is considered as the project root)
- Network access goes through a second container running a proxy that allows only listed hosts.
- New or changed `.podly/` settings need your approval on the host. An agent can edit them, but Podly keeps using what you last approved. Podly's own settings cannot be changed from inside, unless they are links to files in the project.

**What it does not protect**

- **The project folder.** It is mounted writable. An agent can read and change everything in it, including `.git`, editor settings and any passwords there.
  After an untrusted agent has worked in it, commands you run there on the host can execute code the agent wrote. This includes builds, tests, `git status` and opening the folder in an editor.
- **Data sent to allowed hosts.** An agent can send any file it can read, including `.env`, to a host on the allowlist.
  Web search in Claude and Codex runs on the provider's servers, outside this proxy.
- **Image builds.** Building an image has direct internet access, even with `--offline`. This is why `.podly/` changes need approval.
- **Shared agent state per machine.** Sandboxes share Claude and Codex logins, settings and transcripts across the machine.
  An agent in one project can read conversations from others, and change settings that run commands in their sandboxes.
- **Wider access you grant.** You can add podman options such as `--volume`, `--device`, `--cap-add` and `--security-opt` as needed, but these also weaken isolation.
- **Copied folders.** Never copy, restore or share `~/.local/state/podly/cluster`, also not with a snapshot of a virtual machine. A job could then start twice.

## Guides

- [Sandbox](docs/sandbox.md), with [example settings](examples/README.md)
- [Development](AGENTS.md), with [models and tests](verification/README.md)

## Uninstall

1. Run `podly ls` then `podly stop NAME` for each sandbox. Stop the server and the workers with Ctrl+C.
2. Delete the `podly` binary, or run `cargo uninstall podly`.
3. Look through `podman ps -a`, `podman volume ls` and `podman images`, and remove anything that starts with `podly-` or `localhost/podly-`.
4. Delete `~/.config/podly` and `~/.local/state/podly` (holds agent logins, transcripts, and the jobs of the cluster).
