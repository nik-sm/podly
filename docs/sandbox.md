# Sandboxes

A podly sandbox is a container on your computer in which a coding agent can work. It sees one project folder and reaches only the sites you allow.

```text
 `podly run` ──> sandbox starts ───> `exit` ────> sandbox stays on ──── `podly run` ────> re-enter the sandbox
                                                    │
                                                    └──> `podly stop`, or a reboot ──> sandbox stops. The project and volumes stay
```

**Podly mounts the project folder writable.** An agent can read and change everything in it, including `.git`.
After an untrusted agent has worked in the folder, commands you run there on the host can execute code the agent wrote. This includes `git status` and opening the folder in an editor.

## 1. Start

The first start builds the images, which takes a few minutes. Later starts take about a second.

```sh
cd ~/src/my-app
podly run
claude                       # or codex, now inside the sandbox
```

The first time, [sign in](#signing-in-to-claude-and-codex).

**The project folder** is the current folder, or the closest parent folder that has a `.podly/`. The search stops at the top of a Git repository.
In a repository without a `.podly/`, run podly from the top. From a subfolder, only that subfolder is mounted and Git does not work.

`podly run` prints the project folder when it starts. If it is the wrong one, `exit` and run `podly stop`.

```sh
podly run                    # project folder: /home/me/src/my-app
podly info                   # the folder, settings and blocked sites
```

No other host folders are mounted, apart from the [agent state](#7-settings-for-all-projects) and volumes you add. Inside the sandbox, the project path is `/workspaces` plus the host path, such as `/workspaces/home/me/src/my-app`.

**Cluster access on Linux.** On the server, start the sandbox with `podly run --cluster` to let agents build images and manage [project jobs](jobs.md). Stop an existing sandbox first. Podly mounts the CLI and a project socket and grants SETUID, SETGID and SYS_CHROOT for rootless Podman. The sandbox allowlist applies to job image builds. Jobs run offline. The operator still approves changes to the sandbox image.

## 2. Leave and return

The sandbox keeps running after `exit`. To keep a program running too, start it in `tmux` and detach with Ctrl-b d.

`podly run` re-enters the running sandbox unchanged. It warns about changed settings. To apply edits, run `podly stop` then `podly run` with your usual options. Re-entry never approves edits, even with `--trust`.

`podly info` on the host shows the running settings. When stopped, it shows the project configuration. In JSON, `restart_required` indicates pending changes and `unapproved` lists project files that still need review. Inside a sandbox, `podly info` reports its cluster access.

```sh
podly run -- tmux            # start a program, then press Ctrl-b d
podly run -- tmux attach     # reattach
```

You can re-enter a sandbox from any folder, or over SSH.

```sh
podly ls
podly attach NAME
ssh -t MACHINE podly attach NAME -- tmux attach
```

For a sandbox started with `podly run --cluster`, run `podly attach NAME -- podly cluster status` from any directory on the server. Podly uses the sandbox’s project. The agent can keep working in the existing tmux session.

On Linux, run `loginctl enable-linger` once. If Linux denies permission, ask your administrator to enable linger for your account. Without linger, sandboxes can stop when you log out.

## 3. Stop

```sh
podly stop
```

`podly stop` deletes the container. These are kept:

- the project folder
- volumes
- agent logins and transcripts
- shell history

Everything else is deleted, including packages you installed by hand.

**To keep another folder,** add a volume to `.podly/volumes.txt`. This example keeps Rust downloads and build output in a volume named `cache`:

```sh
podly init
echo 'cache:/home/dev/cache' >> .podly/volumes.txt
echo 'CARGO_HOME=/home/dev/cache/cargo' >> .podly/env.txt
echo 'CARGO_TARGET_DIR=/home/dev/cache/target' >> .podly/env.txt
podly stop
podly run
```

Volumes are kept in Podman's storage on the host. Each project has its own, even if the names are the same.

```sh
podman volume ls             # podly-my-app-…-cache-…
podman volume rm NAME        # delete one
```

**To share a cache between projects,** mount a host folder instead. This line in `~/.config/podly/podman-options.txt` mounts it in every sandbox:

```text
-v /home/me/podly-cache:/home/dev/cache
```

The folder must exist. Every sandbox can then change its contents. Append `:ro` to mount it read-only.

## 4. Disposable sandboxes

`podly tmp` runs one command in a new sandbox, then deletes the sandbox. It uses the same project folder, settings and volumes as `podly run`. Both can run at the same time.

```sh
podly tmp -- python3 --version
podly tmp --offline -- git status --short    # in a Git repository
```

## 5. Network

Only hosts on the allowlist are reachable. The local network is also blocked.

```sh
podly info                   # list blocked hosts
podly allow docs.rs          # until podly stop
podly allow docs.rs --save   # from now on
```

`podly allow` changes the running sandbox. An entry has one of three forms:

```text
docs.rs                      # one host
.crates.io                   # a domain and its subdomains
192.168.1.10:4000            # an address and port, which can be on the local network
```

The default allowlist is `~/.config/podly/allowlist.txt`. It initially contains the hosts that Claude and Codex need. An empty list blocks everything.
If a project has a `.podly/allowlist.txt`, podly uses that file instead of the default.
Manual edits to either file take effect after a restart. To revoke access immediately, stop the sandbox. `podly allow` adds only the requested hosts to the running sandbox.

**To disable the network,** use `--offline`. `podly tmp` also accepts exceptions.

```sh
podly run --offline
podly tmp --offline --allow 192.168.1.10:4000 -- claude
```

## 6. Settings for a project

Project settings are optional. `podly init` creates `.podly/` with example files. To use an example, remove `.example` from its name.

| File in `.podly/` | Purpose |
|---|---|
| `allowlist.txt` | Allowed hosts. Replaces the default list |
| `Containerfile` | Extra packages. Must start with `ARG BASE` and `FROM $BASE` |
| `volumes.txt` | Volumes, as `NAME:/path` |
| `env.txt` | Environment variables, as `KEY=value`. Replaces the default file. Do not commit secrets |
| `name` | A fixed image name for [moving images between machines](#machines-without-internet-access) |

**Compilers, Node.js and other packages.** The base image has Git, Python with pip and venv, `make`, `curl`, `jq`, SQLite and archive tools. The base image has no compilers and no Node.js. Add packages for a project in `.podly/Containerfile`:

```dockerfile
ARG BASE=localhost/podly-base
FROM $BASE
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential nodejs npm \
    && rm -rf /var/lib/apt/lists/*
USER dev
```

Then run `podly stop` and `podly run` to use the new image. An agent can edit `.podly/Containerfile`, but only you can approve the change and restart the sandbox.

**Project settings need your approval** whenever files are added, edited or removed. An agent can make these changes. Podly stores a copy of the approved settings in `~/.local/state/podly/approved/` and uses only that copy.
If approved settings disappear, for example on a branch without `.podly/`, Podly asks before using other settings. The same applies in every subfolder of the project.
In scripts, review the files before passing `--trust` to start a sandbox or build an image without a prompt.

```sh
podly info                   # list unapproved changes
podly stop
podly run                    # asks, then uses the new settings
```

Podly builds missing images and rebuilds the project image on the next start after a `Containerfile` change. Use `podman images` to list local images.

For images built with tracking labels, Podly warns when the bundled image files or the project's base image change. For recipes that use `COPY`, `ADD` or build mounts, Podly checks the entire approved `.podly/` folder. A change can trigger a warning even if the recipe ignores that file.

Run `podly build` to refresh the base, proxy and current project images, or to update Claude and Codex. Restart running sandboxes to use the new images. On offline hosts, import fresh images instead.

## 7. Settings for all projects

These files are in `~/.config/podly/`. Podly creates them once and never overwrites them.

| File | Purpose |
|---|---|
| `allowlist.txt`, `env.txt` | Defaults for projects without their own file |
| `dotfiles/` | Files such as `.zshrc`, copied to the sandbox's home folder at start |
| `podman-options.txt` | Podman options for every sandbox, one per line |

To set a variable for one sandbox, use `podly run -e NAME` or `-e NAME=value`.

Podly copies symlinks as links. For dotfiles kept in a checkout on the host, copy the files into `dotfiles/` so they work inside the sandbox.

To commit from inside sandboxes, set a Git name and email on the host, then restart the sandbox.

```sh
git config -f ~/.config/podly/dotfiles/.gitconfig user.name "$(git config user.name)"
git config -f ~/.config/podly/dotfiles/.gitconfig user.email "$(git config user.email)"
```

**All sandboxes share Claude and Codex logins, settings and transcripts,** stored in `~/.local/state/podly/agents/`. An agent in one project can read and change them for all projects.
They are separate from any Claude or Codex installation on the host.
There is an [example status line](../examples/claude-statusline) for Claude Code.

To change these locations, set `PODLY_CONFIG_DIR` and `PODLY_STATE_DIR`, or `XDG_CONFIG_HOME` and `XDG_STATE_HOME`.

## More

### Signing in to Claude and Codex

- **Claude Code:** run `claude`, open the link in a browser and paste the code into the terminal.
- **Codex:** run `codex login --device-auth`.
  With an API key, start with `podly run -e OPENAI_API_KEY` and run `printenv OPENAI_API_KEY | codex login --with-api-key`.

To continue a conversation, use `claude --continue` or `codex resume`.

### Git worktrees

Git stores absolute paths for worktrees, and the project has a different path inside the sandbox. A worktree therefore works only on the side where it was created.

- Inside the sandbox, create worktrees within the project folder.
- On the host, start podly in the main checkout, not in a worktree.
- `git worktree prune` removes the records of worktrees created on the other side. To prevent this, run `git worktree lock PATH` where you created the worktree.

### SELinux

If `getenforce` prints `Enforcing`, add `--security-opt=label=disable` to `~/.config/podly/podman-options.txt`. This turns off SELinux's own isolation for the sandbox.

### Local models with Ollama

Inside the sandbox, the host's name is `host.containers.internal`.
On Linux, Ollama must listen on an address other than `127.0.0.1`. Use a firewall to restrict access to port 11434.

```sh
# On the host
OLLAMA_HOST=0.0.0.0:11434 ollama serve    # Linux. On macOS plain `ollama serve` is enough
ollama pull qwen3-coder:latest

# In your project, choose Codex ...
podly tmp --offline --allow host.containers.internal:11434 \
  -e CODEX_OSS_BASE_URL=http://host.containers.internal:11434/v1 \
  -- codex --oss --local-provider ollama --model qwen3-coder:latest

# ... or Claude Code
podly tmp --offline --allow host.containers.internal:11434 \
  -e ANTHROPIC_BASE_URL=http://host.containers.internal:11434 \
  -e ANTHROPIC_AUTH_TOKEN=ollama \
  -- claude --model qwen3-coder:latest
```

The token is a placeholder. For another server with an Anthropic-compatible API, change the host, port and model.
[This example](../examples/local-llm) connects to a LiteLLM server on the local network.

### Machines without internet access

Build the images on a machine with internet access, then copy them.

```sh
podly images export images.tar      # in the project folder, with internet access
podly images import images.tar      # in the same project on the other machine
```

A project with its own Containerfile needs a fixed name in `.podly/name`, and the same `.podly/` on both machines.

### GPUs

Install NVIDIA's container toolkit and generate the CDI specification once. Then pass the GPUs to the sandbox.

```sh
sudo nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml
podly run --device=nvidia.com/gpu=all -- nvidia-smi
```

To do this for every sandbox, add `--device=nvidia.com/gpu=all` to `~/.config/podly/podman-options.txt`.

### Containers inside the sandbox

To build and run containers with Podman inside the sandbox, start from one of these examples.

- [Single user](../examples/nested-build-single-user/Containerfile): copy it to `.podly/Containerfile` and build with `podman build --network host`.
- [Multiple users](../examples/nested-build-multi-user): for images that create or switch users, which includes most images that install packages.
  Copy both files to `.podly/` and add the capabilities that Podman needs to map users.

```sh
podly run --cap-add=SETUID --cap-add=SETGID --cap-add=SYS_CHROOT
```

If the inner containers need their own network, also pass `--device=/dev/net/tun`. If the device is missing on the host, run `sudo modprobe tun` there.
