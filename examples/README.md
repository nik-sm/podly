# Examples

## Demo of the cluster

[demo.sh](demo.sh) starts a temporary cluster on one Linux machine, prints the output of the main commands and opens the dashboard. The script removes everything when you press q.

```sh
cargo build --locked && bash examples/demo.sh
```

The first run builds the base image if the image is missing.

## Project settings

Each folder contains files for a project's `.podly/`:

| Folder | Purpose |
|---|---|
| `local-llm/` | The `pi` coding agent with a LiteLLM server on the local network |
| `nested-build-single-user/` | Build single-user images with Podman inside the sandbox |
| `nested-build-multi-user/` | Build and run multi-user images with Podman inside the sandbox |

Copy the files into your project, review them, and start the sandbox. For example:

```sh
cd ~/src/my-project
mkdir -p .podly
cp /path/to/podly/examples/nested-build-multi-user/* .podly/
podly run --cap-add=SETUID --cap-add=SETGID --cap-add=SYS_CHROOT
```

## Status line for Claude Code

[claude-statusline](claude-statusline) shows the model, context and usage limits.
