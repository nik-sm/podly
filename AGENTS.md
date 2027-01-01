# Working on Podly

This checkout builds the `podly` Rust CLI. Use `cargo run --locked -- commands --json` to inspect the current command tree. A binary on PATH or under `target/release` may be older. Use `podly run` for a persistent sandbox and `podly tmp` for a disposable one. Bare `podly` shows help.

- Start with `src/cli.rs` for routing and help. Clap derives the command index from these definitions and the argument structs in the command modules.
- Sandbox launch and re-entry live in `src/sandbox.rs`. Project and host settings resolve in `src/config.rs`.
- The cluster lives in `src/cluster`. Read the [job guide](docs/jobs.md), [operator guide](docs/cluster-operations.md) and [cluster design](docs/cluster-design.md). To try a server and a worker, set `PODLY_STATE_DIR` to a temporary folder.
- The previous cluster, which used a shared folder, is on the branch `archive/nfs-mailbox`.
- Agents need a sandbox started with `podly run --cluster` on the server machine. The default job request is 1 CPU, 4 GB RAM, 1 GB of scratch space and no GPU. Set `--cpus` and `--ram-gb` for larger builds. Jobs run offline. Request an image with the tools and dependencies the job needs.
- Plan periodic cleanup. Host cleanup covers every project. Sandbox cleanup covers the project bound to the socket. Preview old results with `podly cluster cleanup --older-than 7d --dry-run`. Collect required files before removing results. Cleanup keeps logs and shared output unless explicitly requested. If cleanup skips an upload in progress, retry cleanup after delivery.
- Keep JSON, job IDs and raw logs free of added styling. Human output helpers live in `src/output.rs`.

Run the CI checks from the repository root.

```sh
cargo +nightly fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The standard suite uses a simulated Podman. See [models and tests](verification/README.md) for the checks with real containers.

Test sandboxes and networking on a host with rootless Podman and internet access. The script uses temporary settings. Pass any Podman options the host needs, such as `--security-opt=label=disable`.

```sh
./selftest.sh
PODLY_BIN="$PWD/target/debug/podly" ./selftest.sh    # test a particular binary
```

For each review finding, name the rule that the program breaks. Fix the rule for every case, not only for the reported one. First look for a simpler way to meet the specification, and remove unnecessary behavior. Never decide anything by the words of a message. Add a field instead. Add a Rust regression test. Use the real CLI for observable behavior and the crash tests for interrupted operations.

Rules for dependencies, replacement, worker removal, cleanup and recovery belong in `verification/cluster/Supply.tla`. The tests compare every transition of that model with the real server. Avoid new models that no test compares with the code.

Before you change the rules for starting jobs, read `verification/cluster/README.md`, and change the model first. Then run all of these.

```sh
cargo test --locked --lib cluster::                 # the rules, in every state of a small cluster
cargo test --release --locked --lib serve::supply -- --ignored --test-threads=1    # the rules, in larger clusters
cargo test --locked --test cluster -- --ignored --test-threads=2   # real containers and crashes
./verification/check.sh                             # the model
cargo mutants -j 4                                  # does a test notice each small mistake?
python3 verification/machines/test.py target/debug/podly    # virtual machines that lose power and network
```

- Use a new temporary folder for each test.
- Never retry a job automatically.
- For job completion the cluster may use only the exit code of `podman run`, `podman rm --force` and `podman container exists`.
- Before a release push, run the available Linux checks in [CI](.github/workflows/ci.yml) and [Models](.github/workflows/models.yml), including the virtual machines. Run `cargo package --locked` in a clean checkout. Report which checks still need a host or a GitHub runner.

## Inside a sandbox

This repository's [`.podly/`](.podly) has an image with Rust and Podman. Run `podly run` for ordinary work.
To run containers inside it, for example to test `podly run`, stop the sandbox and start it on the host with these options.

```sh
podly run --cap-add=SETUID --cap-add=SETGID --cap-add=SYS_CHROOT --device=/dev/kvm
```

Then test the new binary in a temporary folder. In the repository it would build the development image.

```sh
cargo build --locked
bin="$PWD/target/debug/podly"
(cd "$(mktemp -d)" && "$bin" tmp --offline -- id)
```

`/dev/kvm` is for the virtual machines of `verification/machines`. Leave it out if the host has none. Sandboxes with network access do not start there, because the outer sandbox blocks network settings that they need. Test those on the host.

`podly stop` deletes the inner `~/.config/podly`. To keep it, add the line `podly-config:/home/dev/.config/podly` to `.podly/volumes.txt` on the host before you start.
