# Working on Podly

This checkout builds the `podly` Rust CLI. Use `cargo run --locked -- commands --json` to inspect the current command tree. A binary on PATH or under `target/release` may be older. Use `podly run` for a persistent sandbox and `podly tmp` for a disposable one. Bare `podly` shows help.

- Start with `src/cli.rs` for routing and help. Clap derives the command index from these definitions and the argument structs in the command modules.
- Sandbox launch and re-entry live in `src/sandbox.rs`. Project and host settings resolve in `src/config.rs`.
- The cluster lives in `src/cluster`. Read `docs/cluster-redesign.md` for the design and the next steps. To try a server and a worker, set `PODLY_STATE_DIR` to a temporary folder.
- The previous cluster, which used a shared folder, is on the branch `archive/nfs-mailbox`.
- Keep JSON, job IDs and raw logs free of added styling. Human output helpers live in `src/output.rs`.

Run the CI checks from the repository root.

```sh
cargo +nightly fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

These tests use a simulated Podman and need no real one. [Models and tests](verification/README.md) describes the model and the tests with real containers.

Test sandboxes and networking on a host with rootless Podman and internet access. The script uses temporary settings. Pass any Podman options the host needs, such as `--security-opt=label=disable`.

```sh
./selftest.sh
PODLY_BIN="$PWD/target/release/podly" ./selftest.sh    # an absolute path to a particular binary
```

Before you change the rules for starting jobs, read `verification/cluster/README.md`, and change the model first. Then run all of these.

```sh
cargo test --locked --lib cluster::                 # the rules, in every state of a small cluster
cargo test --locked --test cluster -- --ignored     # crash tests with real containers
./verification/check.sh                             # the model
cargo mutants -j 4                                  # does a test notice each small mistake?
python3 verification/machines/test.py target/debug/podly    # virtual machines that lose power and network
```

- Use a new temporary folder for each test.
- Never retry a job automatically.
- Podman isolates, Podly remembers. The cluster may use only the exit code of `podman run`, `podman rm --force` and `podman container exists`.
- Before a release, run `cargo package --locked` in a clean checkout.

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
