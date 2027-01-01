# Models and tests

The cluster models check that a job starts at most once and that the reported outcome agrees with the worker’s evidence. TLC explores small clusters exhaustively. **The results do not prove the properties for every cluster size.**

| Check | Coverage |
|---|---|
| [Models of the cluster](cluster/README.md) in TLA+, checked with TLC | Every order of crashes, delays and lost replies for one job, and every order of requests for up to four jobs that depend on each other |
| Rust tests of [one job](../src/cluster/tests.rs) and of [several jobs](../src/cluster/serve/supply.rs) | The real server with SQLite takes the same steps. For one job the numbers of states and transitions must agree. For several jobs every transition must be the same |
| [Crash tests](../tests/cluster.rs) | Real processes and containers, killed at each step and at random moments |
| `cargo mutants` | The tool changes one expression at a time and reports changes that the tests miss |
| [Virtual machines](machines/test.py) | Three complete Linux systems. Real network file systems, cut cables and power failures at random moments |
| [Self-test](../selftest.sh) | Isolation and network rules of a real sandbox |

Run the model from the repository root on Linux x86-64. The script downloads its tools to a temporary directory and verifies their checksums.

```sh
./verification/check.sh
```

`cluster/cluster.sh`, `cluster/supply.sh` and `cluster/others.sh` list all cases. Some cases disable one rule. TLC must find the expected counterexample for each disabled rule.

The virtual machines need x86-64 Linux with rootless Podman. They are slow without `/dev/kvm`. Install `qemu-system-x86` and `qemu-utils` or let the script download them from the host's APT repositories into `target/machines`.

```sh
cargo build --locked
python3 verification/machines/test.py target/debug/podly           # all cases, two at a time
python3 verification/machines/test.py target/debug/podly power     # or network_file_systems, cables, full_disk
```

To test on four CPUs, prefix the command with `taskset -c 0-3`. The guests and the test harness share those CPUs.

A power failure ends a machine at once, and everything that it has not written to its disk is lost. The disk itself loses nothing that it has received. A real disk with a volatile cache can do worse.

The self-test needs rootless Podman on Linux or macOS, and internet access.

```sh
cargo build --locked
PODLY_BIN="$PWD/target/debug/podly" ./selftest.sh
```

## NVIDIA GPU

Run [the GPU check](gpu.py) on a Linux host with rootless Podman, Python 3, `nvidia-smi` and [NVIDIA CDI](../docs/cluster-operations.md#choose-a-container-runtime-and-gpus). Reserve one whole GPU at index 0, two CPUs and 2 GB of RAM. The script uses the local `localhost/podly-base` image from `podly build`. To use another local image, set `PODLY_TEST_IMAGE` to its name. The image must include Bash and Python 3.

```sh
cargo build --locked
./verification/gpu.py target/debug/podly
```

Add `--runtime runc` or `--runtime crun` to select a runtime. On a host without CPU and RAM enforcement, add `--no-enforce-resource-limits` only if the jobs may exceed their reservations.

The script starts a temporary server and worker on loopback and checks that a preview rejects a request for two GPUs. While one job holds GPU 0, a second GPU job must stay queued and a CPU job must finish without any NVIDIA devices. Both GPU jobs fill and read back CUDA memory and return the GPU UUID for comparison with the host. The script stops the worker and server and removes the temporary files.
