# Models and tests

The cluster models check that a job starts at most once and that the reported outcome agrees with the worker’s evidence. TLC explores small clusters exhaustively. **The results do not prove the properties for every cluster size.**

| Check | Coverage |
|---|---|
| [Model of the cluster](cluster/README.md) in TLA+, checked with TLC | Every order of crashes, delays and lost replies, for two workers and two servers |
| [Rust test](../src/cluster/tests.rs) of every state | The real rules and SQLite must reach the same number of states as the main model. Equal counts cannot establish that every transition agrees |
| [Crash tests](../tests/cluster.rs) | Real processes and containers, killed at each step and at random moments |
| `cargo mutants` | The tool changes one expression at a time and reports changes that the tests miss |
| [Virtual machines](machines/test.py) | Three complete Linux systems. Real network file systems, cut cables and power failures at random moments |
| [Self-test](../selftest.sh) | Isolation and network rules of a real sandbox |

Run the model from the repository root on Linux x86-64. The script downloads its tools to a temporary directory and verifies their checksums.

```sh
./verification/check.sh
```

`cluster/cluster.sh` lists all cases. Some cases disable one rule. TLC must find the expected counterexample for each disabled rule.

The virtual machines need x86-64 Linux with rootless Podman. They are slow without `/dev/kvm`. If QEMU is missing, the script downloads Debian's into `target/machines`.

```sh
cargo build --locked
python3 verification/machines/test.py target/debug/podly           # everything, about a minute
python3 verification/machines/test.py target/debug/podly power     # or network_file_systems, cables, full_disk
```

A power failure ends a machine at once, and everything that it has not written to its disk is lost. The disk itself loses nothing that it has received. A real disk with a volatile cache can do worse.

The self-test needs rootless Podman on Linux or macOS, and internet access.

```sh
cargo build --locked
PODLY_BIN="$PWD/target/debug/podly" ./selftest.sh
```
