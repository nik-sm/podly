"""Measure end-to-end latency and retained file bytes in a disposable cluster."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time

binary = Path(sys.argv[1]).resolve()


def cluster(*args):
    return subprocess.check_output([binary, "cluster", *args], text=True).strip()


def ready(check):
    for _ in range(100):
        try:
            if check():
                return
        except subprocess.CalledProcessError:
            pass
        time.sleep(0.1)
    raise AssertionError("timed out waiting for the cluster")


def stored():
    # Collection can finish before the worker has cached its confirmed outputs.
    ready(lambda: not any(Path("state/cluster/worker/jobs").iterdir()))
    return tuple(sum(p.stat().st_size for p in d.glob("*/*")) for d in Path("state/cluster").glob("*/files"))


def submit(tree, marker):
    start = time.monotonic()
    job = cluster("submit", "--worktree", tree, "--cmd", "cat worktree/marker >output/proof")
    cluster("collect", job)
    assert (Path(job) / "proof").read_text() == marker
    return time.monotonic() - start


with tempfile.TemporaryDirectory() as temp:
    os.chdir(temp)
    os.environ.update(PODLY_STATE_DIR=f"{temp}/state", PODLY_CONFIG_DIR=f"{temp}/config")
    os.environ.pop("PODLY_CLUSTER_DIR", None)
    tree = Path("tree")
    subprocess.run(["git", "init", "-q", tree], check=True)
    (tree / "asset").write_bytes(bytes(205_000_000))
    for i in range(3000):
        (tree / f"source{i}").write_text(f"source {i}")
    (tree / "marker").write_text("A")
    server = subprocess.Popen([binary, "cluster", "init", "--listen", "127.0.0.1:0"])
    worker = None
    try:
        ready(lambda: cluster("status", "--json"))
        subprocess.run([binary, "cluster", "join", "--no-start"], text=True, input=cluster("invite")+"\n", check=True)
        worker = subprocess.Popen([binary, "worker", "start", "--cpus", "4", "--ram-gb", "16", "--no-enforce-resource-limits"])
        ready(lambda: "online" in cluster("workers"))
        print(f"cold {submit(tree,'A'):.3f}s", flush=True)
        cold = stored()
        durations = [submit(tree, "A") for _ in range(30)]
        warm = stored()
        assert len(warm) == 2 and cold == warm, (cold, warm)
        print(f"warm median {statistics.median(durations):.3f}s, p95 {sorted(durations)[28]:.3f}s", flush=True)
        (tree / "marker").write_text("B")
        print(f"edit {submit(tree,'B'):.3f}s", flush=True)
        added = [after - before for after, before in zip(stored(), warm)]
        print("new bytes in the two content stores", added, flush=True)
        assert all(0 < count < 1_000_000 for count in added)
        for i in range(4):
            repo = Path(f"project{i}")
            subprocess.run(["git", "init", "-q", repo], check=True)
            (repo / "marker").write_text(str(i))
            os.link(tree / "asset", repo / "asset")
        start = time.monotonic()
        with ThreadPoolExecutor(4) as threads:
            list(threads.map(lambda i: submit(Path(f"project{i}"),str(i)),range(4)))
        print(f"four concurrent submissions through collection {time.monotonic()-start:.3f}s")
        subprocess.run([binary, "worker", "stop", "--drain", "--wait"], check=True, timeout=30)
    finally:
        for process in [worker, server]:
            if process:
                process.terminate()
                process.wait(timeout=10)
