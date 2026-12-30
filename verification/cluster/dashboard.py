"""Drive the real dashboard through a terminal, with one completed container job."""
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import termios
import time

binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as root:
    os.chdir(root)
    os.environ.update(PODLY_STATE_DIR=root, TERM="xterm", NO_COLOR="1")
    os.environ.pop("PODLY_CLUSTER_DIR", None)

    def cluster(*args):
        return subprocess.check_output([binary, "cluster", *args], text=True, stderr=subprocess.PIPE).strip()

    def until(check):
        for _ in range(100):
            try:
                if check():
                    return
            except subprocess.CalledProcessError:
                pass
            time.sleep(0.1)
        raise AssertionError("startup timed out")

    processes = []
    master, slave = os.openpty()
    termios.tcsetwinsize(slave, (25, 110))
    settings = termios.tcgetattr(slave)
    try:
        processes.append(subprocess.Popen([binary, "cluster", "init", "--listen", "127.0.0.1:0"]))
        until(lambda: cluster("invite"))
        worker = subprocess.Popen([binary, "cluster", "join", "--name", "oak", "--no-enforce-resource-limits"],
                                  stdin=subprocess.PIPE)
        processes.append(worker)
        worker.stdin.write((cluster("invite") + "\n").encode())
        worker.stdin.close()
        until(lambda: "online" in cluster("workers"))
        Path("seed").write_text("test")
        job = cluster("submit", "--input", "seed", "--name", "visible",
                      "--cmd", r"printf '\033[2Jhello\n'; echo diagnostic >&2; cp input/seed output/done")
        cluster("collect", job)
        dashboard = subprocess.Popen([binary, "cluster", "dashboard", "-n", "1"], stdin=slave, stdout=slave)
        processes.append(dashboard)

        def view(keys, target):
            os.write(master, keys)
            data = bytearray()
            end = time.monotonic() + 8
            while time.monotonic() < end:
                if select.select([master], [], [], 0.2)[0]:
                    data.extend(os.read(master, 65536))
                    assert b"\x1b[2J" not in data
                    if target.encode() in data:
                        return
            raise AssertionError((target, data[-1200:]))

        view(b"", "visible")
        view(b" ", "RAM ")
        view(b"\r", "Job images since start")
        view(b"\x1b", "visible")
        view(b"\t\r", "Request ")
        view(b"\t", "hello")
        view(b"\t", "diagnostic")
        view(b"\t", "input/seed")
        view(b"\t", "done")
        os.write(master, b"q")
        assert dashboard.wait(timeout=3) == 0
        assert termios.tcgetattr(slave) == settings
        cluster("status", job)
        subprocess.run([binary, "worker", "stop", "--drain", "--wait"], check=True, timeout=10)
    finally:
        for child in reversed(processes):
            child.terminate()
            child.wait(timeout=5)
        os.close(master)
        os.close(slave)
