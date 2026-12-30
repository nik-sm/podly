"""Drive the real dashboard through a terminal, including cold and cached jobs."""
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

        def view(keys, *targets):
            os.write(master, keys)
            data = bytearray()
            end = time.monotonic() + 8
            while time.monotonic() < end:
                if select.select([master], [], [], 0.2)[0]:
                    data.extend(os.read(master, 65536))
                    assert b"\x1b[2J" not in data
                    if all(target.encode() in data for target in targets):
                        return
            raise AssertionError((targets, data[-4000:].decode(errors="replace")))

        view(b"", "100x30")
        termios.tcsetwinsize(slave, (30, 100))
        view(b"", "visible", "←/Shift+Tab workers", "→/Tab jobs")
        view(b" ", "╭─ RAM ")
        view(b"\r", "Job images since start")
        view(b"\x1b", "visible")
        view(b"\x1b[C\r", "Request ", "Preparation", "Execution", "Delivery", "Downloaded",
             "0 bytes   ·   0.0% of unique input bytes", "←/Shift+Tab prev", "→/Tab next", "Esc list")
        view(b"\x1b[D", "[Results]", "1 file", "4 bytes total", "4 bytes  done")
        view(b"\x1b[C", "[Job]", "Execution")
        view(b"\t", "hello")
        view(b"\t", "diagnostic")
        view(b"\t", "[Local inputs]", "1 file", "4 bytes total", "4 bytes  input/seed")
        view(b"\t", "[Results]", "4 bytes  done")
        view(b"\x1b[Z", "[Local inputs]", "4 bytes  input/seed")
        termios.tcsetwinsize(slave, (30, 99))
        view(b"", "99x30")
        termios.tcsetwinsize(slave, (30, 100))
        view(b"", "4 bytes  input/seed")
        Path("twin").write_text("test")
        cached = cluster("submit", "--input", "seed", "--input", "twin", "--name", "cached", "--cmd", "true")
        cluster("collect", cached)
        view(b"\x1b", "cached", "→/Tab jobs")
        view(b"\t\r", "8 bytes   ·   4 bytes unique", "4 bytes   ·   100.0% of unique input bytes")
        termios.tcsetwinsize(slave, (29, 100))
        view(b"", "100x29")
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
