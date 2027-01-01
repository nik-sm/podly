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
        job = cluster("submit", "--input", "seed", "--name", "visible", "--cmd",
                      r"printf '\033[2Jout: \033[31mhello\033[0m\n'; "
                      r"printf 'err: \033[38;5;214mdiagnostic\n' >&2; cp input/seed output/done")
        cluster("collect", job)
        assert cluster("logs", job) == "\x1b[2Jout: \x1b[31mhello\x1b[0m"
        assert cluster("logs", job, "--stderr") == "err: \x1b[38;5;214mdiagnostic"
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
        view(b"", "visible", "d/u half", "PgUp/PgDn", "Space charts  e all", "←/Shift+Tab workers", "→/Tab jobs", "Server disk", "used", "Shared volume disabled",
             "Default image", "HOST CPU", "HOST RAM", "PODLY FREE / OFFERED", "┊ = Podly limits")
        view(b" ", "Usage includes all processes", "┊ = Podly limits", "›", "‹", "╭─ Host CPU ", "╭─ Host RAM ")
        view(b"\r", "d/u half", "PgUp/PgDn", "Usage includes all processes", "┊ = Podly limits", "›", "‹", "╭─ Host CPU ", "╭─ Host RAM ", "Podly free / offered",
             "Job images since start")
        view(b"\x1b", "visible")
        view(b"\x1b[C\r", "Request ", "Preparation", "Execution", "Delivery", "Downloaded",
             "0 bytes   ·   0.0% of unique input bytes", "←/Shift+Tab prev", "→/Tab next", "Esc list")
        view(b"\x1b[D", "[Results]", "1 file", "4 bytes total", "4 bytes  done")
        view(b"\x1b[C", "[Job]", "Execution")
        view(b"\t", "out: hello")
        view(b"\t", "err: diagnostic")
        view(b"\t", "[Local inputs]", "1 file", "4 bytes total", "4 bytes  input/seed")
        view(b"\t", "[Results]", "4 bytes  done")
        view(b"\x1b[Z", "[Local inputs]", "4 bytes  input/seed")
        termios.tcsetwinsize(slave, (30, 99))
        view(b"", "99x30")
        termios.tcsetwinsize(slave, (30, 100))
        view(b"", "4 bytes  input/seed")
        os.write(master, b"q")
        assert dashboard.wait(timeout=3) == 0
        assert termios.tcgetattr(slave) == settings

        # Reopen with color. Even the unterminated style on stderr must reset before the footer.
        dashboard = subprocess.Popen([binary, "cluster", "dashboard", "-n", "1"], stdin=slave, stdout=slave,
                                     env={**os.environ, "NO_COLOR": ""})
        processes.append(dashboard)
        view(b"", "visible")
        view(b"\x1b[C\r", "[Job]")
        view(b"\t", "out: \x1b[31mhello\x1b[0m")
        view(b"\t", "err: \x1b[38;5;214mdiagnostic\x1b[0m")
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

        # The two completed jobs now follow a full page of queued jobs.
        for _ in range(50):
            last = cluster("submit", "--force", "--worker", "absent", "--cmd", "true")
        termios.tcsetwinsize(slave, (30, 100))
        dashboard = subprocess.Popen([binary, "cluster", "dashboard"], stdin=slave, stdout=slave)
        processes.append(dashboard)
        view(b"", "50 queued", "d/u half", "PgUp/PgDn")
        view(b"G", f"› {last}")
        for down, up in [(b"d", b"u"), (b"\x1b[6~", b"\x1b[5~")]:
            view(down, "51–52", f"› {cached}")
            view(up, f"› {last}")
        os.write(master, b"q")
        assert dashboard.wait(timeout=3) == 0
        assert termios.tcgetattr(slave) == settings
    finally:
        for child in reversed(processes):
            child.terminate()
            child.wait(timeout=5)
        os.close(master)
        os.close(slave)
