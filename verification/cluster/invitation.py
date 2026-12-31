"""Paste one invitation through a PTY. A copy shortcut must not echo in the server terminal."""
from contextlib import contextmanager
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import termios
import time

os.environ["PODLY_BIN"] = str(Path(sys.argv[1]).resolve())
script = Path(__file__).with_name("two-hosts.sh")


@contextmanager
def start(*args):
    master, slave = os.openpty()
    saved = termios.tcgetattr(slave)
    process = subprocess.Popen([script, *args], stdin=slave, stdout=slave, stderr=slave)
    try:
        yield master
        assert process.wait(timeout=5) == 0
        assert saved == termios.tcgetattr(slave)
    finally:
        process.terminate()
        process.wait(timeout=10)
        os.close(master)
        os.close(slave)


def read(master, pattern):
    data = bytearray()
    end = time.monotonic() + 60
    while time.monotonic() < end:
        if select.select([master], [], [], 0.2)[0]:
            data.extend(os.read(master, 4096))
        if pattern in data:
            return data
    raise AssertionError(f"waiting for {pattern!r}")


with start("server", "--loopback") as server:
    data = read(server, b"Keep this worker code private.\r\n")
    pattern = rb'\b[A-HJ-NP-Z2-9]{5}-[A-HJ-NP-Z2-9]{5}\b'
    if not re.search(pattern, data):
        data.extend(read(server, b"\n"))
    invitation = re.search(pattern, data)[0]
    os.write(server, b"\x1b[2;5~")
    with start("worker", "--no-enforce-resource-limits") as worker:
        read(worker, b"Server name or address: ")
        port = os.environ.get("PODLY_TEST_PORT", "17312")
        os.write(worker, f"127.0.0.1:{port}\n".encode())
        read(worker, b"Invitation code: ")
        os.write(worker, invitation + b"\n")
        body = read(worker, b"PASS worker")
        assert invitation not in body and b"Invitation code: " not in body
        assert b"2;5~" not in read(server, b"PASS server")
