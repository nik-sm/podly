"""Runs in each virtual machine. Reads a command, runs it and answers. One JSON line each."""
import json
import subprocess

with open("/dev/virtio-ports/lab", "r+b", buffering=0) as port:
    port.write(b'{"ready": true}\n')
    text = b""
    while True:
        text += port.read(65536) or b""
        while b"\n" in text:
            line, text = text.split(b"\n", 1)
            ask = json.loads(line)
            try:
                run = subprocess.run(ask["command"], input=ask["input"].encode(), stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, timeout=ask["seconds"])
                answer = {"code": run.returncode, "text": run.stdout.decode(errors="replace")}
            except subprocess.TimeoutExpired as late:
                answer = {"code": None, "text": (late.stdout or b"").decode(errors="replace")}
            port.write(json.dumps(answer).encode() + b"\n")
