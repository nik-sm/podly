#!/usr/bin/env python3
"""Run on one Linux machine with rootless Podman and NVIDIA CDI."""
import argparse
import ctypes as c
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid


def probe():
    """Run inside the job. Use the driver that CDI mounts in the container."""
    driver = c.CDLL("libcuda.so.1")

    def cuda(function, *args):
        code = function(*args)
        if code:
            raise RuntimeError(f"{function.__name__} returned CUDA error {code}")

    cuda(driver.cuInit, 0)
    count = c.c_int()
    cuda(driver.cuDeviceGetCount, c.byref(count))
    if count.value != 1:
        raise RuntimeError(f"Expected one GPU, found {count.value}")
    device = c.c_int()
    cuda(driver.cuDeviceGet, c.byref(device), 0)
    identity = c.create_string_buffer(16)
    cuda(driver.cuDeviceGetUuid, identity, device)
    context = c.c_void_p()
    cuda(driver.cuDevicePrimaryCtxRetain, c.byref(context), device)
    cuda(driver.cuCtxSetCurrent, context)
    memory = c.c_uint64()
    data = (c.c_uint32 * 1024)()
    cuda(driver.cuMemAlloc_v2, c.byref(memory), c.c_size_t(c.sizeof(data)))
    cuda(driver.cuMemsetD32_v2, memory, 12345, c.c_size_t(len(data)))
    cuda(driver.cuMemcpyDtoH_v2, data, memory, c.c_size_t(c.sizeof(data)))
    cuda(driver.cuMemFree_v2, memory)
    if any(word != 12345 for word in data):
        raise RuntimeError("CUDA returned the wrong data")
    Path("output/uuid").write_text("GPU-" + str(uuid.UUID(bytes=identity.raw)))


def wait_for(description, process, ready):
    deadline = time.monotonic() + 90
    while not ready():
        if process.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError(f"Failed to reach {description}")
        time.sleep(0.2)


def test(binary, options):
    image = os.environ.get("PODLY_TEST_IMAGE", "localhost/podly-base")
    query = ["nvidia-smi", "--id=0", "--query-gpu=name,memory.total,uuid", "--format=csv,noheader,nounits"]
    model, mib, expected = map(str.strip, subprocess.check_output(query, text=True, timeout=15).split(","))
    gb = str(int(mib) * 1048576 // 1000000000)
    print(f"Testing GPU 0 ({model}, {mib} MiB, {expected}) with {binary}", flush=True)
    subprocess.run([binary, "--version"], check=True, timeout=10)
    script = Path(__file__).resolve()

    def cluster(*args, **kwargs):
        return subprocess.check_output([binary, "cluster", *args], timeout=100, text=True, **kwargs).strip()

    def online():
        workers = json.loads(cluster("workers", "--json"))
        return any(w["online"] and w["capacity"] for w in workers)

    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        os.environ.update(PODLY_STATE_DIR=tmp + "/state", PODLY_CONFIG_DIR=tmp + "/config",
                          XDG_CONFIG_HOME=tmp + "/xdg")
        os.environ.pop("PODLY_CLUSTER_DIR", None)
        os.environ.pop("PODLY_CRASH", None)
        Path("share").mkdir()
        worker = None
        jobs = []
        server = subprocess.Popen([binary, "cluster", "init", "--listen", "127.0.0.1:0",
                                   "--image", image, "--shared-data", "share"])
        try:
            wait_for("server startup", server, Path("state/cluster/client/server.json").exists)
            subprocess.run([binary, "cluster", "doctor"], check=True, timeout=30)
            cluster("join", "--name", "gpu", "--no-start", "--shared-data", "share", input=cluster("invite") + "\n")
            worker = subprocess.Popen([binary, "worker", "start", "--save", "--image", image, "--cpus", "2",
                                       "--ram-gb", "2", "--gpus", "0", *options])
            wait_for("worker startup", worker, online)
            subprocess.run([binary, "worker", "doctor"], check=True, timeout=150)
            submit = ["submit", "--ram-gb", "1", "--time-limit", "90s"]
            preview = subprocess.run([binary, "cluster", *submit, "--dry-run", "--gpus", "2", "--cmd", "true"],
                                     timeout=15, capture_output=True, text=True)
            if preview.returncode != 1 or model not in preview.stderr or f"{mib} MiB" not in preview.stderr:
                raise RuntimeError(f"Expected rejection of two GPUs. {preview.stdout}{preview.stderr}")

            # Hold the first GPU until a later CPU job has used the second CPU slot.
            gpu = [*submit, "--gpus", "1", "--gpu-model", model, "--gpu-memory-gb", gb, "--input", script,
                   "--env", "PROBE=" + script.name]
            command = 'python3 "input/$PROBE" --probe'
            hold = "touch /shared-output/ready\nuntil test -f /shared/data/release; do sleep .2; done"
            first = cluster(*gpu, "--cmd", hold + "\n" + command)
            jobs.append(first)
            wait_for("first GPU job", worker, Path("share/output", first, "ready").exists)
            second = cluster(*gpu, "--cmd", command)
            jobs.append(second)
            cpu = cluster(*submit, "--cmd", 'if compgen -G "/dev/nvidia*" >&2; then exit 1; fi')
            jobs.append(cpu)
            cluster("wait", "--timeout", "30s", cpu)
            for job, state in ((first, "running"), (second, "queued")):
                status = json.loads(cluster("status", job, "--json"))
                if status["state"] != state:
                    raise RuntimeError(f"Expected {job} to be {state}, got {status['state']}")
            Path("share/data/release").touch()
            for job in (first, second):
                cluster("collect", job, "--timeout", "90s")
                found = Path(job, "uuid").read_text()
                if found != expected:
                    raise RuntimeError(f"Expected {expected}, got {found}")
            subprocess.run([binary, "worker", "stop", "--drain", "--wait"], timeout=60, check=True)
            if worker.wait(timeout=10):
                raise RuntimeError("Worker exited with an error")
        except Exception:
            for job in jobs:
                subprocess.run([binary, "cluster", "logs", job, "--stderr", "--tail", "15"], timeout=10)
            raise
        finally:
            if worker and worker.poll() is None:
                try:
                    subprocess.run([binary, "worker", "stop", "--wait"], timeout=30)
                except subprocess.TimeoutExpired:
                    worker.kill()
            for process in (worker, server):
                if process and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
    print("PASS Both CUDA jobs used GPU 0 in order. The concurrent CPU job saw no NVIDIA devices.")


if __name__ == "__main__":
    if sys.argv[1:] == ["--probe"]:
        probe()
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("podly", type=Path)
        parser.add_argument("--runtime", choices=["crun", "runc", "default"], default="default")
        parser.add_argument("--no-enforce-resource-limits", action="store_true")
        args = parser.parse_args()
        if os.geteuid() == 0:
            parser.error("Run this check as your rootless Podman user.")
        if not shutil.which("nvidia-smi"):
            parser.error("Run this check on a machine with an NVIDIA GPU and nvidia-smi.")
        options = ["--runtime", args.runtime]
        if args.no_enforce_resource_limits:
            options.append("--no-enforce-resource-limits")
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        test(args.podly.resolve(strict=True), options)
