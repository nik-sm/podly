"""Virtual machines on a private network. A test can cut their power and their cables.

Needs rootless Podman, and /dev/kvm for normal speed. Uses the host's QEMU
or downloads it with APT into target/machines. Nothing needs root.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
CACHE = ROOT / "target/machines"
IMAGE = "localhost/podly-lab"
JOB_IMAGE = "docker.io/library/debian:trixie-slim"


def run(*command, **options):
    return subprocess.run([str(part) for part in command], check=True, text=True, stdout=subprocess.PIPE, **options).stdout


def find_qemu():
    """The folder of the programs and the environment they need."""
    found = shutil.which("qemu-system-x86_64")
    if found and Path(found).with_name("qemu-img").is_file():
        return Path(found).parent, dict(os.environ), []
    tools = CACHE / "qemu"
    if not tools.exists():
        print("downloading QEMU", flush=True)
        run("bash", HERE / "qemu.sh", CACHE)
    share = tools / "usr/share"
    env = {**os.environ, "LD_LIBRARY_PATH": str(tools / "usr/lib/x86_64-linux-gnu")}
    return tools / "usr/bin", env, ["-L", share / "qemu", "-L", share / "seabios"]


def make_disk(files, disk, size, more=""):
    """Without `files`, the disk has the system. Inside Podman's user namespace,
    files have the owners that they have in the image."""
    run("podman", "unshare", "sh", "-ec", """
        system=$(podman image mount "$1")
        "$system/lib64/ld-linux-x86-64.so.2" --library-path "$system/usr/lib/x86_64-linux-gnu" \\
            "$system/usr/sbin/mke2fs" -q -t ext4 -d "${2:-$system}" "$3" "$4"
        """ + more + """
        podman image unmount "$1" >/dev/null""", "sh", IMAGE, files, disk, size)


def build_disk():
    """The disk that all machines start from, and its kernel."""
    if not subprocess.run(["podman", "image", "exists", JOB_IMAGE]).returncode == 0:
        run("podman", "pull", "-q", JOB_IMAGE)
    image = run("podman", "build", "-q", "-t", IMAGE, HERE, stderr=subprocess.DEVNULL).strip()
    folder = CACHE / image[:16]
    if not (folder / "disk.img").exists():
        new = CACHE / "new"
        shutil.rmtree(new, ignore_errors=True)
        new.mkdir(parents=True)
        make_disk("", new / "disk.img", "4G", """
            cp "$system"/boot/vmlinuz-* "${3%/*}/vmlinuz"
            cp "$system"/boot/initrd.img-* "${3%/*}/initrd" """)
        new.rename(folder)
        for old in CACHE.glob("*/disk.img"):
            if old.parent != folder:
                shutil.rmtree(old.parent)
    return folder


def attempt(call, argument):
    try:
        return call(argument)
    except OSError:
        return None  # The machine has no power.


class Switch:
    """Passes network frames between machines, unless a cable is out."""

    def __init__(self):
        self.ports, self.out = {}, set()

    def plug_in(self, name):
        # QEMU sends one Ethernet frame per datagram. Concurrent senders and
        # power cuts cannot splice a partial frame into another guest's traffic.
        ours, theirs = socket.socketpair(type=socket.SOCK_DGRAM)
        self.ports[name] = ours
        threading.Thread(target=self.forward, args=(name, ours), daemon=True).start()
        return theirs

    def unplug(self, name):
        # A datagram receiver gets no EOF when QEMU exits.
        self.ports.pop(name).shutdown(socket.SHUT_RDWR)

    def forward(self, name, port):
        with port:
            while frame := attempt(port.recv, 128 * 1024):
                for other, target in list(self.ports.items()):
                    if other != name and not self.out & {name, other}:
                        attempt(target.send, frame)


class Machine:
    def __init__(self, lab, name, number):
        self.lab, self.name, self.number = lab, name, number
        self.disk = lab.folder / f"{name}.qcow2"
        self.log = lab.folder / f"{name}.console"
        lab.qemu("qemu-img", "create", "-q", "-f", "qcow2", "-F", "raw", "-b", lab.base / "disk.img", self.disk)

    def switch_on(self):
        """Start the machine. `wait` until it is up."""
        ours, theirs = socket.socketpair()
        cable = self.lab.switch.plug_in(self.name)
        words = ["console=ttyS0", "root=/dev/vda", "rw", "quiet", "net.ifnames=0", f"systemd.hostname={self.name}",
                 f"ip=10.7.0.{self.number}::10.7.0.254:255.255.255.0:{self.name}:eth0:off"]
        accelerator = "kvm" if self.lab.kvm else "tcg"
        self.process = self.lab.start([
            "-accel", accelerator, "-cpu", "host" if self.lab.kvm else "max", "-smp", 2, "-m", 9216,
            "-nodefaults", "-no-reboot", "-display", "none", "-serial", f"file:{self.log}",
            "-kernel", self.lab.base / "vmlinuz", "-initrd", self.lab.base / "initrd", "-append", " ".join(words),
            "-drive", f"file={self.disk},if=virtio,cache=writeback",
            "-drive", f"file={self.lab.data},if=virtio,format=raw,readonly=on",
            "-device", "virtio-rng-pci",
            "-netdev", f"socket,id=net,fd={cable.fileno()}",
            "-device", f"virtio-net-pci,netdev=net,mac=52:54:00:07:00:{self.number:02x},romfile=",
            "-chardev", f"socket,id=lab,fd={theirs.fileno()}", "-device", "virtio-serial-pci",
            "-device", "virtserialport,chardev=lab,name=lab",
        ], [cable, theirs])
        self.port = ours
        self.answers = ours.makefile("rb")
        return self

    def answer(self, seconds):
        self.port.settimeout(seconds)
        try:
            line = self.answers.readline()
        except TimeoutError:
            line = b""
        if not line:
            console = self.log.read_text(errors="replace")[-3000:]
            raise SystemExit(f"{self.name} does not answer. Its console says:\n{console}")
        return json.loads(line)

    def wait(self):
        while "ready" not in self.answer(60 if self.lab.kvm else 600):
            pass
        return self

    def ask(self, script, user="root", seconds=60, text=""):
        """Run a shell script. Returns its exit code and output."""
        command = ["bash", "-c", script]
        if user != "root":
            command = ["runuser", "-l", user, "-c", script]
        self.port.sendall(json.dumps({"command": command, "input": text, "seconds": seconds}).encode() + b"\n")
        answer = self.answer(seconds + 30)
        return answer["code"], answer["text"].strip()

    def do(self, script, **options):
        code, text = self.ask(script, **options)
        assert code == 0, f"{self.name}: {script}\nexit code {code}\n{text}"
        return text

    def cut_power(self):
        """Nothing that the machine did not write to its disk survives this."""
        self.process.kill()
        self.process.wait()
        self.lab.switch.unplug(self.name)
        self.port.close()

    def cut_cable(self):
        self.lab.switch.out.add(self.name)

    def mend_cable(self):
        self.lab.switch.out.discard(self.name)


class Lab:
    """`with Lab(podly) as lab: oak, elm = lab.machines("oak", "elm")`"""

    NAMES = ("oak", "elm", "fir")  # 10.7.0.1 and so on. The machines do not know each other's names.

    def __init__(self, podly, **extra):
        self.extra = extra
        self.podly = Path(podly).resolve()

    def __enter__(self):
        self.kvm = os.access("/dev/kvm", os.R_OK | os.W_OK)
        self.programs, self.env, self.data_folders = find_qemu()
        self.base = build_disk()
        self.folder = Path(tempfile.mkdtemp(prefix="run-", dir=CACHE))
        self.switch, self.processes = Switch(), []
        # A read-only disk with podly and the image of the jobs.
        files = self.folder / "files"
        files.mkdir()
        shutil.copy(self.podly, files / "podly")
        for name, source in self.extra.items():
            shutil.copy(source, files / name)
        run("podman", "save", "-q", "-o", files / "image.tar", JOB_IMAGE)
        self.data = self.folder / "data.img"
        size = sum(file.stat().st_size for file in files.iterdir()) // 950000 + 40
        make_disk(files, self.data, f"{size}M")
        shutil.rmtree(files)
        return self

    def __exit__(self, *problem):
        for process in self.processes:
            process.kill()
            process.wait()
        for name in list(self.switch.ports):
            self.switch.unplug(name)
        if problem[0] and not issubclass(problem[0], KeyboardInterrupt):
            print(f"disks and consoles are in {self.folder}", file=sys.stderr)
        else:
            shutil.rmtree(self.folder)

    def qemu(self, program, *arguments):
        run(self.programs / program, *arguments, env=self.env)

    def start(self, arguments, sockets):
        command = [self.programs / "qemu-system-x86_64", *self.data_folders, *arguments]
        process = subprocess.Popen([str(part) for part in command], env=self.env, stdin=subprocess.DEVNULL,
                                   pass_fds=[end.fileno() for end in sockets])
        for end in sockets:
            end.close()
        self.processes.append(process)
        return process

    def machines(self, *names):
        """Start machines at the same time, and wait for all."""
        start = time.monotonic()
        machines = [Machine(self, name, self.NAMES.index(name) + 1).switch_on() for name in names]
        for machine in machines:
            machine.wait().do("echo nameserver 10.7.0.99 >/etc/resolv.conf")  # Nobody answers there.
        print(f"{len(names)} machines are up after {time.monotonic() - start:.1f} s", flush=True)
        return machines
