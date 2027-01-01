"""Podly on several virtual machines: network file systems, cut cables and power failures.

python3 verification/machines/test.py PODLY [TEST...]
"""
import json
import random
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from lab import Lab, build_disk, find_qemu

IMAGE = "docker.io/library/debian:trixie-slim"


def wait(what, ready, seconds=40):
    end = time.monotonic() + seconds
    while not (value := ready()):
        assert time.monotonic() < end, f"waited too long: {what}"
        time.sleep(0.1)
    return value


class Podly:
    """What the user `dev` does on one machine."""

    def __init__(self, machine):
        self.machine = machine

    def set_up(self, load_image=True):
        # Each container gets a witness that Podly does not know. A job adds a line when it starts.
        self.machine.do("""
            loginctl enable-linger dev
            cat >/usr/local/bin/podman <<'END'
#!/bin/sh
[ "$1" = run ] && shift && exec /usr/bin/podman run --volume=/home/dev/witness:/witness "$@"
exec /usr/bin/podman "$@"
END
            chmod +x /usr/local/bin/podman
            ln -s /lab/podly /usr/local/bin/podly""")
        self.do("mkdir witness")
        if load_image:
            self.do("podman load -q -i /lab/image.tar")

    def do(self, script, **options):
        return self.machine.do(script, user="dev", **options)

    def start(self, command, log):
        self.do(f"setsid {command} >>{log} 2>&1 </dev/null &")

    def serve(self):
        self.start(f"podly cluster init --image {IMAGE}", "server.log")
        wait("the server answers", lambda: self.machine.ask("podly cluster status", user="dev")[0] == 0)

    def work(self, image=IMAGE):
        option = f" --image {image}" if image else ""
        self.start(f"podly worker start --cpus 2 --ram-gb 8{option}", "worker.log")
        started = time.monotonic()

        def ready():
            # A reboot can leave the previous worker online on the server.
            # Require a capacity report newer than this start, in whole seconds.
            elapsed = int(time.monotonic() - started)
            code, text = self.machine.ask("podly cluster workers --json", user="dev")
            return code == 0 and any(
                w["name"] == self.machine.name and w["online"] and w["capacity"] and w["last_seen_secs"] < elapsed
                for w in json.loads(text)
            )

        try:
            # The worker can import an image before its 60-second container check.
            wait(f"{self.machine.name} offers capacity", ready, seconds=90)
        except AssertionError as late:
            _, details = self.machine.ask(
                "tail -20 /home/dev/worker.log; uptime; free -m; ps -U dev -o pid,stat,etime,wchan,comm")
            raise AssertionError(f"{late}\n{details}") from late
        print(f"{self.machine.name} offers capacity after {time.monotonic() - started:.1f} s", flush=True)

    def join(self, server):
        self.do("podly cluster join --no-start", text=server.do("podly cluster invite") + "\n")

    def token(self, name):
        origin = json.loads(self.do("cat .local/state/podly/cluster/client/server.json"))["server"]
        return f"{name}@{origin}"

    def submit(self, name, seconds):
        """The job gets a file with its name, and leaves one with twice its name."""
        script = (f"echo {name} >>/witness/starts; sync; sleep {seconds}; cat input/{name} input/{name} >output/twice; "
                  f"echo {name} >>/witness/ends; sync")
        return self.do(f"echo {name} >{name}; podly cluster submit --force --id {self.token(name)} --input {name} --cmd '{script}'").splitlines()[-1]

    def results(self, name):
        return self.do(f"podly cluster collect {name} results-{name} && cat results-{name}/twice").split()

    def jobs(self):
        return {job["id"]: job for job in json.loads(self.do("podly cluster status --all --json"))}

    def state(self, name):
        return self.jobs()[name]["state"]

    def seen(self, what):
        return self.do(f"touch witness/{what}; cat witness/{what}").split()


def cluster(lab):
    """A server on oak, and workers on elm and fir."""
    oak, elm, fir = people = [Podly(machine) for machine in lab.machines("oak", "elm", "fir")]
    with ThreadPoolExecutor() as at_once:
        list(at_once.map(Podly.set_up, people))
    oak.serve()
    for worker in (elm, fir):
        worker.join(oak)
        worker.work()
    return oak, elm, fir


def network_file_systems(podly):
    """The server and a worker refuse to keep their records on another machine."""
    with Lab(podly) as lab:
        oak, elm = lab.machines("oak", "elm")
        for machine in (oak, elm):
            machine.do(": >/etc/resolv.conf")  # No waiting for names.
        oak.do("""mkdir -p /export/home && chown dev /export/home && systemctl start ssh
            echo '/export 10.7.0.0/24(rw,sync,no_subtree_check,fsid=0)' >/etc/exports && systemctl start nfs-server""")
        key = elm.do("mkdir -m 700 .ssh; ssh-keygen -q -t ed25519 -N '' -f .ssh/id_ed25519 </dev/null; cat .ssh/id_ed25519.pub", user="dev")
        oak.do("mkdir -p .ssh && cat >>.ssh/authorized_keys", user="dev", text=key + "\n")
        elm.do("""mkdir -p /mnt/nfs4 /mnt/nfs3 /mnt/memory && modprobe fuse
            mount -t nfs4 10.7.0.1:/ /mnt/nfs4 && mount -t nfs -o vers=3,nolock 10.7.0.1:/export /mnt/nfs3
            mount -t tmpfs none /mnt/memory && chmod 777 /mnt/memory""")
        elm.do("mkdir sshfs && sshfs -o StrictHostKeyChecking=no 10.7.0.1:/export/home sshfs", user="dev")
        print(elm.do("findmnt -rno TARGET,FSTYPE | grep -E 'mnt|sshfs'"))
        invitation = "podly:" + "ab" * 16 + "-" + "cd" * 16 + "@127.0.0.1:1\n"
        for folder, name in (("/mnt/nfs4/home", "NFS"), ("/mnt/nfs3/home", "NFS"), ("/home/dev/sshfs", "FUSE")):
            for command in ("cluster init", "cluster join", "worker start"):
                code, text = elm.ask(f"PODLY_STATE_DIR={folder}/x timeout 10 /lab/podly {command}", user="dev", text=invitation)
                assert code == 1 and f"is on {name}. Set PODLY_STATE_DIR to a directory on a local disk" in text, (folder, command, code, text)
            assert elm.do(f"find {folder}/x -type f", user="dev") == "", "it wrote something there"
        elm.do("podman load -q -i /lab/image.tar",user="dev")
        for folder in ("/home/dev/local", "/mnt/memory/x"):
            code, text = elm.ask(f"PODLY_STATE_DIR={folder} timeout 3 /lab/podly cluster init --image {IMAGE}", user="dev")
            assert code == 124 and "listening" in text, (folder, code, text)


def mount_nfs(oak, elm):
    for host in (oak, elm):
        host.machine.do(": >/etc/resolv.conf")
    oak.machine.do("""mkdir -p /export && chown dev /export
        echo '/export 10.7.0.0/24(rw,sync,no_subtree_check,fsid=0)' >/etc/exports && systemctl start nfs-server""")
    elm.machine.do("mkdir /mnt/jobs && mount -t nfs4 10.7.0.1:/ /mnt/jobs")


def shared_volume(podly):
    """Enable shared storage on a foreground cluster, then lose and restore the NFS mount."""
    with Lab(podly) as lab:
        oak, elm = [Podly(machine) for machine in lab.machines("oak", "elm")]
        mount_nfs(oak, elm)
        for person in (oak, elm):
            person.set_up()
        init = f"podly cluster init --image {IMAGE}"
        # A background shell command otherwise ignores Ctrl-C.
        pid = oak.do(f"setsid env --default-signal=INT {init} >server.log 2>&1 </dev/null & echo $!")
        wait("server online", lambda: oak.machine.ask("podly cluster status", user="dev")[0] == 0)
        elm.join(oak)
        elm.work()
        elm.do("podly worker stop --drain --wait")
        oak.do(f"kill -INT {pid}")
        wait("server stopped", lambda: oak.machine.ask("podly cluster status", user="dev")[0] != 0)
        oak.start(f"{init} --shared-data /export", "server.log")
        wait("server online", lambda: oak.machine.ask("podly cluster status", user="dev")[0] == 0)
        elm.do("podly cluster join --no-start --shared-data /mnt/jobs", text=oak.do("podly cluster invite") + "\n")
        assert "/mnt/jobs" in elm.do("podly worker doctor")
        elm.start("podly worker start", "worker.log")
        wait("worker offers capacity", lambda: "online" in oak.do("podly cluster workers"))
        oak.do("podly cluster config set shared-output-gb 200")
        oak.do("echo data >/export/data/example")
        oak.do(f"""podly cluster submit --force --id {oak.token("writer")} --cmd 'cat /shared/data/example > /shared-output/file'""")
        wait("writer succeeds", lambda: oak.state("writer") == "succeeded")
        assert oak.do("cat /export/output/writer/file") == "data"
        oak.do("""podly cluster submit --force --cmd '
            touch /shared/output/writer/file && exit 1
            touch /shared/data/example && exit 1
            cat /shared/output/writer/file >output/result' --collect answer""")
        assert oak.do("cat answer/result") == "data"
        elm.machine.do("umount /mnt/jobs")
        wait("worker notices missing volume", lambda: "check the shared volume" in elm.do("cat worker.log"))
        oak.submit("waiting", 0)
        time.sleep(2)
        assert oak.state("waiting") == "queued"
        assert elm.do("ls -A /mnt/jobs") == ""
        elm.machine.do("mount -t nfs4 10.7.0.1:/ /mnt/jobs")
        wait("worker accepts jobs again", lambda: oak.state("waiting") == "succeeded")


def cables(podly):
    """Jobs go on without the network, and their results arrive later."""
    with Lab(podly) as lab:
        oak, elm, fir = cluster(lab)
        for name in ("a", "b", "c", "d"):
            oak.submit(name, 6)
        wait("all jobs start", lambda: len(elm.seen("starts") + fir.seen("starts")) == 4)
        elm.machine.cut_cable()
        oak.submit("e", 0)
        wait("the jobs of fir end", lambda: sum(job["state"] == "succeeded" for job in oak.jobs().values()) == 3)
        wait("elm finishes alone", lambda: len(elm.seen("ends")) == 2)
        there = {name: job for name, job in oak.jobs().items() if job["worker"] == "elm"}
        assert len(there) == 2 and all(job["state"] == "running" for job in there.values()), there
        elm.machine.mend_cable()
        wait("the results of elm arrive", lambda: all(job["state"] == "succeeded" for job in oak.jobs().values()))
        assert sorted(elm.seen("starts") + fir.seen("starts")) == ["a", "b", "c", "d", "e"]


def delivery(podly):
    """Lose power after committing success but before delivering the job. The job never calls sync."""
    with Lab(podly) as lab:
        oak, elm = map(Podly, lab.machines("oak", "elm"))
        for host in (oak, elm):
            host.set_up()
        oak.serve()
        elm.join(oak)
        oak.do(f"""podly cluster submit --force --id {oak.token("result")} --require-output pkg/file --cmd '
            touch /witness/started
            while [ ! -e /witness/release ]; do sleep .05; done
            mkdir output/pkg
            echo contents >output/pkg/file
            echo message
            echo diagnostic >&2'""")
        # The debug hook aborts immediately after the journal commit.
        elm.start(f"sh -c 'ulimit -c 0; PODLY_CRASH=finished podly worker start --cpus 1 --ram-gb 8 --image {IMAGE}; "
                  "echo $? >status'", "worker.log")
        elm.do("until test -e witness/started; do sleep .05; done")
        elm.machine.cut_cable()  # Even the first log bytes must come from disk after reboot.
        elm.do("touch witness/release; until test -s status; do sleep .05; done; grep -qx 134 status")
        elm.machine.cut_power()
        assert oak.state("result") in ("starting", "running")
        elm.machine.mend_cable()
        elm.machine.switch_on().wait()
        elm.work()
        oak.do("podly cluster collect result got --timeout 30s")
        oak.do("echo contents | cmp - got/pkg/file")
        oak.do("set -o pipefail; podly cluster logs result --follow | cmp - <(echo message)")
        oak.do("set -o pipefail; podly cluster logs result --stderr --follow | cmp - <(echo diagnostic)")


def power(podly):
    """Cut the power of the server and of a worker at random moments."""
    seed = random.randrange(10**6)
    print("seed", seed, flush=True)
    chance = random.Random(seed)
    with Lab(podly) as lab:
        oak, elm, fir = cluster(lab)
        accepted, ends = [], {}
        for cut in range(8):
            for number in range(4):
                accepted.append(oak.submit(f"job-{cut}-{number}", round(chance.uniform(0, 5), 1)))
            victim = oak if cut % 2 else elm
            time.sleep(chance.uniform(0, 2))
            victim.machine.cut_power()
            victim.machine.switch_on().wait()
            if victim is oak:
                oak.serve()
            else:
                elm.work()
            jobs = oak.jobs()
            assert set(accepted) == set(jobs), f"the server forgot {set(accepted) - set(jobs)}"
            for name, (end, ready) in ends.items():
                assert end == (jobs[name]["state"], jobs[name]["reason"]), f"{name} changed from {end} to {jobs[name]}"
                assert not ready or jobs[name]["results"]["state"] == "ready", f"the results of {name} are gone"
            ends = {name: ((job["state"], job["reason"]), job.get("results", {}).get("state") == "ready")
                    for name, job in jobs.items() if job["state"] in ("succeeded", "failed", "not started")}
        over = ("succeeded", "failed")
        wait("all jobs end", lambda: all(job["state"] in over for job in oak.jobs().values()), 60)
        starts, finished = elm.seen("starts") + fir.seen("starts"), elm.seen("ends") + fir.seen("ends")
        assert len(starts) == len(set(starts)), f"started twice: {sorted(starts)}"
        states = {name: job["state"] for name, job in oak.jobs().items()}
        for name, state in states.items():
            assert state != "succeeded" or name in finished, f"{name} did not succeed"
        wait("all results arrive", lambda: all(
            job["results"]["state"] == "ready" for job in oak.jobs().values() if job["state"] == "succeeded"))
        assert "0" == elm.do("ls .local/state/podly/cluster/worker/jobs | wc -l"), "elm keeps old folders"
        for name, state in states.items():
            assert state != "succeeded" or oak.results(name) == [name, name], f"the results of {name} are wrong"
        lost = [name for name in finished if states[name] != "succeeded"]
        print(f"{len(states)} jobs, 8 power failures: {len(finished)} finished, {len(starts)} started, "
              f"{list(states.values()).count('failed')} failed, {len(lost)} finished just before the power failed", flush=True)


def full_disk(podly):
    """Results of any size are fine. If the disk of the server is almost full, they wait on the worker."""
    with Lab(podly) as lab:
        oak, elm = people = [Podly(machine) for machine in lab.machines("oak", "elm")]
        with ThreadPoolExecutor() as at_once:
            list(at_once.map(Podly.set_up, people))
        oak.machine.do("""folder=/home/dev/.local/state/podly/cluster/server
            runuser -u dev -- mkdir -p $folder && mount -t tmpfs -o size=300m,uid=1000,gid=1000,mode=700 none $folder""")
        oak.serve()
        elm.join(oak)
        elm.work()

        def make(name, size):
            oak.do(f"podly cluster submit --force --id {oak.token(name)} --cmd 'head -c {size}M /dev/urandom >output/data; sha256sum output/data'")
            wait(f"{name} ends", lambda: oak.state(name) == "succeeded")

        def state(name):
            return oak.jobs()[name]["results"]["state"]

        make("first", 200)
        wait("the first results arrive", lambda: state("first") == "ready")
        make("second", 200)
        wait("the second results wait", lambda: state("second") == "paused")
        make("small", 1)
        time.sleep(5)
        assert state("second") == state("small") == "paused", oak.jobs()
        print(oak.do("podly cluster status"))
        code, text = oak.machine.ask("head -c 9M /dev/urandom >big; podly cluster submit --input big --cmd true", user="dev")
        assert code == 1 and "server disk is almost full" in text, (code, text)
        oak.do("podly cluster cleanup first")
        wait("the others arrive", lambda: state("second") == state("small") == "ready")
        for name in ("second", "small"):
            assert oak.do(f"podly cluster collect {name} {name} && cd {name} && sha256sum data").split()[0] == \
                oak.do(f"podly cluster logs {name}").split()[0], f"{name} is damaged"
        assert state("first") == "deleted"
        wait("elm deletes its copies", lambda: elm.do("ls .local/state/podly/cluster/worker/jobs | wc -l") == "0")


def image_transfer(podly):
    """The worker starts with no images. The only image source is the server."""
    with Lab(podly) as lab:
        oak, elm = [Podly(machine) for machine in lab.machines("oak", "elm")]
        for machine in (oak,elm):
            machine.machine.do(": >/etc/resolv.conf")
        oak.set_up()
        elm.set_up(load_image=False)
        oak.serve()
        elm.join(oak)
        assert not elm.do("podman images -q")
        elm.work(image=None)
        job = oak.submit("received", 0)
        assert oak.results(job) == [job, job]
        image = oak.do(f"podman image inspect -f '{{{{.Id}}}}' {IMAGE}")
        assert elm.do("podman images --no-trunc -q").removeprefix("sha256:") == image
        assert json.loads(oak.do(f"podly cluster status --json {job}"))["details"]["image"] == "sha256:" + image
        assert elm.do("podman images --format '{{.Repository}}'") == "<none>"

        # Two more images. The operator of elm tags the first of these.
        def default(name):
            """Restart the server with another default image, and run a job with it."""
            oak.do(f"podman commit -q $(podman create {IMAGE} {name}) localhost/{name}")
            oak.do("pkill -x podly")
            wait("the server stops", lambda: oak.machine.ask("podly cluster status", user="dev")[0] != 0)
            oak.start(f"podly cluster init --image localhost/{name}", "server.log")
            wait("the worker is back", lambda: "2/2" in oak.machine.ask("podly cluster workers", user="dev")[1])
            assert oak.results(oak.submit(name, 0)) == [name, name]
            return oak.do(f"podman image inspect -f '{{{{.Id}}}}' localhost/{name}")

        there = lambda image: elm.machine.ask(f"podman image exists {image}", user="dev")[0] == 0
        tagged, unused = default("tagged"), default("unused")
        elm.do(f"podman tag {tagged} localhost/mine")
        assert there(image) and there(tagged) and there(unused)
        elm.do("fallocate -l $(( $(df -B1 --output=avail . | tail -1) - $(df -B1 --output=size . | tail -1) / 50 )) filler")
        wait("the worker removes the image that nobody needs", lambda: not there(unused))
        assert there(image) and there(tagged), elm.do("podman images")
        elm.do("rm filler")
        wait("the worker takes jobs again", lambda: "2/2" in oak.do("podly cluster workers"))
        again = oak.submit("again", 0)
        assert oak.results(again) == [again, again] and there(unused)


def services(podly):
    """Install both roles, lose power, drain and restart, then remove only Podly's units."""
    with Lab(podly) as lab:
        oak, elm = map(Podly, lab.machines("oak", "elm"))
        for host in (oak, elm):
            host.set_up()
            host.do("mkdir -p .config/systemd/user && echo untouched >.config/systemd/user/other.service")
        try:
            oak.do(f"podman tag {IMAGE} localhost/podly-base")
            install = "podly cluster init --install-services"
            pid = oak.do("setsid podly cluster init >server.log 2>&1 </dev/null & echo $!")
            wait("foreground server", lambda: oak.machine.ask("podly cluster status", user="dev")[0] == 0)
            code, text = oak.machine.ask(install, user="dev")
            assert code and "Ctrl-C" in text, text
            oak.do("test ! -e .config/systemd/user/podly-server.service && podly cluster status")
            oak.do(f"kill -TERM {pid}")
            wait("foreground server stops", lambda: oak.machine.ask("podly cluster status", user="dev")[0] != 0)

            oak.machine.do("loginctl disable-linger dev")
            message = oak.do(install)
            print(message, flush=True)
            changed = oak.machine.do("loginctl show-user dev --property=Linger --value") == "yes"
            assert "Enabling linger" in message
            if not changed:
                assert "sudo loginctl enable-linger" in message
                oak.machine.do("loginctl enable-linger dev")
            server_pid = "systemctl --user show podly-server --property=MainPID --value"
            pid = oak.do(server_pid)
            assert int(pid) > 0
            oak.do(install)
            assert oak.do(server_pid) == pid
            invite = oak.do("podly cluster invite")
            code, text = elm.machine.ask("podly cluster join --install-services --runtime runc", user="dev")
            assert code and "--save" in text, text
            print(elm.do("podly cluster join --install-services --cpus 2 --ram-gb 8 --runtime runc --save",
                         text=invite + "\n"), flush=True)
            def ready():
                return oak.machine.ask("podly cluster workers | grep -q online", user="dev")[0] == 0
            wait("first start", ready)
            elm.machine.cut_cable()
            wait("remove disconnected worker", lambda: oak.machine.ask("podly cluster remove elm", user="dev")[0] == 0)
            elm.machine.mend_cable()
            # The old supervisor cannot drain against a revoked registration.
            elm.do("systemctl --user stop podly-worker.service")
            elm.join(oak)
            elm.do("podly worker start")
            wait("service rejoins", ready)
            oak.do("podly cluster doctor")
            code, text = elm.machine.ask("podly cluster doctor --json", user="dev")
            assert code and any(item["name"] == "server" and not item["ok"] and "podly worker doctor" in item["detail"]
                                for item in json.loads(text)), text
            for host, role in ((oak, "cluster"), (elm, "worker")):
                checks = json.loads(host.do(f"podly {role} doctor --json"))
                assert all(item["ok"] for item in checks), checks
                if role == "worker":
                    assert any("runtime runc" in item["detail"] for item in checks), checks
            # runuser -l opens a PAM session. Check both sides of the final logout.
            state = "loginctl show-user dev --property=State --value"
            pids = {}
            for host, unit in ((oak, "podly-server"), (elm, "podly-worker")):
                assert host.do(state) in ("active", "online")
                pids[host] = int(host.do(f"systemctl --user show {unit} --property=MainPID --value"))
                wait("last logout", lambda: host.machine.do(state) == "lingering")
            # setpriv lets the client submit and collect without opening another login.
            client = "cd /home/dev && HOME=/home/dev setpriv --reuid=dev --regid=dev --init-groups podly cluster"
            first = oak.machine.do(f"{client} submit --cmd 'echo before >output/message'")
            oak.machine.do(f"{client} collect {first} before --timeout 20s")
            assert oak.machine.do("cat /home/dev/before/message") == "before"
            for host, pid in pids.items():
                assert host.machine.do(state) == "lingering"
                host.machine.do(f"test -d /proc/{pid}")
            for host in (oak, elm):
                host.machine.do("sync")
                host.machine.cut_power()
                host.machine.switch_on().wait()
            wait("boot without a login", ready)
            # The service must use the saved runtime after reboot, even though Podman defaults to crun.
            assert elm.do("podman info --format '{{.Host.OCIRuntime.Name}}'") == "crun"
            job = oak.do("podly cluster submit --cmd 'while [ ! -e /witness/release ]; do sleep 0.1; done'")
            wait("container starts", lambda: elm.machine.ask(f"podman container exists podlyjob-{job}", user="dev")[0] == 0)
            assert elm.do(f"podman inspect --format '{{{{.OCIRuntime}}}}' podlyjob-{job}") == "runc"
            elm.do("touch witness/release")
            oak.do(f"podly cluster wait {job} --timeout 20s")
            second = oak.submit("after", 0)
            assert oak.results(second) == [second, second]
            elm.do("podly worker stop --drain --wait")
            elm.machine.cut_power()
            elm.machine.switch_on().wait()
            time.sleep(2)
            assert "2/2" not in oak.do("podly cluster workers")
            elm.do("podly worker start --runtime default --save")
            wait("ready after start",lambda: "2/2" in oak.do("podly cluster workers"))
            assert "runtime default" in elm.do("podly worker doctor")
            # Enable shared storage on the installed cluster.
            mount_nfs(oak, elm)
            elm.do("podly worker stop --drain --wait")
            oak.do("systemctl --user stop podly-server.service")
            oak.do(install + " --shared-data /export")
            elm.do("podly cluster join --no-start --shared-data /mnt/jobs", text=oak.do("podly cluster invite") + "\n")
            text = elm.do("podly worker doctor")
            assert "stopped on request" in text and "/mnt/jobs" in text, text
            elm.do("podly worker start")
            assert "/mnt/jobs" in elm.do("podly worker doctor")
            wait("service offers capacity", ready)
            for host in (elm, oak):
                host.do("podly cluster uninstall-services")
                assert host.do("cat .config/systemd/user/other.service") == "untouched"
                assert not host.do("find .config/systemd/user -name 'podly-*.service'")
                assert host.machine.do("loginctl show-user dev --property=Linger --value") == "yes"
            if changed:
                oak.do("podly cluster uninstall-services --disable-linger")
                assert oak.machine.do("loginctl show-user dev --property=Linger --value") == "no"
            else:
                assert oak.machine.ask("podly cluster uninstall-services --disable-linger",user="dev")[0]
            assert elm.machine.ask("podly cluster uninstall-services --disable-linger",user="dev")[0]
        except Exception:
            for host in (oak, elm):
                print(host.machine.ask("journalctl --no-pager -n 15 --user-unit=podly-server --user-unit=podly-worker; loginctl show-user dev -p Linger"))
            raise


TESTS = {test.__name__: test for test in (network_file_systems, shared_volume, cables, delivery, power, full_disk, image_transfer, services)}

if __name__ == "__main__":
    podly, names = sys.argv[1], sys.argv[2:]
    if len(names) == 1:
        TESTS[names[0]](podly)
        sys.exit()

    def run_case(name):
        result = subprocess.run([sys.executable, __file__, podly, name], stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        print(f"=== {name}: {'FAILED' if result.returncode else 'passed'}\n{result.stdout}", flush=True)
        return result.returncode != 0

    # Finish shared downloads and disk creation before starting parallel tests.
    find_qemu()
    build_disk()
    start = time.monotonic()
    # Each case boots two or three guests. Keep enough CPU and memory
    # free for the workers' startup checks on small CI runners.
    names = names or list(TESTS)
    with ThreadPoolExecutor(max_workers=2) as pool:
        failed = sum(pool.map(run_case, names))
    print(f"{len(names) - failed} passed, {failed} failed, {time.monotonic() - start:.0f} s")
    sys.exit(bool(failed))
