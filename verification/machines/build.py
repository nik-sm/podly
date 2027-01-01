"""Test the image builder in an ordinary sandbox with its own PID namespace."""
import json
import re
import sys
import time
from pathlib import Path

from lab import Lab
from test import Podly, wait

podly, base, proxy = sys.argv[1:]
with Lab(podly, **{"base.tar": base, "proxy.tar": proxy}) as lab:
    host, mirror = lab.machines("oak", "elm")
    mirror.do(r"""cat >/mirror.py <<'END'
import socket
with socket.create_server(("",8000)) as server:
    while True:
        client, _ = server.accept()
        with client:
            if client.recv(4096):
                client.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: 8\r\n\r\napproved")
END
setsid python3 /mirror.py >/server.log 2>&1 </dev/null &""")
    oak = Podly(host)
    oak.set_up(load_image=False)
    host.do("""
        rm /usr/local/bin/podman
        mkdir -p /home/dev/.local/share/containers
        mount -t tmpfs -o size=5G tmpfs /home/dev/.local/share/containers
        chown -R dev:dev /home/dev/.local
        : >/etc/resolv.conf
    """)
    oak.do("for file in image base proxy; do podman load -q -i /lab/$file.tar || exit; done", seconds=150)
    oak.start("podly cluster init", "server.log")
    wait("server", lambda: host.ask("podly cluster status", user="dev")[0] == 0)
    assert not mirror.do("cat /server.log")
    oak.do("""mkdir project && cd project
cp /lab/image.tar .
mkdir game
printf 'hello' >game/marker
cat >game/Containerfile <<'END'
FROM docker.io/library/debian:trixie-slim AS prepare
COPY marker /marker
RUN cat /marker >/test
FROM scratch AS export
COPY --from=prepare /test /test
FROM prepare AS final
ENTRYPOINT ["cat", "/test"]
END
cat >run <<'END'
set -euo pipefail
podman load -q -i image.tar
image_id=$(podly cluster build --image game game)
test "$image_id" = "$(podly cluster build --image second game)"
podly cluster build --target export --output type=local,dest=./artifacts game
test "$(cat artifacts/test)" = hello
podly cluster submit --force --id test-build@"$(cat /run/podly-cluster/server)" --image "$image_id" --entrypoint default
END
""")
    print(oak.do("cd project && podly tmp --offline --cluster -- bash run", seconds=100), flush=True)
    oak.do(r"""cd project
mkdir online
cat >online/request <<'END'
set -euo pipefail
proxy=$(echo "$http_proxy" | cut -d/ -f3 | cut -d: -f1)
fetch() {
    exec 3<>"/dev/tcp/$proxy/3128"
    printf 'GET http://10.7.0.2:%s/asset HTTP/1.0\r\nHost: 10.7.0.2:%s\r\n\r\n' "$1" "$1" >&3
    cat <&3
    exec 3>&-
}
fetch 8000 > /allowed
grep -q approved /allowed
fetch 8001 > /denied
grep -q '403 Forbidden' /denied
if timeout 3 bash -c 'echo GET >/dev/tcp/10.7.0.2/8000'; then exit 1; fi
END
cat >online/Containerfile <<'END'
FROM docker.io/library/debian:trixie-slim
COPY request /request
RUN bash /request
END
""")
    print(oak.do("""cd project && podly tmp --cluster --offline --allow 10.7.0.2:8000 -- bash -euc '
podman load -q -i image.tar
podly cluster build --image network online'""", seconds=120), flush=True)

    def start_worker(command):
        oak.start("bash -euc '" + command + "'", "worker.log")
        wait("online", lambda: "online" in oak.do("podly cluster workers"))

    start_worker("podly cluster invite | podly cluster join --name oak")
    oak.do("podly worker stop --drain --wait")
    start_worker("podly worker start --no-enforce-resource-limits")
    assert "accounting" in oak.do("podly cluster workers")
    oak.do("podly worker stop --drain --wait")
    start_worker("podly worker start --enforce-resource-limits --cpus 2 --ram-gb 8 --scratch-gb 10 --tag build --save")
    assert "enforced" in oak.do("podly cluster workers")
    oak.do("podly cluster wait --timeout 60 test-build")
    assert oak.do("podly cluster logs --follow test-build") == "hello"

    # Both names move on to a new image. Only then cleanup removes the old one.
    clean = "podly cluster cleanup --older-than 0s --images --json"
    images = lambda options: [row["id"] for row in json.loads(oak.do(f"{clean} {options}")) if row["image"]]
    assert not images("--dry-run")
    old = json.loads(oak.do("podly cluster status --json test-build"))["details"]["image"]
    oak.do("""cd project && printf changed >game/marker
cat >again <<'END'
podman load -q -i image.tar
podly cluster build --image game game
podly cluster build --image second game
END
podly tmp --offline --cluster -- bash -eu again""", seconds=100)
    time.sleep(1)
    assert images("--dry-run") == [old]
    assert images("--yes") == [old]
    assert not images("--yes")
    code, text = host.ask(f"cd project && podly cluster submit --image {old} --entrypoint default", user="dev")
    assert code == 1 and "unknown image" in text, text

    # Run the README sandbox session and the job examples in fresh projects.
    repo = Path(__file__).resolve().parents[2]
    readme = (repo / "README.md").read_text()
    sandbox, job = (readme.split(section, 1)[1].split("\n## ", 1)[0] for section in
                    ("## Start a sandbox", "## Start a cluster"))
    commands = "\n".join(re.findall(r"```sh\n(.*?)```", sandbox, re.S))
    submit = re.findall(r"```sh\n(.*?)```", job, re.S)[-1]
    assert "podly allow" in commands and "podly cluster collect" in submit
    output = oak.do("set -e\nmkdir demo && cd demo\n" + commands + "\n" + submit, seconds=120)
    assert output.endswith("hello"), output
    oak.do("cd demo && podly init && podly ls")
    guide = (repo / "docs/jobs.md").read_text()
    examples = "\n".join(re.findall(r"```sh\n(.*?)```", guide, re.S))
    assert "podly cluster submit" in examples
    host.do("cat >/home/dev/examples <<'END_OF_EXAMPLES'\n" + examples + "\nEND_OF_EXAMPLES")
    print(oak.do(r"""set -e
mkdir articles && cd articles && cp /lab/image.tar ../examples .
printf 'image.tar\n' >.gitignore
podly run --cluster --offline -- bash -euc '
podman load -q -i image.tar
git init -q
printf "all:\n\t@echo built\n" >Makefile
bash -euo pipefail examples'
podly stop""", seconds=150), flush=True)
