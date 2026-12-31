#!/usr/bin/env bash
# Run inside the Podly development sandbox with nested Podman.
set -euo pipefail
test "${PODLY_SANDBOX:-}" = 1
bin=$(realpath "${1:-target/debug/podly}")
root=$(mktemp -d)
server=
worker=
finish() {
    if [[ -n "$worker" ]]; then kill "$worker" 2>/dev/null || true; wait "$worker" || true; fi
    if [[ -n "$server" ]]; then kill "$server" 2>/dev/null || true; wait "$server" || true; fi
    if [[ -f "$root/worker.log" ]]; then tail -12 "$root/worker.log"; fi
    podman unshare rm -rf -- "$root"
}
trap finish EXIT
cd "$root"
unset PODLY_CLUSTER_DIR
export PODLY_STATE_DIR="$root/server" PODLY_CONFIG_DIR="$root/config"
mkdir project context
"$bin" cluster init --listen 127.0.0.1:0 >server.log 2>&1 &
server=$!
for i in {1..100}; do "$bin" cluster status &>/dev/null && break; sleep .1; done
"$bin" cluster invite | PODLY_STATE_DIR="$root/worker" "$bin" cluster join --no-start --name images
(cd project && "$bin" tmp --offline --cluster -- true)
sockets=("$root"/server/cluster/server/agents/*)
export PODLY_CLUSTER_DIR="${sockets[0]}"
for name in build run; do
    printf '[storage]\ndriver="overlay"\nrunroot="%s/%s-run"\ngraphroot="%s/%s-store"\n' "$root" "$name" "$root" "$name" >"$root/$name.conf"
done
# The worker has a separate image store, with only the startup probe image.
podman save -q --format oci-archive -o probe.tar docker.io/library/debian:trixie-slim
CONTAINERS_STORAGE_CONF="$root/run.conf" podman load -q -i probe.tar
export CONTAINERS_STORAGE_CONF="$root/build.conf"
printf '#include <stdio.h>\nint main(void){FILE*f=fopen("/marker","r");return f?putchar(getc(f))<0:1;}\n' >main.c
cc -static -Os -o context/print main.c
cat >context/Containerfile <<'EOF'
FROM scratch AS files
COPY marker /marker
FROM scratch
COPY --from=files /marker /marker
COPY print /print
ENTRYPOINT ["/print"]
EOF
printf A >context/marker
image_id=$("$bin" cluster build --image game context)
[[ "$image_id" =~ ^sha256:[a-f0-9]{64}$ ]]
a=$("$bin" cluster submit --force --image game --entrypoint default)
printf B >context/marker
second=$("$bin" cluster build --image game --output "type=local,dest=$root/combined" context 2>combined.log)
grep -Fx "podly: exported to $root/combined" combined.log
test "$(cat combined/marker)" = B
[[ "$image_id" != "$second" ]]
"$bin" cluster build --target files --output "type=local,dest=$root/export" context >export.out 2>export.log
test ! -s export.out
grep -Fx "podly: exported to $root/export" export.log
test "$(cat export/marker)" = B
echo 'NOT_A_DIRECTIVE' >context/Containerfile
if "$bin" cluster build --image game --output "type=local,dest=$root/failed" context 2>failed.log; then exit 1; fi
if grep -F 'podly: exported to' failed.log; then exit 1; fi
"$bin" cluster images --json | python3 -c 'import json, sys; assert json.load(sys.stdin)["images"] == {"game": sys.argv[1]}' "$second"
"$bin" cluster submit --force --dry-run --json --image game --entrypoint default |
    python3 -c 'import json, sys
preview = json.load(sys.stdin)
assert preview["image"] == sys.argv[1] and preview["image_bytes"] > 0, preview' "$second"
b=$("$bin" cluster submit --force --image game --entrypoint default)
c=$("$bin" cluster submit --force --image "$image_id" --entrypoint /print)
# The scratch image has one executable and no shell.
printf '#!/print\n' >check
chmod +x check
d=$("$bin" cluster submit --force --image game ./check)
if "$bin" cluster submit --force --image unknown --cmd true; then exit 1; fi
CONTAINERS_STORAGE_CONF="$root/run.conf" PODLY_STATE_DIR="$root/worker" "$bin" worker start --image docker.io/library/debian:trixie-slim --no-enforce-resource-limits --cpus 2 >worker.log 2>&1 &
worker=$!
"$bin" cluster wait "$a" "$b" "$c" "$d" --timeout 60
for pair in "$a A" "$b B" "$c A" "$d B"; do
    test "$("$bin" cluster logs -f "${pair% *}")" = "${pair#* }"
done
echo "Verified two image IDs, replacement, failed build, local export and direct entrypoints."
