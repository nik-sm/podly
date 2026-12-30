#!/usr/bin/env bash
# Run on two Linux machines with rootless Podman. The server prints a secret.
# Paste the secret at the worker prompt. Do not put the invitation in a log.
set -euo pipefail
bin=$(realpath "$0")
bin=$(realpath "${PODLY_BIN:-$(dirname "$bin")/podly}")
role=${1:-}
if [[ "$role" != server && "$role" != worker ]]; then
    echo "Usage: $0 server [--loopback] | worker [--no-enforce-resource-limits]" >&2
    exit 2
fi
shift
test "$(id -u)" != 0 || { echo "Use your ordinary Podman account." >&2; exit 1; }
"$bin" --version
unset PODLY_CLUSTER_DIR PODLY_CRASH
root=$(mktemp -d)
cd "$root"
export PODLY_STATE_DIR="$root/state" PODLY_CONFIG_DIR="$root/config"
pid=
terminal=
cleanup() {
    if [[ -n "$terminal" ]]; then
        # Discard terminal escape sequences from copy shortcuts before the shell returns.
        while IFS= read -rsn1 -t 0.02; do :; done
        stty "$terminal"
        printf '\n'
    fi
    if [[ -n "$pid" ]]; then
        if [[ "$role" == worker ]]; then
            "$bin" worker stop || true
            timeout 15 "$bin" worker stop --wait || true
        fi
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
    fi
    if [[ -f "$root/test.log" ]]; then tail -10 "$root/test.log"; fi
    rm -rf -- "$root"
}
trap cleanup EXIT
cluster() { "$bin" cluster "$@"; }
wait_for() {
    local limit=$((SECONDS+$1))
    shift
    until "$@" >/dev/null 2>&1; do
        kill -0 "$pid" || { echo "Podly stopped" >&2; exit 1; }
        ((SECONDS < limit)) || { echo "Timed out waiting for $1" >&2; exit 1; }
        sleep .5
    done
}
if [[ -t 0 ]]; then
    terminal=$(stty -g)
    stty -echo
fi
if [[ "$role" == worker ]]; then
    cluster join --name probe --no-start
    "$bin" worker start --cpus 2 --ram-gb 8 "$@" >test.log 2>&1 &
    pid=$!
    wait_for 600 cluster status test-complete
    cluster wait --timeout 120 test-complete
    "$bin" worker stop --drain --wait
    wait "$pid"
    pid=
    echo "PASS worker"
    exit 0
fi
listen=0.0.0.0
if [[ ${1:-} == --loopback ]]; then
    listen=127.0.0.1
    shift
fi
test $# = 0 || { echo "Use server or server --loopback" >&2; exit 2; }
image=docker.io/library/debian:trixie-slim
podman image exists "$image" || podman pull "$image"
"$bin" cluster init --image "$image" --listen "$listen:${PODLY_TEST_PORT:-17312}" >test.log 2>&1 &
pid=$!
wait_for 20 cluster status
echo "Copy the following invitation to the worker. Keep the invitation private."
cluster invite
online() { cluster workers | grep -q online; }
wait_for 600 online
cluster workers
head -c 8388608 /dev/urandom >random
build=$(cluster submit --input random --cmd 'cp input/random output/blob; echo built')
jobs=()
for n in 1 2 3 4; do
    jobs+=("$(cluster submit --after "$build/blob:data" --cmd 'sha256sum <input/data >output/check; echo verified')")
done
cluster wait --timeout 180 "$build" "${jobs[@]}"
for job in "${jobs[@]}"; do
    cluster collect "$job"
    test "$(cat "$job/check")" = "$(sha256sum <random)"
    test "$(cluster logs "$job")" = verified
done
failed=$(cluster submit --cmd 'echo partial >output/saved; exit 7')
rc=0
cluster collect "$failed" || rc=$?
test "$rc" = 1
test "$(cat "$failed/saved")" = partial
cluster cleanup --dry-run --older-than 0s
cluster cleanup --yes --older-than 0s --logs
origin=$(sed -n 's/.*"server":"\([a-f0-9]*\)".*/\1/p' "$PODLY_STATE_DIR/cluster/client/server.json")
cluster submit --id "test-complete@$origin" --cmd true
cluster wait --timeout 120 test-complete
offline() { ! cluster workers | grep -q ready && ! cluster workers | grep -q online; }
wait_for 45 offline
echo "PASS server"
