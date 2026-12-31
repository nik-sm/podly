#!/usr/bin/env bash
# Run on one Linux host with NVIDIA CDI. Put podly and gpu-check beside this
# script or set PODLY_BIN and GPU_CHECK to the paths of the two binaries.
set -euo pipefail
here=$(dirname "$(realpath "$0")")
bin=$(realpath "${PODLY_BIN:-$here/podly}")
check=$(realpath "${GPU_CHECK:-$here/gpu-check}")
test -x "$bin" && test -x "$check" || { echo "Missing podly or gpu-check binary" >&2; exit 1; }
test "$(id -u)" != 0 || { echo "Use your ordinary Podman account." >&2; exit 1; }
"$bin" --version
command -v nvidia-smi >/dev/null || { echo "Cannot find nvidia-smi. Run on the NVIDIA host." >&2; exit 1; }
query() { nvidia-smi --id=0 --query-gpu="$1" --format=csv,noheader,nounits; }
model=$(query name)
uuid=$(query uuid)
memory=$(query memory.total)
gb=$((memory * 1048576 / 1000000000))
echo "Testing GPU 0 ($model, $memory MiB) with a temporary server and worker."
image=docker.io/library/debian:trixie-slim
podman image exists "$image" || podman pull "$image"
unset PODLY_CLUSTER_DIR PODLY_CRASH
root=$(mktemp -d)
cd "$root"
export PODLY_STATE_DIR="$root/state" PODLY_CONFIG_DIR="$root/config"
server=
worker=
cluster() { "$bin" cluster "$@"; }
cleanup() {
    local code=$?
    trap - EXIT
    if [[ -n "$worker" ]]; then
        timeout 30 "$bin" worker stop --wait || kill "$worker" 2>/dev/null || true
        wait "$worker" || true
    fi
    if [[ -n "$server" ]]; then
        kill "$server" 2>/dev/null || true
        wait "$server" || true
    fi
    if (( code )); then
        for log in worker.log server.log; do
            if [[ -f $log ]]; then tail -20 "$log" >&2; fi
        done
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
ready() {
    local pid=$1 limit=$((SECONDS+60))
    shift
    until "$@" >/dev/null 2>&1; do
        kill -0 "$pid" 2>/dev/null || { echo "Podly stopped before startup completed" >&2; return 1; }
        ((SECONDS < limit)) || { echo "Timed out waiting for startup" >&2; return 1; }
        sleep .25
    done
}
"$bin" cluster init --image "$image" --listen 127.0.0.1:0 >server.log 2>&1 &
server=$!
ready "$server" cluster status
cluster invite | cluster join --name gpu-probe --no-start
"$bin" worker start --save --cpus 2 --ram-gb 8 --image "$image" --gpus 0 "$@" >worker.log 2>&1 &
worker=$!
online() { cluster workers | grep -q online; }
ready "$worker" online
cluster workers
"$bin" worker doctor --json
echo "PASS worker startup and doctor with GPU 0"

# Keep enough CPU and memory for two concurrent jobs. Only the GPU is scarce.
request=(--ram-gb 1 --gpus 1 --gpu-model "$model" --gpu-memory-gb "$gb")
cluster submit --dry-run "${request[@]}" --cmd true
if cluster submit --dry-run --gpus 2 --cmd true >preview 2>&1 ||
    ! grep -Fq -- "$model" preview || ! grep -Fq -- "$memory MiB" preview; then
    cat preview >&2
    echo "Expected the worker to reject a two-GPU request." >&2
    exit 1
fi
echo "PASS matching by model and memory, rejection of a two-GPU request"
gpu_job() {
    cluster submit "${request[@]}" --time-limit 90s --input "$check" --name "CUDA $1" --cmd '
        cat /proc/uptime >output/start
        ./input/gpu-check >output/uuid
        sleep 2
        cat /proc/uptime >output/end'
}
first=$(gpu_job 1)
second=$(gpu_job 2)
cpu=$(cluster submit --ram-gb 1 --time-limit 30s --name CPU --cmd '
    if compgen -G "/dev/nvidia*" >/dev/null; then
        echo "A CPU-only job can see an NVIDIA device" >&2
        exit 1
    fi')
if ! cluster wait --timeout 210s "$first" "$second" "$cpu"; then
    for job in "$first" "$second" "$cpu"; do
        cluster logs "$job" --stderr --tail 12 >&2 || true
    done
    exit 1
fi
for job in "$first" "$second"; do
    cluster collect "$job"
    [[ $(cat "$job/uuid") == "$uuid" ]] || { echo "Wrong GPU identity" >&2; exit 1; }
done
awk 'NR == 1 {end_time = $1} NR == 2 {exit ($1 < end_time)}' "$first/end" "$second/start" ||
    { echo "The two jobs shared the same GPU or ran out of order" >&2; exit 1; }
"$bin" worker stop --drain --wait
wait "$worker"
worker=
echo "PASS GPU 0 ran both CUDA calculations in order. The CPU job saw no NVIDIA devices."
