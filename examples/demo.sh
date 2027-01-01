#!/usr/bin/env bash
# Preview the output of the cluster commands and the dashboard on one Linux machine:
#   cargo build --locked && bash examples/demo.sh
# A temporary server and three small workers run harmless jobs in containers.
# The script never touches another cluster. Press q to leave the dashboard.
# Set PODLY_BIN to use another binary, and DEMO_GPUS=auto to offer the GPUs.
set -euo pipefail
podly=$(realpath "${PODLY_BIN:-target/debug/podly}")
image=${PODLY_TEST_IMAGE:-localhost/podly-base}
[[ -x $podly ]] || { echo "Build podly first, or set PODLY_BIN." >&2; exit 1; }

root=$(mktemp -d /tmp/podly-demo.XXXXXXXX)
cd "$root"
unset PODLY_CLUSTER_DIR
export PODLY_CONFIG_DIR="$root/config" PODLY_STATE_DIR="$root/server"
# Installed Podly services belong to another cluster. Podman keeps its settings.
settings=${XDG_CONFIG_HOME:-$HOME/.config}/containers
export XDG_CONFIG_HOME="$root/xdg"
mkdir xdg
if [[ -e $settings ]]; then ln -s "$settings" xdg/containers; fi

server='' feeder='' workers=()
cleanup() {
    trap '' INT TERM HUP # Finish even if the window closes.
    echo "Stopping the demo..." || true
    if [[ -n $feeder ]]; then kill "$feeder" 2>/dev/null || true; fi
    local name stops=() left=0
    for name in "${workers[@]}"; do # This also cancels their jobs.
        PODLY_STATE_DIR="$root/$name" timeout 60 "$podly" worker stop --wait >>"$name.log" 2>&1 &
        stops+=("$!")
    done
    for stop in "${stops[@]}"; do wait "$stop" || left=1; done
    if [[ -n $server ]]; then kill "$server" 2>/dev/null || true; fi
    if ((left)); then
        echo "A worker did not stop. Check podman ps and the logs in $root." >&2
        exit 1
    fi
    wait
    cd / && rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
if ! podman image exists "$image"; then
    [[ -z ${PODLY_TEST_IMAGE:-} ]] || { echo "There is no image $image." >&2; exit 1; }
    echo "Building the base image. Only the first run needs this."
    "$podly" build
fi
until_ready() { # COMMAND...
    for _ in {1..300}; do if "$@"; then return; fi; sleep 0.1; done
    cat ./*.log >&2
    return 1
}

# In sessions of their own, so that Ctrl-C reaches only this script.
setsid "$podly" cluster init --listen 127.0.0.1:0 --image "$image" >server.log 2>&1 &
server=$!
until_ready eval '"$podly" cluster status >/dev/null 2>&1'
worker() { # NAME CPUS RAM_GB [OPTION...]
    local name=$1 cpus=$2 ram=$3
    shift 3
    if ((cpus > $(nproc))); then cpus=$(nproc); fi
    "$podly" cluster invite | PODLY_STATE_DIR="$root/$name" "$podly" cluster join --no-start --name "$name" >/dev/null
    PODLY_STATE_DIR="$root/$name" setsid "$podly" worker start --cpus "$cpus" --ram-gb "$ram" --image "$image" \
        --no-enforce-resource-limits "$@" >"$name.log" 2>&1 &
    workers+=("$name")
}
worker oak 6 8 --gpus "${DEMO_GPUS:-none}"
worker elm 2 4 --tag build
worker ash 2 4
until_ready eval '(($("$podly" cluster workers | grep -c " online ") == 3))'

submit() { "$podly" cluster submit --force --ram-gb 1 "$@" 2>/dev/null; }

# Load and memory that rise and fall, to give the charts something to show.
cat >train.sh <<'JOB'
#!/usr/bin/env bash
for epoch in $(seq 1000); do
    data=$(head -c $((epoch % 8 * 80000000)) /dev/zero | tr '\0' x)
    for batch in 1 2 3 4 5 6; do
        for ((i = 0; i < 150000 * (1 + epoch % 4); i++)); do :; done
        sleep 0.4
    done
    echo "epoch $epoch  loss 0.$((RANDOM % 900 + 100))  $((${#data} / 1000000)) MB"
done
JOB
cat >report.sh <<'JOB'
#!/usr/bin/env bash
echo "report $REPORT"
sleep $((RANDOM % 9 + 3))
mkdir -p output/plots/daily
for day in mon tue wed; do head -c $((RANDOM * 9)) /dev/zero >output/plots/daily/$day.png; done
head -c 1234567 /dev/zero >output/plots/overview.png
echo ok >output/summary.txt
JOB
chmod +x train.sh report.sh
echo '{"batch_size": 32}' >config.json

for seed in 7 8; do
    submit --name "train-seed-$seed" --worker oak --input config.json --env "SEED=$seed" --time-limit 1h ./train.sh >/dev/null
done
evaluate=$(submit --name evaluate --worker oak --cpus 2 --cmd 'for i in $(seq 1000); do echo "batch $i ok"; [ $((i % 10)) != 0 ] || echo "batch $i was slow" >&2; sleep 0.5; done')
submit --name prepare-data --worker elm --cmd 'for i in $(seq 1000); do echo "chunk $i"; sleep 1; done' >/dev/null
bad=$(submit --name bad-input --cmd 'echo "missing column: price" >&2; exit 7')
submit --name needs-bad-input --after "$bad/table.csv" --cmd 'wc -l input/table.csv' >/dev/null
late=$(submit --name too-slow --time-limit 1s --cmd 'sleep 60')
good=$(submit --name first-report --env REPORT=0 --require-output summary.txt ./report.sh)
submit --name needs-64-cpus --cpus 64 --cmd true >/dev/null
submit --name whole-machine --worker elm --exclusive --cmd true >/dev/null

bold='' plain=''
if [[ -t 1 ]]; then bold=$'\e[1m' plain=$'\e[0m'; fi
show() { # Print a command, its output and any exit code except 0.
    printf '\n%s$ podly %s%s\n' "$bold" "$*" "$plain"
    "$podly" "$@" 2>&1 || echo "(exit code $?)"
}
show cluster wait "$bad" "$late" --timeout 60s
show cluster collect "$good" report
show cluster workers
show cluster status
show cluster status "$bad"
show cluster status "$bad" --json
show cluster logs "$bad" --stderr
show cluster logs "$evaluate" --tail 3
show cluster submit --dry-run --tag build --cpus 2 --after "$good/summary.txt" --input config.json --cmd true
show cluster submit --cpus 64 --cmd true
show cluster submit --after "$bad" --ram-gb 1 --cmd true
show cluster collect "$bad" nothing
show cluster cancel no-such-job
show cluster cleanup --older-than 0s --images --dry-run
show cluster doctor

if [[ ! -t 0 || ! -t 1 ]]; then exit; fi
echo
read -rp "Press Enter for the dashboard. "
n=0
while sleep 6; do # Keep something happening.
    n=$((n + 1))
    submit --name "report-$n" --input config.json --env "REPORT=$n" --require-output summary.txt ./report.sh >/dev/null
done &
feeder=$!
"$podly" cluster dashboard
