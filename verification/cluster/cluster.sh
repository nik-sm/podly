# Sourced by ../check.sh in its disposable work directory.
# One job, two servers one after the other, and a worker's old copy of the job
# list. With three keys, a worker can join three times.
cluster() {
    run_tlc Cluster Spec "$4" "$5" "CONSTANTS Jobs = {1} Servers = {1,2} Workers = $2 Keys = $3 Copies = {1} Fault = \"$1\""
}
promises='INVARIANT Once Over Never Honest Agree Certain
PROPERTY Final'
# The Rust tests read the same numbers and must reach as many states.
count() {
    found=$(sed -n 's/^[0-9]* states generated, \([0-9]*\) distinct states found, 0 states left on queue\.$/\1/p' log)
    grep -Fxq "$1: $found states" states.txt || { echo "states.txt does not say $1: $found states" >&2; exit 1; }
}
cluster none '{1}' '{1,2}' "$promises" 0
count '1 worker, 2 keys'
workers=4
cluster none '{1,2}' '{1,2,3}' "$promises" 0
count '2 workers, 3 keys'
workers=1
# Each rule is needed, and so are both assumptions about disks.
for fault in adopt regrant sendFirst startFirst relaunch oldServer oldWorker; do
    cluster "$fault" '{1,2}' '{1,2}' 'INVARIANT Once' 12
done
cluster concludeEarly '{1,2}' '{1,2}' 'INVARIANT Over' 12
for fault in guess cancelFinal; do
    cluster "$fault" '{1,2}' '{1,2}' 'INVARIANT Never' 12
done
cluster overwrite '{1,2}' '{1,2}' 'PROPERTY Final' 13
for rare in NoSurvivor NoLateStart NoLostJob NoSurprise NoDoubt NoLostProof NoLateGrant; do
    cluster none '{1,2}' '{1,2}' "INVARIANT $rare" 12
done
cluster none '{1,2}' '{1,2,3}' 'INVARIANT NoSecondMove' 12
for volume in none right; do
    run_tlc Volume Spec 'INVARIANT CorrectVolume' 0 "CONSTANTS Expected = \"$volume\" Fault = \"none\""
done
for fault in stale reopen; do
    run_tlc Volume Spec 'INVARIANT CorrectVolume' 12 "CONSTANTS Expected = \"right\" Fault = \"$fault\""
done
