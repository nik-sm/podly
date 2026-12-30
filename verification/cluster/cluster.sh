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
for fault in retarget adopt regrant sendFirst startFirst relaunch oldServer oldWorker; do
    cluster "$fault" '{1,2}' '{1,2}' 'INVARIANT Once' 12
done
cluster unreadable '{1,2}' '{1,2}' 'INVARIANT Over' 12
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
run_tlc Volume Spec 'INVARIANT CorrectVolume' 12 'CONSTANTS Expected = "none" Fault = "upgrade"'
for fault in stale reopen adopt; do
    run_tlc Volume Spec 'INVARIANT CorrectVolume' 12 "CONSTANTS Expected = \"right\" Fault = \"$fault\""
done
run_tlc SharedOutput Spec 'INVARIANT Correct' 0 'CONSTANT Fault = "none"'
for fault in race forget skip ignoreError wrongVolume; do
    run_tlc SharedOutput Spec 'INVARIANT Correct' 12 "CONSTANT Fault = \"$fault\""
done
depends() {
    run_tlc Depends "$4" "$5" "$6" "CONSTANTS Count = $1 Solo = $2 Fault = \"$3\""
}
depends 4 '{}' none Spec 'INVARIANT Safety AllBranches
PROPERTY Steady Kept Stuck' 0
depends 3 '{}' oneProducer Spec 'INVARIANT AllBranches' 12
depends 4 '{2}' none Fair 'PROPERTY Scheduled Returns' 0
depends 3 '{1,3}' none Fair 'PROPERTY Scheduled Returns' 0
for fault in early ended again; do
    depends 3 '{}' "$fault" Spec 'INVARIANT Upstream' 12
done
depends 3 '{}' running Spec 'INVARIANT Single' 12
depends 3 '{}' scoped Spec 'INVARIANT SameProject' 0
depends 3 '{}' project Spec 'INVARIANT SameProject' 12
depends 3 '{}' loop Spec 'INVARIANT NoLoop' 12
depends 3 '{}' place Spec 'PROPERTY Kept' 13
depends 3 '{2}' reserve Fair 'PROPERTY Scheduled' 13
for fault in loop shallow; do
    depends 3 '{}' "$fault" Fair 'PROPERTY Returns' 13
done
for rare in NoRecovery NoFix NoDistantBlock; do
    depends 3 '{}' none Spec "INVARIANT $rare" 12
done

run_tlc Placement Spec 'INVARIANT Capacity Distinct Protected' 0 'CONSTANT Fault = "none"'
run_tlc Placement Spec 'INVARIANT Capacity' 12 'CONSTANT Fault = "forget"'
run_tlc Placement Spec 'INVARIANT Distinct' 12 'CONSTANT Fault = "gpu"'
run_tlc Placement Spec 'INVARIANT Protected' 12 'CONSTANT Fault = "bypass"'
run_tlc Drain Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in late cancel early undelivered unconfirmed restart invalid stale unlocked localOnly; do
    run_tlc Drain Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Workspace Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in overlap reuse failed forgetRecovered partial rejoin journal membership mount removed; do
    run_tlc Workspace Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Affinity Spec 'INVARIANT Safe
PROPERTY Progress' 0 'CONSTANT Fault = "none"'
for fault in skip age; do
    run_tlc Affinity Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Recovery Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in copy partial wait origin hidden ahead; do
    run_tlc Recovery Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Replay Spec 'INVARIANT Timely' 0 'CONSTANT Fault = "none"'
for fault in historyFirst liveFirst; do
    run_tlc Replay Spec 'INVARIANT Timely' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Retire Spec 'INVARIANT Safe CanDrain' 0 'CONSTANT Fault = "none"'
run_tlc Retire Spec 'INVARIANT CanDrain' 12 'CONSTANT Fault = "hold"'
for fault in inPlace unsynced startup; do
    run_tlc Retire Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Membership Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in keep ignore bare wait rejoin name retarget late; do
    run_tlc Membership Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Rejoin Spec 'PROPERTY OnlyOffline' 0 'CONSTANT Fault = "none"'
run_tlc Rejoin Spec 'PROPERTY OnlyOffline' 13 'CONSTANT Fault = "online"'
run_tlc Rejoin Spec 'PROPERTY OnlyOffline' 13 'CONSTANT Fault = "restart"'
run_tlc Rejoin Fair 'INVARIANT Safe
PROPERTY Settles' 0 'CONSTANT Fault = "none"'
for fault in omit stale forget launch; do
    run_tlc Rejoin Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Rejoin Fair 'PROPERTY Settles' 13 'CONSTANT Fault = "ignore"'

run_tlc Batch Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in early error; do
    run_tlc Batch Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Producers Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in forget project lost traverse cycle canceled; do
    run_tlc Producers Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Delivery Spec 'INVARIANT Safe' 0 'CONSTANT Fault = "none"'
for fault in unsynced dedup required log root empty early retry redeliver append prefix deleted; do
    run_tlc Delivery Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
run_tlc Reclaim Spec 'INVARIANT Safe
PROPERTY NoDuplicate' 0 'CONSTANT Fault = "none"'
run_tlc Reclaim Spec 'PROPERTY NoDuplicate' 13 'CONSTANT Fault = "duplicate"'
for fault in forget manifest shared image name used submit logs race; do
    run_tlc Reclaim Spec 'INVARIANT Safe' 12 "CONSTANT Fault = \"$fault\""
done
