#!/usr/bin/env bash
# The only timed loop is the interleaved pair of revision binaries below.
set -euo pipefail

export TMPDIR=/data/tmp GOCACHE=/data/go-cache TARP_CHECKPOINT_SEED=/data/seed
mkdir -p "$TMPDIR" "$GOCACHE"
test "$(go env GOVERSION)" = "$CHECKPOINT_GO"
test "$(cat /sys/fs/cgroup/memory.max)" = 536870912
test "$(cat /sys/fs/cgroup/memory.swap.max)" = 0
cp /sys/fs/cgroup/memory.events /out/memory-events-before.txt
{
    echo "base=$CHECKPOINT_BASE candidate=$CHECKPOINT_CANDIDATE image=$CHECKPOINT_IMAGE profile=$CHECKPOINT_PROFILE"
    echo "GOMAXPROCS=$GOMAXPROCS GOMEMLIMIT=$GOMEMLIMIT"
    go version
    uname -smr
    findmnt -T /data
    df -B1 /data
    for field in cpu.max cpuset.cpus.effective memory.max memory.swap.max; do
        echo "$field=$(cat "/sys/fs/cgroup/$field")"
    done
    if [[ $CHECKPOINT_PROFILE == overlap ]]; then
        sha256sum /candidate/benchmark/{compact_compare,compact_overlap}_linux_test.go
    else
        sha256sum /base/benchmark/compact_compare_linux_test.go /candidate/benchmark/compact_compare_linux_test.go
    fi
} | tee /out/environment.txt

rounds=3
indexes=(btree memory)
updates=(first spread)
arms=(foreground source ordered)
revisions=(base candidate)
seed_revision=base
export TARP_CHECKPOINT_MIB=768
if [[ $CHECKPOINT_PROFILE == pilot ]]; then
    rounds=1
    indexes=(btree)
    updates=(first)
    export TARP_CHECKPOINT_MIB=320
elif [[ $CHECKPOINT_PROFILE == overlap ]]; then
    rounds=1
    indexes=(btree)
    arms=(source)
    revisions=(candidate)
    seed_revision=candidate
    export TARP_CHECKPOINT_TRACE_OVERLAP=1
fi
for revision in "${revisions[@]}"; do
    cd "/$revision"
    go test -c -p 1 -buildvcs=false -o "/data/$revision.test" ./benchmark
done
cd /data
TARP_CHECKPOINT_STEP=seed "./$seed_revision.test" -test.v -test.count=1 -test.timeout=5m -test.run '^TestCheckpointComparison$'
find "$TARP_CHECKPOINT_SEED" -maxdepth 1 -type f -print0 | sort -z | xargs -0 sha256sum > /out/seed-sha256.txt
export TARP_CHECKPOINT_STEP=measure
export TARP_CHECKPOINT_ROUND TARP_CHECKPOINT_INDEX TARP_CHECKPOINT_UPDATES TARP_CHECKPOINT_ARM TARP_CHECKPOINT_REVISION
for ((round=0; round<rounds; round++)); do
    TARP_CHECKPOINT_ROUND=$((round + 1))
    for TARP_CHECKPOINT_INDEX in "${indexes[@]}"; do
        for TARP_CHECKPOINT_UPDATES in "${updates[@]}"; do
            for ((position=0; position<${#arms[@]}; position++)); do
                TARP_CHECKPOINT_ARM=${arms[$(((position + round) % ${#arms[@]}))]}
                for ((side=0; side<${#revisions[@]}; side++)); do
                    revision=${revisions[$(((side + round + position) % ${#revisions[@]}))]}
                    TARP_CHECKPOINT_REVISION=$CHECKPOINT_BASE
                    if [[ $revision == candidate ]]; then
                        TARP_CHECKPOINT_REVISION=$CHECKPOINT_CANDIDATE
                    fi
                    "./$revision.test" -test.v -test.count=1 -test.timeout=3m -test.run '^TestCheckpointComparison$'
                done
            done
        done
    done
done
cp /sys/fs/cgroup/memory.events /out/memory-events-after.txt
for event in oom oom_kill; do
    test "$(awk -v key="$event" '$1 == key {print $2}' /out/memory-events-before.txt)" = \
         "$(awk -v key="$event" '$1 == key {print $2}' /out/memory-events-after.txt)"
done
