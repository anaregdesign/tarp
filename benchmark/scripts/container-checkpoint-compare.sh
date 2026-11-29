#!/usr/bin/env bash
# Run paired revision/foreground controls with one Go image and one Linux volume.
set -euo pipefail

out=${1:?usage: container-checkpoint-compare.sh RESULTS_DIRECTORY PROFILE INDEX UPDATES}
profile=${2:?missing checkpoint comparison profile}
index=${3:?missing checkpoint comparison index}
updates=${4:?missing checkpoint comparison update pattern}
case "$profile/$index/$updates" in
    pilot/btree/first|pressure/btree/first|pressure/btree/spread|pressure/memory/first|pressure/memory/spread) ;;
    *) echo "unknown checkpoint comparison case: $profile/$index/$updates" >&2; exit 2 ;;
esac
root=$(git rev-parse --show-toplevel)
base=483b40ed3a1847ae29c6adfcea2b6093259e2776
candidate=$(git -C "$root" rev-parse HEAD)
mkdir -p "$out"
out=$(cd "$out" && pwd -P)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
for revision in base candidate; do
    mkdir "$scratch/$revision"
    git -C "$root" archive "${!revision}" | tar -x -C "$scratch/$revision"
done
# Compile exactly the same driver against the two engine revisions.
driver=benchmark/compact_compare_linux_test.go
cp "$scratch/candidate/$driver" "$scratch/base/$driver"

curl -fsSL --retry 2 'https://go.dev/dl/?mode=json' -o "$out/go-releases.json"
version=$(python3 -c 'import json,sys
print(max((v["version"] for v in json.load(open(sys.argv[1])) if v["stable"]), key=lambda v: tuple(map(int, v[2:].split(".")))))' "$out/go-releases.json")
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
docker pull --platform "$platform" "golang:${version#go}-bookworm" > "$out/image-pull.log"
digest=$(awk '/^Digest: sha256:/ {print $2}' "$out/image-pull.log")
[[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]
image=docker.io/library/golang@$digest
cpus=$(python3 -c 'import os
available = sorted(os.sched_getaffinity(0))
if len(available) < 2:
    raise SystemExit("two runner CPUs required")
print(",".join(map(str, available[:2])))')

docker run --rm --pull=never --platform "$platform" --cpus 2 --cpuset-cpus "$cpus" --memory 512m --memory-swap 512m --cgroupns private --network none \
    --volume "$scratch/base:/base:ro" --volume "$scratch/candidate:/candidate:ro" --volume "$out:/out" \
    --mount type=volume,dst=/data --workdir /data \
    -e CGO_ENABLED=0 -e GOTOOLCHAIN=local -e GOWORK=off -e GOPROXY=off -e GOMAXPROCS=2 -e GOMEMLIMIT=320MiB \
    -e "CHECKPOINT_BASE=$base" -e "CHECKPOINT_CANDIDATE=$candidate" -e "CHECKPOINT_PROFILE=$profile" \
    -e "TARP_CHECKPOINT_INDEX=$index" -e "TARP_CHECKPOINT_UPDATES=$updates" \
    -e "CHECKPOINT_IMAGE=$image" -e "CHECKPOINT_GO=$version" \
    "$image" bash /candidate/benchmark/scripts/checkpoint-compare-guest.sh 2>&1 | tee "$out/test.log"

python3 "$scratch/candidate/benchmark/scripts/checkpoint-compare-results.py" "$out" "$profile" "$index" "$updates" "$base" "$candidate" | tee "$out/summary.txt"
