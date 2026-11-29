#!/usr/bin/env bash
# Run paired revision/foreground controls with one Go image and one Linux volume.
set -euo pipefail

out=${1:?usage: container-checkpoint-compare.sh RESULTS_DIRECTORY PROFILE}
profile=${2:?missing checkpoint comparison profile}
case "$profile" in
    pilot|pressure|overlap) ;;
    *) echo "unknown checkpoint comparison profile: $profile" >&2; exit 2 ;;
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
if [[ $profile != overlap ]]; then
    cp "$scratch/candidate/$driver" "$scratch/base/$driver"
fi

curl -fsSL --retry 2 'https://go.dev/dl/?mode=json' -o "$out/go-releases.json"
version=$(python3 -c 'import json,sys
print(max((v["version"] for v in json.load(open(sys.argv[1])) if v["stable"]), key=lambda v: tuple(map(int, v[2:].split(".")))))' "$out/go-releases.json")
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
digest=${CHECKPOINT_COMPARE_IMAGE_DIGEST:-}
if [[ -z $digest ]]; then
    docker pull --platform "$platform" "golang:${version#go}-bookworm" > "$out/image-pull.log"
    digest=$(awk '/^Digest: sha256:/ {print $2}' "$out/image-pull.log")
fi
[[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]
image=docker.io/library/golang@$digest
if [[ -n ${CHECKPOINT_COMPARE_IMAGE_DIGEST:-} ]]; then
    docker pull --platform "$platform" "$image" > "$out/image-pull.log"
fi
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
    -e "CHECKPOINT_IMAGE=$image" -e "CHECKPOINT_GO=$version" \
    "$image" bash /candidate/benchmark/scripts/checkpoint-compare-guest.sh 2>&1 | tee "$out/test.log"

python3 "$scratch/candidate/benchmark/scripts/checkpoint-compare-results.py" "$out" "$profile" "$base" "$candidate" | tee "$out/summary.txt"
