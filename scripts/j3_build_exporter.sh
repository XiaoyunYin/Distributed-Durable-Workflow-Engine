#!/usr/bin/env bash
set -euo pipefail
out=$1
mode=${2:-verify}
case "$mode" in
    verify|candidate) ;;
    *) echo "unknown exporter build mode: $mode" >&2; exit 2 ;;
esac
dir=experiments/portfolio/observability/exporter
tag=localhost:5001/j3-exporter:build
lock=experiments/portfolio/observability/exporter.lock.json
container=
registry=
src=
cleanup() {
    [[ -z $container ]] || docker rm -f "$container" >/dev/null || true
    [[ -z $registry ]] || docker rm -f "$registry" >/dev/null || true
    [[ -z $src || $src == . ]] || rm -rf "$src"
}
trap cleanup EXIT
mkdir -p "$out"
if [[ "$mode" == verify && -f "$lock" ]]; then
    # Verification must reproduce the locked binary, so build the sources the
    # lock names rather than whatever dependencies the current tree has.
    build_head=$(jq -er .build_head "$lock")
    src=$(mktemp -d)
    bash "$(dirname "${BASH_SOURCE[0]}")/j3_export_source.sh" "$build_head" "$src"
    echo "$build_head" > "$out/source.txt"
else
    src=.
    git rev-parse HEAD > "$out/source.txt"
fi
(cd "$src" && sha256sum "$dir"/Dockerfile "$dir"/Dockerfile.dockerignore "$dir"/main.go go.mod go.sum) > "$out/source.sha256"
docker build --provenance=false --platform=linux/amd64 -f "$src/$dir/Dockerfile" -t "$tag" "$src"
container=$(docker create "$tag")
docker cp "$container:/exporter" "$out/binary"
sha256sum "$out/binary" | cut -d' ' -f1 > "$out/binary.sha256"
rm "$out/binary"
if [[ "$mode" == verify && -f "$lock" ]]; then
    diff <(jq -er .binary_sha256 "$lock") "$out/binary.sha256"
    exit
fi
registry=j3-build-registry
docker run -d --name "$registry" -p 127.0.0.1:5001:5000 "$(jq -er .registry deploy/k8s/tools.lock.json)"
docker push "$tag"
docker inspect --format '{{index .RepoDigests 0}}' "$tag" > "$out/image.txt"
PYTHONPATH=scripts python3 - "$out" <<'PY'
import sys
from pathlib import Path

from j2_oci import retain

out = Path(sys.argv[1])
retain(out / "exporter", (out / "image.txt").read_text().strip())
PY
