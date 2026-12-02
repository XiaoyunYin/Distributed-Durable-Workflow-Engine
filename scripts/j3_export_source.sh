#!/usr/bin/env bash
# Export the J3 exporter build inputs as they were at the locked build commit.
# usage: j3_export_source.sh BUILD_HEAD DEST
set -euo pipefail
build_head=$1
dest=$2
if [[ ! $build_head =~ ^[0-9a-f]{40}$ ]]; then
    echo "J3 exporter lock build_head is not a full commit id: $build_head" >&2
    exit 1
fi
if ! git cat-file -e "$build_head^{commit}"; then
    echo "J3 exporter build_head $build_head is not available; fetch full history" >&2
    exit 1
fi
mkdir -p "$dest"
git archive "$build_head" go.mod go.sum experiments/portfolio/observability/exporter/ | tar -x -C "$dest"
