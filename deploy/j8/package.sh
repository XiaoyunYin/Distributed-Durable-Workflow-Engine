#!/usr/bin/env bash
set -euo pipefail
evidence=$(realpath "$1")
helper=$(realpath "$2")
out=$(realpath "$3")
tmp=$(mktemp -d "${RUNNER_TEMP:-/tmp}/j8-package.XXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/deploy/k8s" "$tmp/cmd/runtime" "$tmp/migrations/j12"
cp deploy/j8/compose.yaml deploy/j8/quickstart.sh "$tmp"
cp deploy/runtime-switches.json "$tmp/deploy"
cp deploy/k8s/tools.lock.json "$tmp/deploy/k8s"
cp cmd/runtime/{relay_mode,lifecycle}.go "$tmp/cmd/runtime"
cp migrations/*.up.sql "$tmp/migrations"
cp migrations/j12/000026_j12_workflow_requesters.up.sql "$tmp/migrations/j12"
cp "$evidence/build.json" "$tmp"
cp "$helper" "$tmp/bin/j8-release"
CGO_ENABLED=0 go build -p 1 -buildvcs=false -mod=readonly -trimpath -o "$tmp/bin/dur049-checker" ./cmd/dur049-checker
"$helper" profile -root "$tmp" -relay > "$tmp/migrations.sha256.json"
cmp "$tmp/migrations.sha256.json" "$evidence/migrations.sha256.json"
chmod 0755 "$tmp/bin/"* "$tmp/quickstart.sh"
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -cf - -C "$tmp" . |
  gzip -n > "$out/j8-release-linux-amd64.tar.gz"
