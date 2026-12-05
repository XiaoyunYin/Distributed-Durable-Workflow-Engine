#!/usr/bin/env bash
set -euo pipefail
mode=$1
helper=$2
if [[ ! -f "$helper" || ! -x "$helper" ]]; then
  echo "replay.sh $mode: operand 2 must be the executable j8-release helper, got '$helper'" >&2
  exit 2
fi
case "$mode" in
  build)
    source=$3
    archive=$4
    test "$(git -C "$source" rev-parse HEAD)" = bd5664f660a4f23a1b239edc4bd484c6ea1c54d8
    test -z "$(git -C "$source" status --porcelain)"
    tmp=$(mktemp -d "${RUNNER_TEMP:-/tmp}/j8-replay-build.XXXXXX")
    trap 'rm -rf -- "$tmp"' EXIT
    (cd "$source"; export CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=go1.27.4
     go build -p 1 -buildvcs=false -trimpath -mod=readonly -o "$tmp/fault-checker" ./cmd/fault-checker)
    "$helper" replay-build -root "$source" -in "$tmp/fault-checker" -out "$archive"
    ;;
  verify)
    archive=$(realpath "$3")
    out=$(realpath "$4")
    tmp=$(mktemp -d "${RUNNER_TEMP:-/tmp}/j8-offline.XXXXXX")
    trap 'rm -rf -- "$tmp"' EXIT
    "$helper" replay-extract -in "$archive" -out "$tmp/bundle"
    cd "$tmp/bundle"
    sudo unshare --net -- /usr/sbin/runuser -u "$(id -un)" -- env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      bash -euo pipefail -c '
        test "$(ip -j link show | jq -r ".[].ifname")" = lo
        test -z "$(ip route show)" && test -z "$(ip -6 route show)"
        sha256sum --check --status SHA256SUMS
        ip -j link show > "$1/network.json"
        ./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01.json > "$1/replay-positive.json"
        set +e
        ./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01-missing-submission.json > "$1/replay-negative.json"
        negative_status=$?
        set -e
        test "$negative_status" -eq 1
      ' bash "$out"
    "$helper" replay-verdict -in "$out/replay-positive.json" -other "$out/replay-negative.json"
    ;;
  *) echo "expected build or verify" >&2; exit 2 ;;
esac
