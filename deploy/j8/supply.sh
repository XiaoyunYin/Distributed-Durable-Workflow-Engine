#!/usr/bin/env bash
set -euo pipefail

# All input and output paths are job-owned. The caller checks out the exact SHA.
mode=$1
evidence=$(realpath "$2")
helper=$3
[[ "$mode" == build || "$mode" == rescan ]]
: "${GITHUB_REPOSITORY:?}" "${GITHUB_SHA:?}" "${GITHUB_WORKFLOW_SHA:?}" "${GITHUB_RUN_ID:?}" "${GITHUB_RUN_ATTEMPT:?}"
# require REASON JQ-ARGS...: a false or failed jq -e check stops with REASON.
require() {
  local reason=$1
  shift
  if ! jq -e "$@" >/dev/null; then
    printf 'J8 supply check failed: %s\n' "$reason" >&2
    exit 1
  fi
}
lock=deploy/j8/tools.lock.json
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/j8-supply.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/tools"
for tool in syft grype; do
  url=$(jq -er --arg tool "$tool" '.[$tool].url' "$lock")
  sha=$(jq -er --arg tool "$tool" '.[$tool].sha256' "$lock")
  version=$(jq -er --arg tool "$tool" '.[$tool].version' "$lock")
  curl --proto '=https' -fsSL "$url" -o "$work/$tool.tgz"
  printf '%s  %s\n' "$sha" "$work/$tool.tgz" | sha256sum --check --status
  tar -xzf "$work/$tool.tgz" -C "$work/tools" "$tool"
  "$work/tools/$tool" version -o json > "$work/$tool.version.json"
  require "$tool reports a version other than the locked $version" --arg version "$version" '.version == $version' "$work/$tool.version.json"
done
export PATH="$work/tools:$PATH"
export GRYPE_DB_CACHE_DIR="$work/db" GRYPE_DB_AUTO_UPDATE=false GRYPE_DB_VALIDATE_AGE=true
export GRYPE_DB_MAX_ALLOWED_BUILT_AGE=72h GRYPE_CHECK_FOR_APP_UPDATE=false SYFT_CHECK_FOR_APP_UPDATE=false
# Explicit config blocks runner home-directory filters and vulnerability ignores.
printf '{}\n' > "$work/empty.json"
source_url=https://grype.anchore.io/databases
if [[ "$mode" == build ]]; then
  sha256sum deploy/local/Dockerfile.{runtime,worker} go.mod go.sum requirements-worker.txt \
    deploy/j8/{tools.lock,dispositions}.json deploy/k8s/tools.lock.json | jq -Rn \
    '[inputs|split("  ")|{file:.[1],sha256:.[0]}]' > "$evidence/build-inputs.json"
  curl --proto '=https' -fsSL "$source_url/v6/latest.json" -o "$evidence/grype-latest.json"
  require "Grype database index is not an active schema-6 database" \
    '.status=="active" and (.path|test("^vulnerability-db_v6[.][0-9.]+_[A-Za-z0-9:._-]+[.]tar[.]zst$"))
     and (.checksum|test("^sha256:[a-f0-9]{64}$")) and (.schemaVersion|tostring|test("^v?6[.]")) and (.built|type=="string")' \
    "$evidence/grype-latest.json"
  db_path=$(jq -er .path "$evidence/grype-latest.json")
  curl --proto '=https' -fsSL "$source_url/v6/$db_path" -o "$evidence/grype-db.tar.zst"
  jq --arg source "$source_url" '{Built:.built,Schema:(.schemaVersion|tostring|ltrimstr("v")),Checksum:(.checksum|sub("^sha256:";"")),Source:$source}' \
    "$evidence/grype-latest.json" > "$evidence/database.json"
fi
"$helper" database -in "$evidence/database.json"
db_hash=$(jq -er .Checksum "$evidence/database.json")
printf '%s  %s\n' "$db_hash" "$evidence/grype-db.tar.zst" | sha256sum --check --status
grype -c "$work/empty.json" db import "$evidence/grype-db.tar.zst"
grype -c "$work/empty.json" db status -o json > "$work/status.json"
require "imported Grype database is invalid or differs from database.json" --slurpfile expected "$evidence/database.json" \
  '.valid==true and .built==$expected[0].Built and (.schemaVersion|ltrimstr("v"))==$expected[0].Schema' \
  "$work/status.json"
# The worker SBOM must list every hash-locked requirement at its pinned version.
pins=$(sed -nE 's/^([A-Za-z0-9][A-Za-z0-9._-]*)==([^ \\;]+).*$/\1 \2/p' requirements-worker.txt |
  jq -Rnc '[inputs|split(" ")|{name:(.[0]|ascii_downcase|gsub("[-_.]+";"-")),version:.[1]}]')

owner=${GITHUB_REPOSITORY%%/*}
owner=${owner,,}
out="$evidence"
if [[ "$mode" == rescan ]]; then
  out=${4:?readback evidence directory}
  mkdir -p "$out"
  export DOCKER_CONFIG="$work/anonymous"
  mkdir "$DOCKER_CONFIG"
fi
if [[ "$mode" == build ]]; then
  # The docker driver cannot export OCI archives. Fail before building otherwise.
  driver=$(docker buildx inspect | awk '$1 == "Driver:" && !seen { print $2; seen = 1 }')
  if [[ "$driver" != docker-container ]]; then
    echo "J8 OCI export requires a docker-container buildx builder, found '${driver:-none}'" >&2
    exit 1
  fi
fi
blocked=0
blocked_roles=()
for role in runtime worker; do
  image="ghcr.io/$owner/distributed-durable-workflow-engine-$role"
  if [[ "$mode" == build ]]; then
    target=()
    if [[ "$role" == runtime ]]; then target=(--target runtime); fi
    mkdir "$work/$role"
    # Export tracked bytes only. Campaign targets are never selected.
    git archive "$GITHUB_SHA" | tar -xf - -C "$work/$role"
    docker buildx build --platform linux/amd64 --provenance=false --sbom=false \
      --label "org.opencontainers.image.revision=$GITHUB_SHA" "${target[@]}" \
      -f "$work/$role/deploy/local/Dockerfile.$role" \
      --output "type=oci,dest=$evidence/$role.tar,compression=gzip" "$work/$role"
    "$helper" image -in "$evidence/$role.tar" -role "$role" -source "$GITHUB_SHA" -repo "$GITHUB_REPOSITORY" \
      > "$evidence/$role.image.json"
    subject="oci-archive:$evidence/$role.tar"
  else
    expected=$(jq -er .Digest "$evidence/$role.image.json")
    skopeo inspect --no-creds --raw "docker://$image@$expected" > "$out/$role.oci.json"
    test "sha256:$(sha256sum "$out/$role.oci.json" | cut -d' ' -f1)" = "$expected"
    subject="registry:$image@$expected"
  fi
  digest=$(jq -er .Digest "$evidence/$role.image.json")
  syft -c "$work/empty.json" scan "$subject" -o "syft-json=$out/$role.syft.json" -o "spdx-json=$out/$role.spdx.json"
  reasons=$(jq -r --arg role "$role" --argjson pins "$pins" -f deploy/j8/sbom-check.jq "$out/$role.syft.json")
  if [[ -n "$reasons" ]]; then
    printf 'J8 %s SBOM check failed: %s\n' "$role" "$reasons" >&2
    exit 1
  fi
  require "$role SPDX document lacks an SPDX version" '.spdxVersion|startswith("SPDX-")' "$out/$role.spdx.json"
  grype -c "$work/empty.json" "sbom:$out/$role.syft.json" -o json > "$out/$role.grype.json"
  if ! "$helper" scan-policy -root "$evidence/database.json" -in "$out/$role.grype.json" \
      -other deploy/j8/dispositions.json -digest "$digest" > "$out/$role.policy.json"; then
    blocked=1
    blocked_roles+=("$role")
  fi
  if [[ "$mode" == rescan ]]; then
    # Catalog source paths differ. Require the same package inventory and
    # vulnerabilities from the digest-verified remote image and same DB.
    for dir in "$evidence" "$out"; do
      jq -Sc '[.artifacts[]|[.type,.purl,.name,.version]]|sort' "$dir/$role.syft.json" > "$dir/$role.packages.compare"
      jq -Sc '[(.matches // [])[]|[.vulnerability.id,.vulnerability.namespace,.vulnerability.severity,
        .vulnerability.fix.state,.vulnerability.fix.versions,.artifact.purl,.artifact.name,.artifact.version]]|sort' \
        "$dir/$role.grype.json" > "$dir/$role.findings.compare"
    done
    cmp "$evidence/$role.packages.compare" "$out/$role.packages.compare"
    cmp "$evidence/$role.findings.compare" "$out/$role.findings.compare"
  fi
done
if [[ "$mode" == build ]]; then
  for f in "$evidence"/*.spdx.json "$evidence"/*.syft.json "$evidence"/*.grype.json "$evidence"/*.policy.json "$evidence/build-inputs.json"; do
    printf '%s\t%s\n' "${f##*/}" "$(sha256sum "$f" | cut -d' ' -f1)"
  done | jq -Rn '[inputs|split("\t")|{key:.[0],value:.[1]}]|from_entries' > "$work/files.json"
  jq -n --arg repo "$GITHUB_REPOSITORY" --arg candidate "$GITHUB_SHA" --arg workflow "$GITHUB_WORKFLOW_SHA" \
    --arg tag "${J8_TAG:-}" --arg run "$GITHUB_RUN_ID" --arg attempt "$GITHUB_RUN_ATTEMPT" \
    --slurpfile runtime "$evidence/runtime.image.json" --slurpfile worker "$evidence/worker.image.json" \
    --slurpfile db "$evidence/database.json" --slurpfile files "$work/files.json" --argjson blocked "$blocked" \
    '{Repository:$repo,CandidateSHA:$candidate,WorkflowSHA:$workflow,Tag:$tag,Run:$run,Attempt:$attempt,
      Images:{runtime:$runtime[0],worker:$worker[0]}, DB:$db[0],Files:$files[0],DispositionsPass:($blocked==0)}' \
    > "$evidence/build.json"
fi
if [[ "$blocked" -ne 0 ]]; then
  # The scan-policy helper prints its own error when it cannot decide.
  for role in "${blocked_roles[@]}"; do
    printf 'J8 %s scan policy blocked\n' "$role" >&2
    jq -r '(.blocking // [])[:10][] | "  " + .' "$out/$role.policy.json" >&2 || true
  done
  exit 1
fi
