#!/usr/bin/env bash
set -euo pipefail

helper=$1
dir=$2
die() { echo "J8 readback: $*" >&2; exit 1; }

: "${GH_TOKEN:?}" "${GITHUB_REPOSITORY:?}"
[[ "$GITHUB_EVENT_NAME" == workflow_dispatch && "$GITHUB_REF" == refs/heads/main && "$GITHUB_REF_PROTECTED" == true ]] ||
  die 'requires a dispatch from protected main'
[[ "$J8_CANDIDATE_SHA" =~ ^[a-f0-9]{40}$ ]] || die 'candidate_sha must be a full commit SHA'
[[ "$J8_TAG" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || die 'invalid release tag'

mkdir "$dir"
work=$(mktemp -d "$RUNNER_TEMP/j8-readback.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
api="https://api.github.com/repos/$GITHUB_REPOSITORY"

get() {
  local url=$1 output=$2 status curl_status=0
  shift 2
  : > "$work/headers"
  : > "$output"
  status=$(curl --disable --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --max-time 120 --dump-header "$work/headers" --output "$output" --write-out '%{http_code}' "$@" -- "$url") || curl_status=$?
  if [[ ! "$status" =~ ^2[0-9]{2}$ ]]; then
    printf 'J8 readback: GET %s returned HTTP %s\n' "$url" "${status:-000}" >&2
    grep -Ei '^(x-ratelimit-[^:]+|retry-after):' "$work/headers" | sed 's/^/| /' >&2 || true
    sed 's/^/| /' "$output" >&2
    return 1
  fi
  return "$curl_status"
}

api_get() {
  get "$api/$1" "$2" -H 'Accept: application/vnd.github+json' -H "Authorization: Bearer $GH_TOKEN"
}

fetch_artifact() {
  local name=$1 artifact_id digest
  api_get "actions/runs/$run/artifacts?name=$name" "$work/artifact.json"
  artifact_id=$(jq -er --arg name "$name" --arg run "$run" --arg sha "$J8_CANDIDATE_SHA" '
    .artifacts | select(length==1) | .[0] |
    select(.name==$name and .expired==false and (.workflow_run.id|tostring)==$run and
      .workflow_run.head_sha==$sha and .workflow_run.head_branch=="main") |
    .id | tostring | select(test("\\A[1-9][0-9]{0,17}\\z"))' "$work/artifact.json") ||
    die "artifact $name is missing, expired or mismatched in run $run"
  digest=$(jq -er '.artifacts[0].digest | select(test("\\Asha256:[a-f0-9]{64}\\z")) | split(":")[1]' "$work/artifact.json") ||
    die "artifact $name has no SHA-256 digest"
  api_get "actions/artifacts/$artifact_id/zip" "$work/artifact.zip"
  printf '%s  %s\n' "$digest" "$work/artifact.zip" | sha256sum --check --status || die "artifact $name SHA-256 mismatch"
}

case "$J8_MODE" in
  release)
    [[ "$J8_CANDIDATE_SHA" == "$GITHUB_SHA" && "$(git rev-parse HEAD)" == "$GITHUB_SHA" ]] ||
      die 'release candidate does not match the dispatch commit'
    run=$GITHUB_RUN_ID
    attempt=$GITHUB_RUN_ATTEMPT
    ;;
  readback)
    run=${J8_RELEASE_RUN_ID:-}
    [[ "$run" =~ ^[1-9][0-9]{0,17}$ ]] || die 'readback requires a numeric release_run_id'
    api_get "actions/runs/$run" "$work/run.json"
    attempt=$(jq -er --arg run "$run" --arg sha "$J8_CANDIDATE_SHA" '
      select((.id|tostring)==$run and .path==".github/workflows/j8.yml" and .event=="workflow_dispatch" and
        .head_branch=="main" and .head_sha==$sha and .status=="completed") |
      .run_attempt | tostring | select(test("\\A[1-9][0-9]{0,17}\\z"))' "$work/run.json") ||
      die 'release_run_id does not identify a completed J8 main dispatch for candidate_sha'
    # A later rerun can fail after an earlier attempt published the immutable release.
    while ((attempt > 0)); do
      api_get "actions/runs/$run/attempts/$attempt/jobs?per_page=100" "$work/jobs.json"
      if jq -e 'any(.jobs[]; .name=="release_publish" and .conclusion=="success")' "$work/jobs.json" >/dev/null; then
        break
      fi
      attempt=$((attempt - 1))
    done
    ((attempt > 0)) || die "run $run has no successful release_publish job"
    ;;
  *) die 'expected release or readback mode' ;;
esac

fetch_artifact "j8-draft-$attempt"
unzip -p "$work/artifact.zip" draft.json > "$work/draft.json"
jq -e -s --arg repo "$GITHUB_REPOSITORY" --arg sha "$J8_CANDIDATE_SHA" --arg tag "$J8_TAG" \
  --arg run "$run" --arg attempt "$attempt" '
  select(length==1) | .[0] |
  select(.Repository==$repo and .CandidateSHA==$sha and .Tag==$tag and .Run==$run and .Attempt==$attempt and
    (.WorkflowSHA|test("\\A[a-f0-9]{40}\\z")) and .Unpublished==true and
    (.ID|test("\\A[1-9][0-9]{0,17}\\z")) and (.TagObject|test("\\A[a-f0-9]{40}\\z")))
  ' "$work/draft.json" > "$dir/draft.json" || die 'draft receipt does not match the release candidate, tag and run'
jq '{Repository,CandidateSHA,WorkflowSHA,Tag,Run,Attempt}' "$dir/draft.json" > "$work/binding.json"
draft_id=$(jq -er .ID "$dir/draft.json")
tag_object=$(jq -er .TagObject "$dir/draft.json")

if [[ "$J8_MODE" == release ]]; then
  [[ "$(jq -er .WorkflowSHA "$work/binding.json")" == "$GITHUB_WORKFLOW_SHA" ]] || die 'draft workflow SHA mismatch'
  fetch_artifact "j8-readback-manifest-$attempt"
  manifest_entry=j8-readback-assets.json
else
  fetch_artifact "j8-release-stage-$attempt"
  manifest_entry=assets.json
  # Read the retained receipts only. All release attachments come from the public URLs below.
  unzip -p "$work/artifact.zip" evaluation.json > "$work/evaluation.json"
  unzip -p "$work/artifact.zip" tag.json > "$work/tag.json"
  jq -e -s --slurpfile binding "$work/binding.json" --arg object "$tag_object" --arg candidate "$J8_CANDIDATE_SHA" '
    length==1 and (.[0] | .Type=="tag" and .Object==$object and .Target==$candidate and
      {Repository,CandidateSHA,WorkflowSHA,Tag,Run,Attempt}==$binding[0])
    ' "$work/tag.json" >/dev/null || die 'staged tag receipt does not match the draft or candidate'
  jq -e -s --slurpfile binding "$work/binding.json" '
    length==1 and (.[0] | .Release==$binding[0] and (.GrantSHA256|test("\\A[a-f0-9]{64}\\z")))
    ' "$work/evaluation.json" >/dev/null || die 'evaluation receipt has a mismatched release binding or invalid grant SHA-256'
fi

if ! unzip -p "$work/artifact.zip" "$manifest_entry" > "$work/assets.json" ||
   ! jq -e -s '
    select(length==1) | .[0] | select(type=="array" and length>0) |
    select(all(.[]; (.Name|test("\\A[a-z0-9][a-z0-9._-]+\\z")) and (.SHA256|test("\\A[a-f0-9]{64}\\z")))) |
    select((map(.Name)|unique|length)==length) | map({Name,SHA256})
  ' "$work/assets.json" > "$dir/assets.json"; then
  die 'asset manifest is missing, empty or invalid'
fi

git ls-remote origin "refs/tags/$J8_TAG" "refs/tags/$J8_TAG^{}" > "$work/remote-tag"
remote_object=$(awk -v ref="refs/tags/$J8_TAG" '$2==ref {print $1}' "$work/remote-tag")
remote_target=$(awk -v ref="refs/tags/$J8_TAG^{}" '$2==ref {print $1}' "$work/remote-tag")
[[ "$remote_target" == "$J8_CANDIDATE_SHA" ]] || die 'public tag does not peel to candidate_sha'
[[ "$remote_object" == "$tag_object" ]] || die 'public tag object does not match the draft receipt'
jq -n --arg object "$remote_object" --arg target "$remote_target" '{Object:$object,Target:$target}' > "$dir/tag.json"

api_get "releases/tags/$J8_TAG" "$work/release.json"
jq -e --arg tag "$J8_TAG" --arg id "$draft_id" \
  '.draft==false and .tag_name==$tag and (.id|tostring)==$id' "$work/release.json" >/dev/null ||
  die 'public release metadata does not match the draft receipt'
jq -e --slurpfile expected "$dir/assets.json" \
  '[.assets[].name]|sort==($expected[0]|map(.Name)|sort)' "$work/release.json" >/dev/null ||
  die 'public release asset names do not match the manifest'

mkdir "$dir/public"
jq -er '.[]|[.Name,.SHA256]|@tsv' "$dir/assets.json" | tr -d '\r' > "$work/assets.tsv"
while IFS=$'\t' read -r name sum; do
  (unset GH_TOKEN GITHUB_TOKEN; get "https://github.com/$GITHUB_REPOSITORY/releases/download/$J8_TAG/$name" "$dir/public/$name")
  printf '%s  %s\n' "$sum" "$dir/public/$name" | sha256sum --check --status || die "public asset $name SHA-256 mismatch"
done < "$work/assets.tsv"

jq -e .candidate "$dir/public/release-evidence.json" > "$dir/build.json"
jq -e .sealed_build "$dir/public/release-evidence.json" > "$dir/predicate.json"
if [[ "$J8_MODE" == readback ]]; then
  evaluation_sha=$(sha256sum "$work/evaluation.json" | cut -d' ' -f1)
  # The signed predicate commits to the exact evaluation bytes, including the grant hash.
  "$helper" sealed-predicate -in "$work/evaluation.json" -evaluation-sha "$evaluation_sha" > "$work/predicate.json"
  jq -e --slurpfile expected "$work/predicate.json" '.==$expected[0]' "$dir/predicate.json" >/dev/null ||
    die 'public sealed-build predicate does not match the release evaluation and grant hash'
fi
bash deploy/j8/replay.sh verify "$helper" "$dir/public/j8-offline-replay-linux-amd64.tar.gz" "$dir"
sum=$(jq -er '.Files["mutation-index.json"]' "$dir/build.json")
printf '%s  %s\n' "$sum" "$dir/public/mutation-index.json" | sha256sum --check --status
jq -e --arg repo "$GITHUB_REPOSITORY" --arg sha "$J8_CANDIDATE_SHA" --arg tag "$J8_TAG" \
  '.schema=="j8.mutation-index.v1" and .producer=="build_scan" and
    .repository==$repo and .candidate_sha==$sha and .tag==$tag' "$dir/public/mutation-index.json" >/dev/null
bash deploy/j8/provenance.sh readback "$helper" "$dir/build.json" "$dir/public" "$dir/provenance" \
  "$dir/predicate.json" "$work/binding.json"
