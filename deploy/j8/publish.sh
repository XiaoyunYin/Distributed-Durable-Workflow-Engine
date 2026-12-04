#!/usr/bin/env bash
set -euo pipefail

stage=$1
helper=$2
dir=$3
: "${J8_TAG:?}" "${J8_CANDIDATE_SHA:?}" "${GITHUB_REPOSITORY:?}" "${GITHUB_WORKFLOW_SHA:?}"
[[ "$GITHUB_EVENT_NAME" == workflow_dispatch && "$GITHUB_REF" == refs/heads/main && "$GITHUB_REF_PROTECTED" == true ]]
[[ "$GITHUB_SHA" == "$J8_CANDIDATE_SHA" && "$(git rev-parse HEAD)" == "$GITHUB_SHA" ]]
[[ "$J8_TAG" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]
if [[ "$stage" == admission ]]; then
  [[ "$J8_MODE" == seal && -z "${J8_GRANT_ID:-}" ]]
else
  [[ "$J8_MODE" == release ]]
fi
args=(-repo "$GITHUB_REPOSITORY" -source "$GITHUB_SHA" -workflow "$GITHUB_WORKFLOW_SHA" -tag "$J8_TAG" -run "$GITHUB_RUN_ID" -attempt "$GITHUB_RUN_ATTEMPT")
binding() {
  jq -n --arg repo "$GITHUB_REPOSITORY" --arg sha "$GITHUB_SHA" --arg workflow "$GITHUB_WORKFLOW_SHA" \
    --arg tag "$J8_TAG" --arg run "$GITHUB_RUN_ID" --arg attempt "$GITHUB_RUN_ATTEMPT" \
    '{Repository:$repo,CandidateSHA:$sha,WorkflowSHA:$workflow,Tag:$tag,Run:$run,Attempt:$attempt}'
}
work=$(mktemp -d "$RUNNER_TEMP/j8-gate.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
grant="$work/grant.json"
load_grant() {
  : "${J8_GRANT_ID:?}" "${J8_RELEASE_GRANT:?}"
  umask 077
  printf '%s\n' "$J8_RELEASE_GRANT" > "$grant"
  unset J8_RELEASE_GRANT
  hash=$(sha256sum "$grant" | cut -d' ' -f1)
  if [[ "$stage" != evaluate ]]; then test "$hash" = "${J8_GRANT_HASH:?}"; fi
  "$helper" grant -stage admission -in "$grant" -name "$J8_GRANT_ID" "${args[@]}"
}
check_gate() {
  "$helper" grant -stage "${2:-$stage}" -in "$grant" -name "$J8_GRANT_ID" -root "$dir" -other "${1:-}" \
    -evaluation-sha "${J8_EVALUATION_SHA:?}" "${args[@]}"
}
tag_object() {
  git ls-remote origin "refs/tags/$J8_TAG" "refs/tags/$J8_TAG^{}" > "$work/remote-tag"
  [[ "$(wc -l < "$work/remote-tag")" == 2 ]]
  remote_object=$(awk -v ref="refs/tags/$J8_TAG" '$2==ref {print $1}' "$work/remote-tag")
  remote_target=$(awk -v ref="refs/tags/$J8_TAG^{}" '$2==ref {print $1}' "$work/remote-tag")
  [[ "$remote_object" =~ ^[a-f0-9]{40}$ && "$remote_target" == "$GITHUB_SHA" ]]
  if [[ -f "$dir/tag.json" ]]; then
    test "$remote_object" = "$(jq -er .Object "$dir/tag.json")"
  fi
}
read_draft() {
  draft_id=$(jq -er '.ID|select(test("^[1-9][0-9]{0,17}$"))' "$dir/draft.json")
  gh api "repos/$GITHUB_REPOSITORY/releases/$draft_id" > "$work/draft"
  jq -e --arg id "$draft_id" --arg tag "$J8_TAG" \
    '(.id|tostring)==$id and .tag_name==$tag and .draft==true' "$work/draft" >/dev/null
}
download_asset() {
  local asset=$1 output=$2
  gh api -H 'Accept: application/octet-stream' "repos/$GITHUB_REPOSITORY/releases/assets/$asset" > "$output"
}

case "$stage" in
  admission)
    "$helper" profile -relay > "$dir/migrations.sha256.json"
    : "${J8_REVIEW_RECEIPT:?Claude-reviewed qualification record required}"
    printf '%s\n' "$J8_REVIEW_RECEIPT" > "$work/review.json"
    unset J8_REVIEW_RECEIPT
    jq -e --arg sha "$GITHUB_SHA" --arg workflow "$GITHUB_WORKFLOW_SHA" '
      .candidate==$sha and .workflow==$workflow and .tier=="Full v1"
      and (.review|type=="string" and length>0) and (.j19_review|type=="string" and length>0)
      and .private_reporting_verified==true and .dur046_reviewed==true
      and (.j12_evidence_sha256|test("^[a-f0-9]{64}$"))' "$work/review.json" >/dev/null
    for check in ci j12; do
      number=$(jq -er --arg check "$check" '.[$check+"_run"]|tostring|select(test("^[1-9][0-9]{0,17}$"))' "$work/review.json")
      curl -fsS "https://api.github.com/repos/$GITHUB_REPOSITORY/actions/runs/$number" > "$work/$check.json"
      jq -e --arg path ".github/workflows/$check.yml" '.path==$path and .conclusion=="success"' "$work/$check.json" >/dev/null
      if [[ "$check" == ci ]]; then
        jq -e --arg sha "$GITHUB_SHA" '.head_sha==$sha and .head_branch=="main"' "$work/ci.json" >/dev/null
      else
        curl -fsS "https://api.github.com/repos/$GITHUB_REPOSITORY/actions/runs/$number/jobs" | jq -e \
          'any(.jobs[]; .name=="qualification" and .conclusion=="success")' >/dev/null
      fi
    done
    jq '{candidate,workflow,tier,review,j19_review,private_reporting_verified,dur046_reviewed,j12_evidence_sha256,ci_run,j12_run}' \
      "$work/review.json" > "$dir/review.json"
    ;;
  evaluate)
    load_grant
    "$helper" unpack-review -out "$work/scan-review.json"
    unset J8_SCAN_REVIEW
    for part in {01..16}; do unset "J8_SCAN_REVIEW_$part"; done
    "$helper" seal-request -in "$grant" -other "$work/scan-review.json" -name "$J8_GRANT_ID" "${args[@]}" > "$work/seal-ref.json"
    run=$(jq -er .Run "$work/seal-ref.json")
    attempt=$(jq -er .Attempt "$work/seal-ref.json")
    artifact=$(jq -er .ArtifactID "$work/seal-ref.json")
    gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run/attempts/$attempt" > "$work/run.json"
    gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$artifact" > "$work/artifact.json"
    "$helper" seal-origin -root "$work/seal-ref.json" -in "$work/run.json" -other "$work/artifact.json"
    curl --proto '=https' --proto-redir '=https' -fsSL --max-time 90 -H "Authorization: Bearer $GH_TOKEN" \
      "https://api.github.com/repos/$GITHUB_REPOSITORY/actions/artifacts/$artifact/zip" -o "$work/seal.zip"
    archive_sha=$(jq -er '.digest|sub("^sha256:";"")' "$work/artifact.json")
    printf '%s  %s\n' "$archive_sha" "$work/seal.zip" | sha256sum --check --status
    unzip -q "$work/seal.zip" -d "$work/seal"
    "$helper" scan-policy -root "$work/seal" -in "$work/scan-review.json" -other "$grant" -name "$J8_GRANT_ID" \
      "${args[@]}" > "$dir/evaluation.json"
    cp "$work/seal/"{build,migrations.sha256,worker-base,database}.json "$work/seal/"{runtime,worker}.{spdx,syft,grype}.json \
      "$work/seal/j8-release-linux-amd64.tar.gz" "$work/seal/mutation-index.json" "$dir"
    evaluation_sha=$(sha256sum "$dir/evaluation.json" | cut -d' ' -f1)
    "$helper" sealed-predicate -in "$dir/evaluation.json" -evaluation-sha "$evaluation_sha" > "$dir/predicate.json"
    echo "grant_hash=$hash" >> "$GITHUB_OUTPUT"
    echo "evaluation_sha=$evaluation_sha" >> "$GITHUB_OUTPUT"
    echo "seal_run=$run" >> "$GITHUB_OUTPUT"
    echo "seal_artifact=$artifact" >> "$GITHUB_OUTPUT"
    echo "seal_sha=$(jq -er .ManifestSHA256 "$work/seal-ref.json")" >> "$GITHUB_OUTPUT"
    echo 'authorized=true' >> "$GITHUB_OUTPUT"
    ;;
  registry)
    load_grant
    check_gate
    receipt_sha=$(sha256sum "$dir/build.json" | cut -d' ' -f1)
    printf '%s' "$GH_TOKEN" | skopeo login --authfile "$work/auth.json" --username "$GITHUB_ACTOR" --password-stdin ghcr.io
    for role in runtime worker; do
      image=$(jq -er --arg role "$role" '.Images[$role].Name+"@"+.Images[$role].Digest' "$dir/build.json")
      check_gate "" time
      skopeo copy --authfile "$work/auth.json" --preserve-digests "oci-archive:$dir/$role.tar" "docker://$image"
      actual=$(skopeo inspect --raw --authfile "$work/auth.json" "docker://$image" | sha256sum | cut -d' ' -f1)
      test "$image" = "${image%@*}@sha256:$actual"
    done
    echo "build_receipt_sha=$receipt_sha" >> "$GITHUB_OUTPUT"
    ;;
  provenance)
    load_grant
    check_gate "${J8_BUILD_RECEIPT_SHA:?}" > "$work/subjects.json"
    "$helper" sealed-predicate -in "$dir/evaluation.json" -evaluation-sha "${J8_EVALUATION_SHA:?}" > "$dir/predicate.json"
    for role in runtime worker; do
      name=$(jq -er --arg role "$role" '.[$role].Name' "$work/subjects.json")
      digest=$(jq -er --arg role "$role" '.[$role].Digest' "$work/subjects.json")
      printf '%s_name=%s\n%s_digest=%s\n' "$role" "$name" "$role" "$digest" >> "$GITHUB_OUTPUT"
    done
    printf 'predicate_path=%s\n' "$dir/predicate.json" >> "$GITHUB_OUTPUT"
    check_gate "" time
    ;;
  time)
    load_grant
    check_gate
    ;;
  tag)
    load_grant
    check_gate "" assets
    test -z "$(git ls-remote --refs origin "refs/tags/$J8_TAG")"
    git -c user.name='GitHub Actions' -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
      tag -a "$J8_TAG" "$GITHUB_SHA" -m "J8 release $J8_TAG"
    object=$(git rev-parse "refs/tags/$J8_TAG")
    kind=$(git cat-file -t "$object")
    target=$(git rev-parse "refs/tags/$J8_TAG^{}")
    actual_tag=$(git cat-file tag "$object" | sed -n '3s/^tag //p')
    binding | jq --arg object "$object" --arg kind "$kind" --arg target "$target" \
      '. + {Object:$object,Type:$kind,Target:$target}' > "$dir/tag.json"
    jq -n --arg object "$object" --arg kind "$kind" --arg target "$target" --arg tag "$actual_tag" \
      '{Object:$object,Type:$kind,Target:$target,Tag:$tag}' > "$work/tag-observed.json"
    check_gate "$work/tag-observed.json"
    auth=$(printf 'x-access-token:%s' "$GH_TOKEN" | base64 -w0)
    echo "::add-mask::$auth"
    check_gate "" time
    git -c "http.https://github.com/.extraheader=AUTHORIZATION: basic $auth" \
      push origin "$object:refs/tags/$J8_TAG"
    tag_object
    ;;
  draft)
    tag_object
    # The reviewed notes and measured evidence arrive from the qualification job.
    gh api --method POST "repos/$GITHUB_REPOSITORY/releases" -f tag_name="$J8_TAG" -f target_commitish="$GITHUB_SHA" \
      -f name="$J8_TAG" -f body="$(cat "$dir/release-notes.md")" -F draft=true -F prerelease=false > "$work/draft"
    draft_id=$(jq -er --arg tag "$J8_TAG" '.|select(.draft==true and .tag_name==$tag)|.id|tostring' "$work/draft")
    binding | jq --arg id "$draft_id" --arg object "$remote_object" '. + {ID:$id,TagObject:$object,Unpublished:true}' > "$dir/draft.json"
    ;;
  assets)
    tag_object
    read_draft
    jq -e '.assets==[]' "$work/draft" >/dev/null
    while IFS=$'\t' read -r name sum; do
      [[ "$name" =~ ^[a-z0-9][a-z0-9._-]+$ && "$sum" =~ ^[a-f0-9]{64}$ ]]
      printf '%s  %s\n' "$sum" "$dir/assets/$name" | sha256sum --check --status
      curl --fail-with-body -sS --proto '=https' -X POST -H "Authorization: Bearer $GH_TOKEN" \
        -H 'Content-Type: application/octet-stream' --data-binary "@$dir/assets/$name" \
        "https://uploads.github.com/repos/$GITHUB_REPOSITORY/releases/$draft_id/assets?name=$name" > "$work/upload.json"
      asset_id=$(jq -er --arg name "$name" '.|select(.name==$name and .state=="uploaded")|.id' "$work/upload.json")
      download_asset "$asset_id" "$work/readback"
      cmp "$dir/assets/$name" "$work/readback"
    done < <(jq -er '.[]|[.Name,.SHA256]|@tsv' "$dir/assets.json")
    ;;
  publish)
    load_grant
    tag_object
    read_draft
    jq -e --rawfile notes "$dir/release-notes.md" '.body==($notes|rtrimstr("\n"))' "$work/draft" >/dev/null
    jq -e --slurpfile expected "$dir/assets.json" \
      '[.assets[].name]|sort==($expected[0]|map(.Name)|sort)' "$work/draft" >/dev/null
    mkdir "$work/actual"
    install -m 0644 "$dir/"{tag,draft,assets,evaluation}.json "$work/actual"
    mkdir "$work/actual/assets"
    while IFS=$'\t' read -r name asset_id; do
      [[ "$name" =~ ^[a-z0-9][a-z0-9._-]+$ && "$asset_id" =~ ^[1-9][0-9]*$ ]]
      download_asset "$asset_id" "$work/actual/assets/$name"
    done < <(jq -er '.assets[]|[.name,.id]|@tsv' "$work/draft")
    jq -n --arg id "$draft_id" --arg tag "$J8_TAG" --arg object "$remote_object" --arg target "$remote_target" \
      '{ID:$id,Tag:$tag,Object:$object,Target:$target,Unpublished:true}' > "$work/draft-observed.json"
    fix_evidence="$dir/publish-fix-checks.json"
    dir="$work/actual"
    check_gate "$work/draft-observed.json" > "$fix_evidence"
    gh api --method PATCH "repos/$GITHUB_REPOSITORY/releases/$draft_id" -F draft=false > "$work/published.json"
    jq -e --arg id "$draft_id" --arg tag "$J8_TAG" '(.id|tostring)==$id and .tag_name==$tag and .draft==false' \
      "$work/published.json" >/dev/null
    ;;
  readback)
    unset GH_TOKEN GITHUB_TOKEN
    tag_object
    curl -fsS "https://api.github.com/repos/$GITHUB_REPOSITORY/releases/tags/$J8_TAG" > "$work/release.json"
    jq -e --arg tag "$J8_TAG" --arg id "${EXPECTED_RELEASE_ID:?}" \
      '(.draft==false) and (.tag_name==$tag) and (.id|tostring)==$id' "$work/release.json" >/dev/null
    mkdir "$dir/public"
    jq -e --slurpfile expected "$dir/assets.json" \
      '[.assets[].name]|sort==($expected[0]|map(.Name)|sort)' "$work/release.json" >/dev/null
    while IFS=$'\t' read -r name sum; do
      [[ "$name" =~ ^[a-z0-9][a-z0-9._-]+$ && "$sum" =~ ^[a-f0-9]{64}$ ]]
      curl --proto '=https' -fsSL "https://github.com/$GITHUB_REPOSITORY/releases/download/$J8_TAG/$name" -o "$dir/public/$name"
      printf '%s  %s\n' "$sum" "$dir/public/$name" | sha256sum --check --status
    done < <(jq -er '.[]|[.Name,.SHA256]|@tsv' "$dir/assets.json")
    ;;
  *) echo "unknown J8 publication stage" >&2; exit 2 ;;
esac
