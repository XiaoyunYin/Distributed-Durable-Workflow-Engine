#!/usr/bin/env bash
set -euo pipefail
stage=$1
helper=$2
images=$3
bundles=$4
out=$5
predicate=$6
mkdir -p "$out"
predicate_type=https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/attestations/j8/sealed-build/v1
if [[ "$stage" == readback ]]; then
  read -r source workflow run attempt < <(jq -er '[.CandidateSHA,.WorkflowSHA,.Run,.Attempt]|@tsv' "$7" | tr -d '\r')
else
  source=$GITHUB_SHA
  workflow=$GITHUB_WORKFLOW_SHA
  run=$GITHUB_RUN_ID
  attempt=$GITHUB_RUN_ATTEMPT
fi
jq -e --arg repo "$GITHUB_REPOSITORY" --arg source "$source" --arg workflow "$workflow" \
  --arg run "$run" --arg attempt "$attempt" --arg tag "$J8_TAG" --slurpfile build "$images" '
    .Release == {Repository:$repo,CandidateSHA:$source,WorkflowSHA:$workflow,Tag:$tag,Run:$run,Attempt:$attempt}
    and (.Build | del(.ArtifactID,.ManifestSHA256)) == ($build[0] | {Repository,CandidateSHA,WorkflowSHA,Tag,Run,Attempt})
  ' "$predicate" >/dev/null
common=(--repo "$GITHUB_REPOSITORY" --signer-workflow "$GITHUB_REPOSITORY/.github/workflows/j8.yml"
  --signer-digest "$workflow" --source-digest "$source" --source-ref refs/heads/main --deny-self-hosted-runners
  --predicate-type "$predicate_type")
invocation="https://github.com/$GITHUB_REPOSITORY/actions/runs/$run/attempts/$attempt"
for role in runtime worker; do
  image=$(jq -er --arg role "$role" '.Images[$role].Name' "$images")
  digest=$(jq -er --arg role "$role" '.Images[$role].Digest' "$images")
  reference="oci://$image@$digest"
  gh attestation verify "$reference" "${common[@]}" --bundle "$bundles/$role.provenance.json" \
    --format json > "$out/$role.verified.json"
  jq -e --arg invocation "$invocation" '
    map(.verificationResult) | select(length==1) | .[0] |
    select((.signature.certificate.runInvocationURI | ascii_downcase) == ($invocation | ascii_downcase)) |
    .statement | select(type=="object")
  ' \
    "$out/$role.verified.json" > "$out/$role.statement.json"
  "$helper" provenance -in "$out/$role.statement.json" -name "$image" -digest "$digest" -other "$predicate"
  if [[ "$role" == runtime ]]; then runtime_name=$image; else worker_ref=$reference; worker_digest=$digest; fi
done
[[ "$stage" == qualification || "$stage" == readback ]]
# Both runtime and worker already passed signature and identity verification.
if "$helper" provenance -in "$out/runtime.statement.json" -name "$runtime_name" -digest "$worker_digest" -other "$predicate" \
    > "$out/substituted.stdout" 2> "$out/substituted.stderr"; then
  echo 'substituted digest accepted' >&2
  exit 1
fi
if ! grep -Fx 'provenance subject digest mismatch' "$out/substituted.stderr" >/dev/null; then
  echo 'J8 provenance negative control: unexpected helper message:' >&2
  cat "$out/substituted.stderr" >&2
  exit 1
fi
gh_rejection_patterns='no attestations? (found|match)|digest.*(mismatch|does not match|not found|does not have)|subject.*(mismatch|does not match|not found)|^Error: verifying with issuer "sigstore\.dev"$'
# Accept the wrapper line because this bundle and policy verified for the real digest earlier in this run, so the substituted digest is the only changed input.
gh --version > "$out/gh-version.txt" 2>&1
if gh attestation verify "$worker_ref" "${common[@]}" --bundle "$bundles/runtime.provenance.json" > "$out/gh-negative.log" 2>&1; then
  echo 'GitHub verifier accepted the substituted digest' >&2
  exit 1
fi
if ! grep -Ei "$gh_rejection_patterns" "$out/gh-negative.log" >/dev/null; then
  echo 'J8 provenance negative control: unexpected GitHub verifier message:' >&2
  cat "$out/gh-negative.log" >&2
  exit 1
fi
jq -cn --arg worker "$worker_digest" '{substituted_digest:$worker,verdict:"rejected"}' > "$out/substituted.json"
