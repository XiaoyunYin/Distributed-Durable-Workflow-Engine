#!/usr/bin/env bash
set -euo pipefail
stage=$1
helper=$2
images=$3
bundles=$4
out=$5
mkdir -p "$out"
common=(--repo "$GITHUB_REPOSITORY" --signer-workflow "$GITHUB_REPOSITORY/.github/workflows/j8.yml"
  --signer-digest "$GITHUB_WORKFLOW_SHA" --source-digest "$GITHUB_SHA" --source-ref refs/heads/main --deny-self-hosted-runners)
for role in runtime worker; do
  image=$(jq -er --arg role "$role" '.Images[$role].Name' "$images")
  digest=$(jq -er --arg role "$role" '.Images[$role].Digest' "$images")
  reference="oci://$image@$digest"
  gh attestation verify "$reference" "${common[@]}" --bundle "$bundles/$role.provenance.json" \
    --format json > "$out/$role.verified.json"
  jq -e 'map(.verificationResult.statement) | select(length==1) | .[0] | select(type=="object")' \
    "$out/$role.verified.json" > "$out/$role.statement.json"
  "$helper" provenance -in "$out/$role.statement.json" -name "$image" -digest "$digest"
  if [[ "$role" == runtime ]]; then runtime_name=$image; else worker_ref=$reference; worker_digest=$digest; fi
done
[[ "$stage" == qualification || "$stage" == readback ]]
# Both runtime and worker already passed signature and identity verification.
if "$helper" provenance -in "$out/runtime.statement.json" -name "$runtime_name" -digest "$worker_digest" \
    > "$out/substituted.stdout" 2> "$out/substituted.stderr"; then
  echo 'substituted digest accepted' >&2
  exit 1
fi
grep -Fx 'provenance subject digest mismatch' "$out/substituted.stderr" >/dev/null
if gh attestation verify "$worker_ref" "${common[@]}" --bundle "$bundles/runtime.provenance.json" > "$out/gh-negative.log" 2>&1; then
  echo 'GitHub verifier accepted the substituted digest' >&2
  exit 1
fi
grep -Ei 'no attestations? (found|match)|digest.*(mismatch|does not match|not found|does not have)|subject.*(mismatch|does not match|not found)' \
  "$out/gh-negative.log" >/dev/null
jq -cn --arg worker "$worker_digest" '{substituted_digest:$worker,verdict:"rejected"}' > "$out/substituted.json"
