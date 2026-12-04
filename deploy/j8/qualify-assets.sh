#!/usr/bin/env bash
set -euo pipefail
build=$1
replay=$2
provenance=$3
qualified=$4
cold=$5
out=$6
mkdir -p "$out/assets"
: "${J8_SEAL_SHA:?}" "${J8_EVALUATION_SHA:?}"
printf '%s  %s\n' "$J8_SEAL_SHA" "$build/build.json" "$J8_EVALUATION_SHA" "$build/evaluation.json" | sha256sum --check --status
cp "$build/evaluation.json" "$out"
jq -e --arg seal "$J8_SEAL_SHA" --arg evaluation "$J8_EVALUATION_SHA" '
  .Build.ManifestSHA256==$seal and .EvaluationSHA256==$evaluation
' "$qualified/predicate.json" >/dev/null
for n in 1 2 3; do
  d="$cold/j8-cold-$n-$GITHUB_RUN_ATTEMPT"
  jq -en --slurpfile clock "$d/clock.json" --slurpfile teardown "$d/teardown.json" \
    --slurpfile ledger "$d/ledger.json" --slurpfile result "$d/sql-result.json" --slurpfile checker "$d/checker.json" \
    --slurpfile running "$d/running-images.jsonl" --slurpfile pulled "$d/pulled-images.jsonl" \
    --slurpfile auth "$d/worker-identity.json" --argjson repeat "$n" '
      ($clock[0]|select(.verdict=="pass" and .pull_ms>=0 and .pull_ms<=300000 and
          .start_to_check_ms>=0 and .start_to_check_ms<=180000 and .total_ms<=480000)) as $c |
      select($teardown[0].cleanup==true and $result[0].State=="SUCCEEDED" and $result[0].Result=="6" and
          $checker[0].valid==true and $checker[0].workflow_ids==[$result[0].WorkflowID] and
          $ledger[0]==([range(1;24)]+[26,27]) and ($running|length)==10 and ($pulled|length)==4 and
          $auth[0].identity=="Compose-only TokenReview fixture") |
      {repeat:$repeat,clock:$c,teardown:$teardown[0],ledger:$ledger[0],result:$result[0],checkerValid:$checker[0].valid,
        running:$running,pulled:$pulled,identity:$auth[0].identity}' > "$out/cold-$n.json"
done
jq -e '.verdict=="rejected"' "$qualified/provenance/substituted.json" >/dev/null
jq -e '.valid==true and .runs==1' "$replay/replay-positive.json" >/dev/null
jq -e '.valid==false and .runs==1 and (.violations|length)==2' "$replay/replay-negative.json" >/dev/null
jq -s -e 'any(.[]; .Action=="pass" and .Test=="TestJ8PostgresHTTPContract") and
  any(.[]; .Action=="pass" and .Test=="TestJ8OpenAPIMatchesShippedListeners") and
  ([.[]|select(.Action=="pass" and ((.Test // "")|startswith("TestJ8PostgresHTTPContract/")))]|length)==9 and
  all(.[]; .Action!="fail" and .Action!="skip")' "$qualified/contract.jsonl" >/dev/null
for kind in runtime worker; do
  jq -e --arg role "$kind" --slurpfile eval "$build/evaluation.json" '
    $eval[0].Scan as $scan |
    .inventory_equal and .findings_equal and .digest==$scan.Images[$role].Digest
    and .database_sha256==$scan.DB.Checksum
    and .match_count==([$scan.raw_matches[]|select(.Role==$role)]|length)
  ' "$qualified/remote/$kind.equivalence.json" >/dev/null
  cp "$build/$kind."{spdx,syft,grype}.json "$out/assets"
  cp "$provenance/$kind.provenance.json" "$out/assets"
done
cp "$build/j8-release-linux-amd64.tar.gz" "$out/assets"
cp "$build/mutation-index.json" "$out/assets"
cp "$replay/j8-offline-replay-linux-amd64.tar.gz"{,.sha256} "$out/assets"
for file in j8-release-linux-amd64.tar.gz mutation-index.json {runtime,worker}.{spdx,syft,grype}.json; do
  sum=$(jq -er --arg name "$file" '.Files[$name]' "$build/build.json")
  printf '%s  %s\n' "$sum" "$out/assets/$file" | sha256sum --check --status
done
for file in migrations.sha256.json worker-base.json; do
  sum=$(jq -er --arg name "$file" '.Files[$name]' "$build/build.json")
  printf '%s  %s\n' "$sum" "$build/$file" | sha256sum --check --status
done
jq -n --slurpfile build "$build/build.json" --slurpfile migrations "$build/migrations.sha256.json" \
  --slurpfile workerBase "$build/worker-base.json" --slurpfile predicate "$qualified/predicate.json" \
  --slurpfile runtimeRescan "$qualified/remote/runtime.equivalence.json" --slurpfile workerRescan "$qualified/remote/worker.equivalence.json" \
  --slurpfile clock1 "$out/cold-1.json" --slurpfile clock2 "$out/cold-2.json" --slurpfile clock3 "$out/cold-3.json" \
  --slurpfile proof "$qualified/provenance/substituted.json" --slurpfile http "$qualified/contract-inputs.json" \
  --slurpfile evaluation "$build/evaluation.json" \
  --slurpfile replayPositive "$replay/replay-positive.json" --slurpfile replayNegative "$replay/replay-negative.json" \
  '[$clock1[0],$clock2[0],$clock3[0]] as $runs |
    def spread: {min:min,max:max,spread:(max-min)};
    {candidate:$build[0],migrations:$migrations[0],worker_base:$workerBase[0],sealed_build:$predicate[0],cold:$runs,
      pull_ms:([$runs[].clock.pull_ms]|spread),start_to_check_ms:([$runs[].clock.start_to_check_ms]|spread),
      quickstart_counts:{valid:3,failed:0,invalid:0,unperformed:0},
      substituted_digest:$proof[0],http:$http[0],scan_dispositions:$evaluation[0].Scan,
      registry_rescan:{runtime:$runtimeRescan[0],worker:$workerRescan[0]},
      offline_replay:[$replayPositive[0],$replayNegative[0]]}' \
  > "$out/assets/release-evidence.json"
(
  cd "$out/assets"
  for asset in *; do
    case "$asset" in
      *.provenance.json) producer=provenance ;;
      j8-offline-replay-*) producer=replay ;;
      mutation-index.json) producer=build_scan ;;
      release-evidence.json) producer=qualification ;;
      *) producer=build ;;
    esac
    printf '%s\t%s\t%s\n' "$asset" "$producer" "$(sha256sum "$asset" | cut -d' ' -f1)"
  done
) | jq -Rn '[inputs|split("\t")|{Name:.[0],Producer:.[1],SHA256:.[2]}]' > "$out/assets.json"
{
  printf '# J8 Full v1\n\n'
  printf 'Stock Linux/amd64 images built from %s.\n\n' "$GITHUB_SHA"
  for role in runtime worker; do
    jq -er --arg role "$role" '.Images[$role] | "- " + .Name + "@" + .Digest' "$build/build.json"
  done
  jq -r '
    .scan_dispositions as $scan |
    "\nThese exact images passed `\($scan.Policy)` at Grype database cut \($scan.DB.Built) (schema \($scan.DB.Schema), SHA-256 \($scan.DB.Checksum)).\n",
    ($scan.totals | to_entries[] | "- \(.key) severity totals \(.value.severity|tojson). Fix-state totals \(.value.fix_state|tojson)."),
    "\nAccepted High exception groups: \($scan.accepted_exposures|length)."
  ' "$out/assets/release-evidence.json"
  printf 'The [full exposure and deadline table, scan decisions and raw-match mapping](https://github.com/%s/releases/download/%s/release-evidence.json) are in the release evidence. Digest-bound SBOMs, raw reports and signed sealed-build attestations are also attached.\n' \
    "$GITHUB_REPOSITORY" "$J8_TAG"
  printf 'The J8 profile enables J12 tenant auth, J19 timeout handling and the J9a repaired relay.\n'
  printf 'Database migration versions are 1 through 23, 26 and 27.\n\n'
  printf 'Three cold Linux quickstarts reached independently checked terminal success.\n'
  printf 'Worker identity in these runs uses the Compose-only TokenReview fixture.\n\n'
  jq -r '.cold[] | "- Repeat \(.repeat): pull \(.clock.pull_ms) ms, start-to-check \(.clock.start_to_check_ms) ms." ' "$out/assets/release-evidence.json"
  jq -r '"\nPull spread \(.pull_ms.spread) ms. Start-to-check spread \(.start_to_check_ms.spread) ms."' "$out/assets/release-evidence.json"
  printf '\nOpenAPI matches the shipped route inventory. The J8 HTTP client caught three seeded breaks and accepted the additive case.\n'
  printf 'The checksummed offline bundle includes the historical F01 replay and its rejected control.\n'
  printf 'The [exact-release mutation index](https://github.com/%s/releases/download/%s/mutation-index.json) records the candidate CI executions for Bash and PowerShell.\n' \
    "$GITHUB_REPOSITORY" "$J8_TAG"
  printf 'See SECURITY.md for private reporting, the dependency-update configuration for upkeep, and the tracked release protocol for the historical evidence map.\n'
} > "$out/release-notes.md"
