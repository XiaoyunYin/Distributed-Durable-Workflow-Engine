#!/usr/bin/env bash
set -euo pipefail
build=$1
replay=$2
provenance=$3
qualified=$4
cold=$5
out=$6
mkdir -p "$out/assets"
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
          $ledger[0]==([range(1;24)]+[26]) and ($running|length)==10 and ($pulled|length)==4 and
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
  cp "$build/$kind."{spdx,syft,grype}.json "$out/assets"
  cp "$provenance/$kind.provenance.json" "$out/assets"
done
cp "$build/j8-release-linux-amd64.tar.gz" "$out/assets"
cp "$replay/j8-offline-replay-linux-amd64.tar.gz"{,.sha256} "$out/assets"
test "$(sha256sum "$out/assets/j8-release-linux-amd64.tar.gz" | cut -d' ' -f1)" = \
  "$(jq -er '.Files["j8-release-linux-amd64.tar.gz"]' "$build/build.json")"
jq -n --slurpfile build "$build/build.json" --slurpfile migrations "$build/migrations.sha256.json" \
  --slurpfile clock1 "$out/cold-1.json" --slurpfile clock2 "$out/cold-2.json" --slurpfile clock3 "$out/cold-3.json" \
  --slurpfile proof "$qualified/provenance/substituted.json" --slurpfile http "$qualified/contract-inputs.json" \
  --slurpfile runtimePolicy "$build/runtime.policy.json" --slurpfile workerPolicy "$build/worker.policy.json" \
  --slurpfile replayPositive "$replay/replay-positive.json" --slurpfile replayNegative "$replay/replay-negative.json" \
  '[$clock1[0],$clock2[0],$clock3[0]] as $runs |
    def spread: {min:min,max:max,spread:(max-min)};
    {candidate:$build[0],migrations:$migrations[0],cold:$runs,
      pull_ms:([$runs[].clock.pull_ms]|spread),start_to_check_ms:([$runs[].clock.start_to_check_ms]|spread),
      quickstart_counts:{valid:3,failed:0,invalid:0,unperformed:0},
      substituted_digest:$proof[0],http:$http[0],scan_dispositions:{runtime:$runtimePolicy[0],worker:$workerPolicy[0]},
      offline_replay:[$replayPositive[0],$replayNegative[0]]}' \
  > "$out/assets/release-evidence.json"
(
  cd "$out/assets"
  for asset in *; do
    case "$asset" in
      *.provenance.json) producer=provenance ;;
      j8-offline-replay-*) producer=replay ;;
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
  printf '\nDigest-bound SBOMs, scan dispositions and GitHub provenance are recorded in the assets.\n'
  printf 'The J8 profile enables J12 tenant auth, J19 timeout handling and the J9a repaired relay.\n'
  printf 'Database migration versions are 1 through 23, and 26.\n\n'
  printf 'Three cold Linux quickstarts reached independently checked terminal success.\n'
  printf 'Worker identity in these runs uses the Compose-only TokenReview fixture.\n\n'
  jq -r '.cold[] | "- Repeat \(.repeat): pull \(.clock.pull_ms) ms, start-to-check \(.clock.start_to_check_ms) ms." ' "$out/assets/release-evidence.json"
  jq -r '"\nPull spread \(.pull_ms.spread) ms. Start-to-check spread \(.start_to_check_ms.spread) ms."' "$out/assets/release-evidence.json"
  printf '\nOpenAPI matches the shipped route inventory. The J8 HTTP client caught three seeded breaks and accepted the additive case.\n'
  printf 'The checksummed offline bundle includes the historical F01 replay and its rejected control.\n'
  printf 'See SECURITY.md for private reporting, the dependency-update configuration for upkeep, and the tracked release protocol for the historical evidence map.\n'
} > "$out/release-notes.md"
