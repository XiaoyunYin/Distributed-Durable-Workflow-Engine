#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")" && pwd)
helper="$root/bin/j8-release"
compose=(docker compose --env-file /dev/null -f "$root/compose.yaml" -p "${J8_PROJECT:-j8-unused}")
phase=${1:-qualify}

verify_image() {
  local ref=$1
  [[ "$ref" =~ @sha256:[0-9a-f]{64}$ ]]
  local repository=${ref%@*} digest=${ref##*@}
  if [[ "${repository##*/}" == *:* ]]; then repository=${repository%:*}; fi
  docker image inspect "$ref" | jq -e --arg ref "$repository@$digest" \
    'def canonical: ltrimstr("docker.io/") | ltrimstr("library/");
    length==1 and .[0].Os=="linux" and .[0].Architecture=="amd64" and
    any(.[0].RepoDigests[]; canonical==($ref|canonical))' >/dev/null
}

case "$phase" in
  pull)
    "${compose[@]}" --profile probe pull
    while IFS= read -r ref; do
      verify_image "$ref"
      docker image inspect "$ref" | jq -c --arg ref "$ref" '.[0]|{reference:$ref,config_id:.Id,platform:(.Os+"/"+.Architecture)}'
    done < "$J8_EVIDENCE/expected-images.txt" > "$J8_EVIDENCE/pulled-images.jsonl"
    exit ;;
  start)
    J8_DATABASE_PASSWORD=$(openssl rand -hex 24)
    export J8_DATABASE_PASSWORD
    "$helper" fixtures -out "$J8_FIXTURE_DIR"
    "${compose[@]}" up --no-build --pull never --wait --wait-timeout 70 postgres kafka
    pg_port=$("${compose[@]}" port postgres 5432)
    export DATABASE_URL="postgresql://j8:$J8_DATABASE_PASSWORD@$pg_port/j8?sslmode=disable"
    "$helper" migrate -root "$root" > "$J8_EVIDENCE/ledger.json"
    "$helper" seed
    "${compose[@]}" up --no-build --pull never -d api scheduler-a scheduler-b tokenreview-fixture worker-control worker-a worker-b
    api_port=$("${compose[@]}" port api 8080)
    for service in api scheduler-a scheduler-b worker-control tokenreview-fixture worker-a worker-b postgres kafka kafka-init; do
      container=$("${compose[@]}" ps --all --quiet "$service")
      [[ "$container" =~ ^[0-9a-f]{12,64}$ ]]
      ref=$(docker inspect --format '{{.Config.Image}}' "$container")
      grep -Fxq "$ref" "$J8_EVIDENCE/expected-images.txt"
      config=$(docker inspect --format '{{.Image}}' "$container")
      test "$config" = "$(docker image inspect --format '{{.Id}}' "$ref")"
      case "$service" in
        api|scheduler-a|scheduler-b|worker-control)
          docker inspect --format '{{json .Config.Env}}' "$container" | jq -e '
            index("RUNTIME_PUBLIC_API_AUTH=1") != null and index("RUNTIME_TIMEOUT_RETRY_POLICY=1") != null and
            index("RUNTIME_RELAY_FULL_BATCH_LOOP=1") != null and index("RUNTIME_SHUTDOWN_MODE=drain") != null and
            all(.[]; test("^(J4_|DUR050_ADMISSION_|RUNTIME_J9A_STAGE_TIMINGS|RUNTIME_KAFKA_GENERATION|DUR053_K6_)")|not)' >/dev/null ;;
      esac
      jq -cn --arg service "$service" --arg ref "$ref" --arg config "$config" \
        '{service:$service,reference:$ref,config_id:$config}'
    done > "$J8_EVIDENCE/running-images.jsonl"
    for i in {1..25}; do
      if curl -fsS --max-time 2 "http://$api_port/readyz" > "$J8_EVIDENCE/api-ready.json" &&
          "${compose[@]}" exec -T worker-control /runtime healthcheck >/dev/null 2>&1 &&
          "${compose[@]}" --profile probe run -T --rm --no-deps --pull never probe > "$J8_EVIDENCE/worker-identity.json"; then
        break
      fi
      test "$i" -lt 25
      sleep 1
    done
    id="j8-quickstart-$J8_PROJECT"
    "$helper" http -base "http://$api_port" -token-file "$J8_FIXTURE_DIR/tenant.token" -id "$id" > "$J8_EVIDENCE/http.json"
    "$root/bin/dur049-checker" -namespace j8-quickstart -require-terminal > "$J8_EVIDENCE/checker.json"
    jq -e --arg id "$id" '.valid==true and .workflow_ids==[$id]' "$J8_EVIDENCE/checker.json" >/dev/null
    "$helper" witness -id "$id" > "$J8_EVIDENCE/sql-result.json"
    jq -e --slurpfile http "$J8_EVIDENCE/http.json" '.Revision == $http[0].revision and .WorkflowID == $http[0].workflow_id' \
      "$J8_EVIDENCE/sql-result.json" >/dev/null
    exit ;;
  qualify) ;;
  *) echo "expected qualify, pull or start" >&2; exit 2 ;;
esac

# The tar contains only public helpers, source admission inputs and migrations.
# Fixtures are generated below in an isolated job-owned directory.
output=$(realpath -m "${2:?evidence directory}")
mkdir "$output"
export J8_RELEASE_ROOT="$root" J8_EVIDENCE="$output"
[[ "$(uname -s)/$(uname -m)" == Linux/x86_64 ]]
test -x "$helper"
"$helper" profile -root "$root" -relay | cmp - "$root/migrations.sha256.json"
J8_RUNTIME_IMAGE=$(jq -er '.Images.runtime.Name+"@"+.Images.runtime.Digest' "$root/build.json")
J8_WORKER_IMAGE=$(jq -er '.Images.worker.Name+"@"+.Images.worker.Digest' "$root/build.json")
export J8_RUNTIME_IMAGE J8_WORKER_IMAGE
export J8_PROJECT="j8-$(date +%s)-$$"
scratch=$(mktemp -d "${RUNNER_TEMP:-/tmp}/j8-cold.XXXXXX")
export J8_FIXTURE_DIR="$scratch/identity"
# Compose needs a placeholder when rendering for pull. The actual password and
# fixture JWT material are generated inside the start-to-check boundary.
export J8_DATABASE_PASSWORD=unused-for-pull
unset DOCKER_CONTEXT
export DOCKER_HOST="unix://$scratch/docker.sock" DOCKER_CONFIG="$scratch/docker-config"
mkdir "$DOCKER_CONFIG"
compose=(docker compose --env-file /dev/null -f "$root/compose.yaml" -p "$J8_PROJECT")
daemon_started=0
cleanup() {
  local rc=$? cleaned=true
  trap - EXIT
  if [[ "$daemon_started" == 1 ]]; then
    timeout 48 "${compose[@]}" --profile probe down --timeout 15 -v --remove-orphans >/dev/null 2>&1 || cleaned=false
    test -z "$(docker ps -aq)" && test -z "$(docker volume ls -q)" || cleaned=false
    if [[ -f "$scratch/dockerd.pid" ]]; then
      pid=$(cat "$scratch/dockerd.pid")
      sudo kill -TERM "$pid" || cleaned=false
      for _ in {1..20}; do
        if ! sudo kill -0 "$pid" 2>/dev/null; then break; fi
        sleep 1
      done
      if sudo kill -0 "$pid" 2>/dev/null; then cleaned=false; fi
    fi
  fi
  sudo rm -rf -- "$scratch"
  [[ ! -e "$scratch" ]] || cleaned=false
  jq -cn --argjson cleaned "$cleaned" --argjson exit "$rc" \
    '{cleanup:$cleaned,exit:$exit,identity:"Compose-only TokenReview fixture"}' > "$output/teardown.json"
  if [[ ! -f "$output/clock.json" ]]; then
    jq -cn '{verdict:"invalid",stage:"preparation",identity:"Compose-only TokenReview fixture"}' > "$output/clock.json"
  fi
  [[ "$cleaned" == true ]] || exit 1
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 124' TERM INT
# The hosted runner is dedicated to this job. Keep its default daemon stopped
# while the isolated daemon owns its bridges, image store and volumes.
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
  [[ "${RUNNER_ENVIRONMENT:-}" == github-hosted ]]
  sudo systemctl stop docker.socket docker.service
fi
sudo dockerd --host "$DOCKER_HOST" --data-root "$scratch/data" --exec-root "$scratch/exec" \
  --pidfile "$scratch/dockerd.pid" --group "$(id -gn)" --bridge none > "$output/dockerd.log" 2>&1 &
daemon_started=1
for i in {1..30}; do
  if docker info >/dev/null 2>&1; then break; fi
  test "$i" -lt 30
  sleep 1
done
test "$(docker info --format '{{.DockerRootDir}}')" = "$scratch/data"
test -z "$(docker image ls -aq)"
test -z "$(docker volume ls -q)"
test -z "$(docker ps -aq)"
{
  printf 'identity=Compose-only TokenReview fixture\nrunner_image=%s\ncpu=%s\n' "${ImageVersion:-local}" "$(nproc)"
  free -m
  docker --version
  docker compose version
  jq --version
  openssl version
  printf 'daemon_image_count=0\ninitial_volume_count=0\nregistry_side_cache=unobserved\n'
  printf 'docker_compose_and_jq=preinstalled\nhelpers=acquired_before_t0\n'
} > "$output/versions.txt"
"${compose[@]}" --profile probe config --format json | jq -e \
  --slurpfile lock "$root/deploy/k8s/tools.lock.json" --arg runtime "$J8_RUNTIME_IMAGE" --arg worker "$J8_WORKER_IMAGE" '
    .services as $s |
    all($s[]; (.build|not) and .platform=="linux/amd64") and
    ([$s|to_entries[]|select(.value.ports!=null)|.key]|sort)==["api","postgres"] and
    all(($s.api.ports+$s.postgres.ports)[]; .host_ip=="127.0.0.1") and
    $s.postgres.image==$lock[0].postgres and $s.kafka.image==$lock[0].kafka and $s["kafka-init"].image==$lock[0].kafka and
    all([$s.api,$s["scheduler-a"],$s["scheduler-b"],$s["worker-control"],$s["tokenreview-fixture"],$s.probe][]; .image==$runtime) and
    all([$s["worker-a"],$s["worker-b"]][]; .image==$worker and .environment.WORKER_SLOTS=="1")' >/dev/null
"${compose[@]}" --profile probe config --images | sort -u > "$output/expected-images.txt"
test "$(wc -l < "$output/expected-images.txt")" = 4
"$helper" measure -in "$0" -out "$output/clock.json"
