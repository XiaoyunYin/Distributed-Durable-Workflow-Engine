# Distributed Durable Workflow Engine

[![CI](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/workflows/ci.yml)

A crash-recoverable workflow engine in Go. PostgreSQL commits workflow state
and task notices together, Kafka delivers the notices, and Python workers run
activities. The engine recovers committed progress after a scheduler loses its
lease, a worker restarts or a notice arrives twice. It rejects stale writes
and pauses uncertain external actions for reconciliation.

Across 161 Kubernetes lifecycle drills on single-node kind, checks found
**zero lost or duplicated submissions among 118,038 accepted** (160 drills
passed, and one was invalid because its evidence was incomplete).

**Stack:** Go, PostgreSQL, Kafka, Kubernetes (kind), Python, Terraform/AWS,
GitHub Actions, OpenTelemetry/Prometheus.

Run the [v0.2.0 release quickstart](#quickstart-linuxamd64) or explore the [measured results](#measured-results).

## Results at a glance

Each row links to its committed record and states the conditions it holds
under. Details follow in [Measured results](#measured-results) and the
[claim-to-evidence map](experiments/portfolio/recruiter/claim-evidence.md).

### Headline results

| Result | Headline | Conditions | Record |
| --- | --- | --- | --- |
| Lease fencing after standby promotion | A drill found that asynchronous promotion could admit a stale scheduler write (`UNSAFE`). A bounded TLA+ model reproduced the bug. A per-grant nonce fixed it, and both rerun scenarios rejected the stale write and stale worker result while fresh work advanced | 10 original scenarios, one run each, on one GitHub-hosted runner with one kind node. Single-host process loss with one marker every 5 s. The rerun covered 2 lost-takeover scenarios, one run each, with one isolated promotion and one lost WAL suffix per run, asynchronous replication only. No site-loss, high-availability or production claim | [Promotion results](experiments/portfolio/postgres-promotion/j10-m1-56fbc628/results.md) · [Rerun after the fix](experiments/portfolio/postgres-promotion/j10-lt1-2c5e0e17/results.md) · [Lease-fencing model](experiments/portfolio/lease-fencing-model/47268283150/results.md) |
| Kubernetes lifecycle safety | Aggregate checks recorded zero lost or duplicated submissions among 118,038 accepted, and zero stale result commits. 160 of 161 episodes passed. One retained invalid episode with censored evidence prevents a complete campaign verdict | Single-node kind on one GitHub-hosted runner per job. Rollouts, process kills, worker scale-down and voluntary eviction under a PodDisruptionBudget. Synthetic short and long workflows, with 5 matched baseline/treatment pairs per core event and duration and 3 episodes per coverage event | [Lifecycle report](experiments/portfolio/k8s-recovery/k4-v1/acceptance/results.md#safety) |
| Graceful worker drain | Abandoned attempts fell from 39 of 58 active at intervention with baseline shutdown to 0 of 59 with drain enabled | Single-node kind on one GitHub-hosted runner per job. 15 valid matched short-workflow pairs, 5 each for worker rollout, scale-down and voluntary eviction | [Paired episode data](experiments/portfolio/k8s-recovery/k4-v1/acceptance/k4-summary.json) |
| PostgreSQL restore | Restored from base backup and archived WAL after three witnessed volume deletions. Recovery took 71.059–71.506 s from confirmed outage through reconciliation of recovered and new work and verification | 3 drills on one GitHub-hosted runner with one kind node. PostgreSQL and Kafka ran beside kind. Each drill lost the three acknowledged markers past the archive boundary | [Restore results](experiments/portfolio/postgres-restore/results.md) |
| Backlog recovery with Kafka or PostgreSQL-only tasks | Reconciled drain took 23.93–30.65 s via Kafka and 55.92–72.00 s via PostgreSQL-only task dispatch | Three paired tests that acknowledged a task only after a durable claim or durable duplicate disposition, using a test-only acknowledgment mode. Each pair ran on its own GitHub-hosted runner with single-node kind and fixed consumer slots. About 290 unclaimed attempts at restart after a 150 s consumer outage at 2.00 pure workflows/s. Kafka carried events in both paths | [Backlog-recovery results](experiments/portfolio/backlog-recovery/j6-v1/results.md) |
| Verifiable release (v0.2.0) | Both published image digests verified. Three cold quickstarts passed. Offline replay accepted the historical fixture and rejected its failing control | Stock Linux/amd64 images, one GitHub-hosted runner per Compose quickstart with a test-only TokenReview fixture. Replay ran with networking disabled | [v0.2.0 results](experiments/portfolio/release-verification/v0.2.0/results.md) |

### More results

| Result | Finding | Conditions | Record |
| --- | --- | --- | --- |
| PostgreSQL standby promotion | Promotion took 0.315–0.346 s after confirmed outage. The writer was redirected in 10.9–13.7 s. 9 of 10 scenarios passed. The synchronous scenarios lost no acknowledged marker. Each asynchronous scenario with a WAL cut lost the one marker acknowledged after it | 10 original scenarios, one run each, on one GitHub-hosted runner with one kind node. Single-host process loss with one marker every 5 s | [Promotion results](experiments/portfolio/postgres-promotion/j10-m1-56fbc628/results.md) |
| Lease recovery | 60 takeovers, 60 useful recoveries, 180 rejected stale-owner operations (renew, release and fenced transition), and zero false takeovers | Single-host Docker Desktop/WSL2 process faults. 60 crash or pause episodes, 10 per fault and lease-setting combination, one affected workflow each | [Lease study](experiments/m7/dur027/results.json) |
| Outbox wake-up | PostgreSQL LISTEN/NOTIFY cut median outbox pickup delay from 142.7 ms with 250 ms polling to 5.25 ms. The per-run ranges did not overlap (135.1–162.4 ms vs 5.18–6.20 ms) | Single-host Docker Desktop/WSL2 with four workers. One pure activity per workflow at 2 offered workflows/s, 3 runs per configuration, 24 measured workflows per run | [Dispatch study](experiments/m7/dur035/results.json) |
| Public API authentication | All 389 registered access-control checks passed in the complete reviewed qualification. Of those, 379 returned the expected HTTP status. The other 10 had no HTTP status (5 startup, 3 offline and 2 fixture checks) | Registered single-host fixture, one kind node, one Kafka partition per topic | [Authentication results](experiments/portfolio/public-api-auth/46307787503/results.md) |
| Recovery with a recorded provider | All 33 test cases passed. With the retry policy off, the worker invoked the provider again once in 3 of 3 pre-receipt kills. In 3 of 3 post-receipt kills, no further calls occurred within the observation window. Every successful test case had one accepted receipt and one consumption | Recorded provider stub, not a live LLM. Single-node kind on one GitHub-hosted runner, 3 repeats per scenario, one Kafka partition. At-least-once provider calls, not exactly-once side effects | [Core recovery scenarios](experiments/portfolio/recorded-llm-recovery/j4-46849750378-1/results.md#core-cells-b2-policy-off) |
| Provider retry policy | With the opt-in policy, provider work stayed within four durable reservations per step across scripted worker restarts. After each of 3 exhausted steps, no additional calls were observed during redelivery and the observation window | Same recorded stub and runner, six scripted fault sequences, seed 37, 2,000 ms HTTP deadline, 3 repeats per scenario | [Retry policy scenarios](experiments/portfolio/recorded-llm-recovery/j4-46849750378-1/results.md#b2-provider-resilience-cells-opt-in-policy-on) |
| Workflow-deadline alerting | During a 298.018 s worker outage, oldest-claimable and deadline-budget alerts fired 30.246 s and 95.246 s after scale-down and cleared 575.246 s and 645.246 s after restore. 13,302 of 19,268 accepted workflows met the 2.854 s deadline | One campaign at about 7.14 offered workflows/s on single-node kind on one shared GitHub-hosted runner, admission disabled | [Alerting results](experiments/portfolio/observability/j3-r426-46122607713/results.md#registered-claim) |
| Stale-result rejection on AWS | The API rejected the original worker's late result as `STALE_ATTEMPT` after network isolation left the process running | One committed episode of this test in a four-arm campaign in one AWS region, with a controller-started cold standby and a shared dependency host | [Network isolation episode](experiments/portfolio/cloud-recovery/dur049-aws-20260923-full-0adbac0/network-isolation.json) |
| Recovery times by test configuration | Time from intervention to replacement, first progress and terminal state for 35 test configurations (161 episodes). For short-workflow worker scale-down, median time to terminal state was 57.918–58.434 s at baseline and 0.882–0.987 s with drain, over 19 and 20 affected workflows, respectively | Same single-node kind campaign. Ranges are per-episode medians. Percentiles are not pooled across episodes. The campaign did not exercise node loss | [Recovery clocks](experiments/portfolio/k8s-recovery/k4-recovery-clocks.md) |
| Checkpoint trade-off | Every-chunk checkpointing took 7.6x the boundary-only median completion time and cut median replay by 99 chunks | Single-host Docker Desktop/WSL2; 200-chunk activity, in-process panic, 3 runs per checkpoint setting | [Checkpoint study](experiments/m7/dur028/results.json) |
| Load envelope | Test cases at 7.136 offered workflows/s passed in 3 of 3 jobs. Every job recorded a drain failure from 14.272 workflows/s up. The continuous test that stepped from the 7.136 workflows/s hold to 24.331 workflows/s exceeded its 600 s drain deadline in all 3 jobs, so none qualified for a soak observation | Synthetic short workload on single-node kind with PostgreSQL, Kafka and workers colocated on each of 3 GitHub-hosted runners, admission disabled | [Load-envelope results](experiments/portfolio/load-envelope/j2-load-envelope-v1/results.md) |
| Mutation gate | For v0.2.0, hosted Bash and PowerShell CI each executed all 1,940 mutation-gate cases (1,936 behavioral + 4 configuration tripwires). The final manifest declares 1,949 cases | Release executions are from commit `7e8bf49`. The final manifest is from commit `1d12a63`. See [Correctness evidence](#correctness-evidence) for execution details | [Release mutation index](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/mutation-index.json) · [Manifest at that commit](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/blob/1d12a63/mutations/manifest.json) |

### Scope and limits

These results come from bounded tests on a single host (Docker Desktop/WSL2,
Linux Compose or single-node kind on GitHub-hosted runners) or from one
single-region AWS campaign. None is a production, capacity or independent-host claim.
Engine-path studies with unresolved or lower-throughput
outcomes (the scheduler sweep, the direct-versus-Kafka dispatch comparison and
the safeguard ablations) are reported with their limits under
[Measured results](#measured-results), and
[Operating limits](#operating-limits) lists what is not supported.

## Quickstart (Linux/amd64)

Use Bash, Docker Engine with Compose, `sudo`, `jq`, `curl`, OpenSSL and GNU core
utilities. The quickstart uses an isolated Docker image store, project and
volumes. Use a dedicated Linux machine if its default Docker daemon is already
active.

Download `j8-release-linux-amd64.tar.gz` and `release-evidence.json` from the
[v0.2.0 release](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/v0.2.0).
Before extracting the archive, check its SHA-256 against the matching filename
under `candidate.Files` in the evidence file.

```sh
mkdir j8-release
tar -xzf j8-release-linux-amd64.tar.gz -C j8-release
bash j8-release/quickstart.sh qualify "$PWD/j8-check"
```

The release API uses JWT authentication and namespace authorization. The
quickstart uses a test-only TLS TokenReview fixture for worker authentication.
It exposes only loopback endpoints and deletes its credentials and project
volumes at teardown. [Full release instructions](deploy/j8/README.md#release-compose-quickstart-on-linuxamd64).

## Repository map

| Path | Contents |
| --- | --- |
| `cmd/` | Go binaries: the runtime, fault checker and fixtures, load generators and per-study tools |
| `internal/` | Engine, state store, transport, effects, incident logic, reference model, invariant checker and fault-harness packages |
| `python/` | Python activity workers, shared contracts and the incident-agent code |
| `api/` | Public API reference and partition-map vectors |
| `migrations/`, `sink-migrations/` | Numbered PostgreSQL schema migrations for the engine and the cooperating sink |
| `deploy/` | Local Compose stack, kind/Kubernetes manifests and overlays, the Terraform AWS topology and the runtime switch registry |
| `scripts/` | Bootstrap, CI, evidence, link-check and campaign tooling |
| `tests/` | Python and integration tests and fault-test fixtures |
| `mutations/` | Mutation manifest, gate rules and committed result snapshots |
| `experiments/` | Protocols and committed evidence; `experiments/portfolio/` holds the reviewed results above |
| `campaign/` | Kubernetes campaign definitions |
| `demos/` | Scripted demo recording and its tape |
| [`DESIGN.md`](DESIGN.md) | Design document and known limitations |

## Architecture

```mermaid
flowchart LR
  C[Client] --> A[Go API]
  A --> P[(PostgreSQL state)]
  S[Schedulers + interpreter<br/>lease epoch + per-grant nonce] --> P
  P --> O[Transactional outbox] --> K[Kafka] --> W[Python workers]
  W --> A
  P --> I[Invariant checker]
  S --> E[Approval-gated effects]
```

The [design document](DESIGN.md) explains committed state and recovery,
the major trade-offs, and how this engine's semantics compare with Temporal,
DBOS, Restate and AWS Step Functions.

## Measured results

- **Kubernetes lifecycle recovery.** On single-host, single-node kind on
  GitHub-hosted runners, aggregate safety checks recorded **zero lost or
  duplicated submissions and zero stale result commits**, including in the
  retained invalid episode. The **118,038 accepted submissions** are the sum
  of the per-episode `accepted` counters in the measured windows. Of 161
  episodes, 160 passed. Censored evidence in the retained invalid episode
  prevents a complete campaign verdict. The synthetic short- and long-workflow
  tests covered rollouts, process kills, worker scale-down and voluntary eviction
  under a PodDisruptionBudget. [Lifecycle report](experiments/portfolio/k8s-recovery/k4-v1/acceptance/results.md#safety)
  · [Episode data](experiments/portfolio/k8s-recovery/k4-v1/acceptance/k4-summary.json)
  · [Recovery times by test configuration](experiments/portfolio/k8s-recovery/k4-recovery-clocks.md).
- **Graceful worker drain.** On the same single-host kind setup, abandoned
  attempts fell from **39 of 58** active at intervention in the baseline
  to **0 of 59** with drain enabled. The totals join 15 valid matched pairs
  to their episode records and sum each arm's abandonment counts and active
  attempts. The short-workflow comparison used five pairs each for worker
  rollout, scale-down, and voluntary eviction.
  [Paired episode data](experiments/portfolio/k8s-recovery/k4-v1/acceptance/k4-summary.json).
- **Lease recovery.** A single-host Docker Desktop/WSL2 process-fault study
  recorded **60 takeovers, 60 useful recoveries, 180 rejected stale-owner
  operations** (renew, release and fenced transition) and **zero false
  takeovers**. The harness had one affected workflow
  per episode across 60 crash or pause episodes, with 10 episodes per
  fault and lease-setting combination. Useful recovery meant committing a
  replacement attempt for the affected work. [Lease study](experiments/m7/dur027/results.json).
- **Scheduler sweep.** At an offered **2 workflows/s**, one scheduler
  completed a median 1.37–1.64 workflows/s across the sequential and
  fan-out/fan-in pure workloads. Two schedulers reached 1.97–1.98
  workflows/s. The single-host Docker Desktop/WSL2 engine harness used four
  fixed worker processes and three runs per configuration, with 24 measured
  workflows per run. The numbers describe this direct engine-path harness.
  [Scheduler sweep](experiments/m7/dur026/results.json).
- **Checkpoint trade-off.** After an in-process panic, every-chunk
  checkpointing took **7.6×** the boundary-only median completion time and
  cut median replay by **99 chunks**. The single-host Docker Desktop/WSL2
  harness ran a 200-chunk activity with one SHA-256 work unit per chunk and
  three panic runs per checkpoint setting.
  [Checkpoint study](experiments/m7/dur028/results.json).
- **Dispatch comparison.** Outbox pickup delay is the time from an outbox row
  becoming ready to the relay claiming it. PostgreSQL LISTEN/NOTIFY cut the
  median from **142.7 ms** with 250 ms polling to **5.25 ms**, with
  non-overlapping per-run ranges. Median terminal latency was **35.6 ms** via
  direct PostgreSQL notification and **51.4 ms** via Kafka. The
  direct-versus-Kafka comparison of outbox pickup delay was unresolved, so
  no overall latency winner is claimed. The single-host Docker Desktop/WSL2
  study used four workers, one pure activity per workflow at 2 offered
  workflows/s, and three runs per
  dispatch configuration, with 24 measured workflows per run.
  [Dispatch comparison](experiments/m7/dur035/results.json).
- **Safeguard ablations.** Within-profile latency and throughput spreads
  ranged from **11.7% to 15.8%**, leaving the cost of the safeguards
  unresolved. The single-host Docker Desktop/WSL2 engine harness ran an
  eight-step pure workflow, with three runs per profile and 24 measured
  workflows per run. Separate negative controls exposed missing history, delayed
  dispatch without the outbox, and stale-owner writes.
  [Safeguard ablations](experiments/m7/dur034/results.json).

The kind studies cover lifecycle changes on one host. The local engine-path
studies use bounded fixtures. These measurements leave deployed system
capacity and independent-host recovery unevaluated.

## Evidence highlights

- **Stale-result rejection on AWS.** The API rejected the original worker's
  late result as `STALE_ATTEMPT` after network isolation left the process running.
  The test had one committed episode in a four-arm campaign in one AWS region,
  with a controller-started cold standby and a shared dependency host.
  [Network isolation episode](experiments/portfolio/cloud-recovery/dur049-aws-20260923-full-0adbac0/network-isolation.json)
  · [Failure case study](experiments/portfolio/recruiter/failure-case-study.md).
- **Recovery through the deployed path.** A normal run and a worker-kill run
  in the single-host Compose pure-activity pilot reached durable terminal
  state through HTTP, PostgreSQL, the outbox, Kafka and the worker.
  [Pilot and traces](experiments/m8/dur042-pilot/).
- **Approval binding.** A PostgreSQL integration test exercises the API,
  workflow engine and effect service with a synthetic incident. It rejects
  changed resources, arguments or revisions, grant reuse and dispatch before
  approval. [Integration test](internal/incident/production_integration_test.go).
- **Admission control.** In the opt-in load-test namespace, new submissions
  at the configured active-workflow limit receive HTTP `429` (`ADMISSION_LIMIT`).
  At the configured pending-outbox limit they receive HTTP `503` (`BACKPRESSURE`).
  Both responses include `Retry-After`.
  [Admission guard](internal/state/admission.go) · [API contract test](internal/api/server_test.go).

## Correctness evidence

For v0.2.0, hosted Bash and PowerShell CI each executed all **1,940
mutation-gate cases** (1,936 behavioral + 4 configuration tripwires) at commit
`7e8bf49`. The final manifest declares **1,949 cases** at commit `1d12a63`.
[v0.2.0 mutation index](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/mutation-index.json) ·
[Manifest at 1d12a63](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/blob/1d12a63/mutations/manifest.json).

The committed reports are earlier snapshots. The
[PowerShell report](mutations/results-powershell.json) records 18 passing
cases at commit `4f98911`, including 17 behavioral detections and one
configuration tripwire, in one hosted run. The
[Bash report](mutations/results-bash.json) records 58 passing cases at commit
`cf10bef` against a working-tree overlay. The reports cover their respective
case sets. Current CI checks each shell's manifest coverage
and requires the expected detection with a passing baseline.
[Gate rules](mutations/README.md).

Source inventory at commit `dbc6ba9` contains **681 Go test functions, 4 Go
fuzz targets and 1,350 Python test functions**. These are counts of declarations in
tracked sources. They include build-tagged files and exclude generated test
instances such as parametrized cases.

The [claim-to-evidence map](experiments/portfolio/recruiter/claim-evidence.md)
links to the retained backend, platform and incident-agent studies.
[Experiment reproduction notes](experiments/README.md) ·
[Scripted demo](demos/recruiter-demo.gif) ([tape and instructions](demos/README.md)).

## Verify this release

Verify the signed attestation for each v0.2.0 image digest.
[Release results and evidence](experiments/portfolio/release-verification/v0.2.0/results.md#signed-attestations).

```sh
gh attestation verify oci://ghcr.io/xiaoyunyin/distributed-durable-workflow-engine-runtime@sha256:24e8c09254a1e5fcb538d9b7cc1e167de2b0dc8964ec21cafa83cfab9d7d0821 -R XiaoyunYin/Distributed-Durable-Workflow-Engine --predicate-type https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/attestations/j8/sealed-build/v1 --signer-workflow XiaoyunYin/Distributed-Durable-Workflow-Engine/.github/workflows/j8.yml
gh attestation verify oci://ghcr.io/xiaoyunyin/distributed-durable-workflow-engine-worker@sha256:572ecb847d1b8d062e482e32fe98b703c78a12b63b0b4bab3967ea2814f2635c -R XiaoyunYin/Distributed-Durable-Workflow-Engine --predicate-type https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/attestations/j8/sealed-build/v1 --signer-workflow XiaoyunYin/Distributed-Durable-Workflow-Engine/.github/workflows/j8.yml
```

Omitting `--predicate-type` finds no matching attestation because GitHub CLI
defaults to the SLSA provenance predicate. [GitHub CLI reference](https://cli.github.com/manual/gh_attestation_verify).

On Linux/amd64, download and check the replay bundle, then run both cases in
an isolated network namespace. The first exits `0` with `valid:true`. The
failing control exits `1` with `valid:false`.
[Replay evidence](experiments/portfolio/release-verification/v0.2.0/results.md#offline-replay).

```sh
base=https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0
bundle=j8-offline-replay-linux-amd64.tar.gz
curl -fLO "$base/$bundle"
curl -fLO "$base/$bundle.sha256"
sha256sum --check "$bundle.sha256" &&
  mkdir j8-replay &&
  tar -xzf "$bundle" -C j8-replay &&
  cd j8-replay &&
  sha256sum --check SHA256SUMS &&
  sudo unshare --net -- ./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01.json
```

After those checks pass, run the failing control from `j8-replay`.

```sh
sudo unshare --net -- ./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01-missing-submission.json
```

To run the published images, use the
[Linux/amd64 release quickstart](#quickstart-linuxamd64).

## Run locally

Use Git, Go with `GOTOOLCHAIN=auto` (module pin Go 1.27.4), CPython 3.12.7,
uv 0.9.5 or newer, Docker Desktop with Docker Compose v5, and PowerShell 7 or
Windows PowerShell 5.1. The recorded setup used Docker Desktop 4.86.0 and
Docker Engine 29.7.2. [Local readiness record](experiments/m7/dur036-readiness.json#L9-L15).

```powershell
pwsh ./scripts/bootstrap.ps1 -StartServices
pwsh ./scripts/local-demo.ps1
```

If `pwsh` is unavailable, use Windows PowerShell, for example:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ./scripts/bootstrap.ps1 -StartServices
```

Bootstrap creates a gitignored `.env`, installs locked dependencies, builds
containers, applies migrations, and checks service health. The demo submits via
the API, executes Python activities through Kafka, and checks the durable result
with the independent invariant checker.

The local stack contains two Go scheduler/API replicas, two Python Kafka worker
processes with two slots each (four total), PostgreSQL 18.6, Kafka 4.3.1,
OpenTelemetry Collector 0.160.0, and Prometheus 3.13.0 LTS. All containers
share one Docker Desktop Linux VM. PostgreSQL uses data checksums and enabled
durability settings.

- Runtime health: <http://localhost:8080/healthz>, <http://localhost:8081/healthz>
- Worker health: <http://localhost:8181/healthz>, <http://localhost:8182/healthz>
- Prometheus: <http://localhost:9090>

The deployed demo scans the `local-runtime` namespace and allows only
`pure.echo/v1` and `pure.add/v1`. Unsupported activities pause instead of
executing. Approval/effect execution is covered by the separate production-path
integration test; the default deployment does not run remediation or paid models.
See the [API reference](api/README.md) for the public endpoint surface.

## Validation

```powershell
# Formatting, lint, types, unit tests, and Go race checks.
pwsh ./scripts/ci.ps1 -WithRace

# Real PostgreSQL/Kafka integration; serializes shared database fixtures.
pwsh ./scripts/ci.ps1 -WithServices -WithRace

# Verify committed fault traces against their durable snapshots, offline.
pwsh ./scripts/m5-archive-check.ps1

# Mutation gate; point this at a disposable migrated database.
$env:DURABLE_MUTATION_DATABASE_URL = "postgresql://..."
pwsh ./scripts/mutation-gate.ps1
```

Service-mode CI temporarily stops runtime/worker services to isolate fixtures
and restores them afterward; run it in an isolated development environment.
These commands make no paid model calls. Add `-WithM5` to service-mode CI only
when intentionally rerunning the live fault campaign.

For clean-source, fresh-volume reproduction and restart checks, use the
bootstrap commands above. Ordinary stop/resume preserves data:

```powershell
docker compose --env-file .env -f deploy/local/compose.yaml down
docker compose --env-file .env -f deploy/local/compose.yaml up -d --wait
```

Adding `--volumes` to `down` permanently deletes local dependency data.

## Operating limits

The single-host Compose and kind deployments share PostgreSQL and Kafka
with the application. The default demo runs pure activities. Local development
Compose exposes an unauthenticated public API. The v0.2.0 release profile
enables JWT authentication and namespace authorization. Its quickstart uses
a test-only TokenReview fixture.
[Release Compose profile](deploy/j8/compose.yaml) ·
[Release quickstart](#quickstart-linuxamd64) ·
[Measured boundaries and known limitations](DESIGN.md#known-limitations).
