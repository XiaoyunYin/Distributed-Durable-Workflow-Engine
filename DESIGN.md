# Workflow engine design

## Problem

A scheduler can lose ownership while still running. A worker can finish an
activity and die before reporting the result. A message can be delivered again
after a consumer restarts. The engine preserves committed workflow progress
across these failures and gives operators a way to resolve uncertain external
actions. It exposes workflow state, attempts, approvals and receipts so recovery
can be checked from durable records.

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

The Go API validates submissions and the scheduler advances versioned workflow
graphs. PostgreSQL owns the workflow, its history and which attempt may commit.
Kafka carries task notices. Workers claim work through the API before executing
it and report outcomes back through that same boundary. The opt-in load-test
namespace sets limits on active workflows and pending outbox records. At the
active-workflow limit, new submissions receive HTTP `429` (`ADMISSION_LIMIT`).
At the pending-outbox limit, they receive HTTP `503` (`BACKPRESSURE`).
Both responses include `Retry-After`. [API error mapping](internal/api/server.go)
· [Admission guard](internal/state/admission.go) · [API test](internal/api/server_test.go).

### Recovery after a worker exits before recording a result

```mermaid
sequenceDiagram
  participant S as Go scheduler
  participant DB as PostgreSQL
  participant R as Outbox relay
  participant K as Kafka
  participant W as Python worker
  participant A as Go API

  S->>DB: Commit attempt, history and outbox row together
  R->>DB: Claim committed outbox row
  R->>K: Publish task notice
  K-->>R: Broker acknowledgement
  R->>DB: Record publication
  K-->>W: Deliver task notice
  W->>A: Register delivery
  A->>DB: Persist inbox disposition
  A-->>W: Return offset acknowledgement decision
  W->>K: Commit offset when authorized
  W->>A: Claim attempt
  A->>DB: Validate attempt and persist claim
  Note over W: Worker exits before recording a result
  S->>DB: Expire claim and commit eligible retry with new outbox row
  R->>K: Publish retry notice
  K-->>W: Deliver to a replacement worker
  W->>A: Register delivery and claim retry
  A->>DB: Persist delivery and retry claim
  W->>W: Execute activity
  W->>A: Submit result with claim token
  A->>DB: Commit result transition and receipt
  A-->>W: Return durable result receipt
```

If the relay stops after publication but before updating the outbox, it can
publish the same notice again. Kafka offsets are acknowledged after durable delivery disposition. If the
worker stops before the result commits, the database still tracks the
attempt and can make eligible work claimable again.
An uncertain external effect takes the reconciliation path. The local Compose
pilot preserves normal and worker-kill traces for pure activity execution.
[Outbox relay](internal/transport/transport.go) ·
[Worker receipt and offset handling](python/workers/kafka_worker.py) ·
[HTTP-to-worker pilot](experiments/m8/dur042-pilot/).

## Design decisions

| Decision | Alternatives and trade-off | Evidence |
| --- | --- | --- |
| **PostgreSQL is the single authority.** Workflow state, history, ownership, claims and the outbox share a transaction boundary. | A broker-led state machine or independent stores for state and dispatch introduce additional coordination. The shared database makes commits inspectable and concentrates availability and contention in PostgreSQL. | [Durable state schema](migrations/000002_durable_state.up.sql) · [Transport schema](migrations/000006_m3_transport.up.sql) |
| **Fence scheduler writes with the lease epoch and per-grant nonce.** Under the partition-row lock, the store matches the owner, epoch and per-grant nonce and checks expiry against the database clock. A new lease lifetime after release, expiry or takeover increments the epoch and creates a fresh per-grant nonce. A live same-owner reacquisition keeps both. Workflow revision and attempt identity also constrain writes. | An asynchronous standby promotion lost a committed takeover, allowing the same owner and epoch to be reissued. The per-grant nonce distinguishes those grants. The transaction-level fence adds database coordination and requires bounded lock waits. | [Lease implementation](internal/state/store.go) · [Promotion rerun](experiments/portfolio/postgres-promotion/j10-lt1-2c5e0e17/results.md) · [Preserved-process network isolation](experiments/portfolio/cloud-recovery/dur049-aws-20260923-full-0adbac0/network-isolation.json) · [Failure case study](experiments/portfolio/recruiter/failure-case-study.md) |
| **Commit a transactional outbox and retain Kafka.** | Publishing directly from the state transaction creates a dual-write gap. Kafka and direct PostgreSQL dispatch can use the same outbox. In the single-host Docker Desktop/WSL2 pure-activity study, direct notification had lower terminal latency than Kafka across three repeats per configuration and 24 measured workflows per repeat. The direct-versus-Kafka comparison of outbox pickup delay was unresolved. Kafka retains task notices for consumers that fall behind, at the cost of running a broker. | [Matched dispatch comparison](experiments/m7/dur035/results.json) · [Task transport](#task-transport) |
| **Use at-least-once delivery with idempotency and reconciliation.** | Broker-level exactly-once processing cannot atomically include an arbitrary external API. Stable claim, receipt and effect identities limit duplicate application at cooperating boundaries. Ambiguous effects need durable reconciliation and may pause progress. | [Worker tests](tests/test_kafka_worker.py) · [Effect and approval schema](migrations/000010_m4_recovery_effects_approvals.up.sql) |
| **Interpret declarative graphs with pinned versions.** | Deterministic code replay lets authors express workflows in a general-purpose language. A graph interpreter makes the allowed transitions explicit and persists the state needed for recovery. Authors work within the interpreter's node types and retain compatible activity implementations. | [Graph persistence](internal/state/graph.go) · [Versioned workflow schema](migrations/000002_durable_state.up.sql) |
| **Bind approval to the exact proposed effect.** | A coarse approval flag leaves room for a changed resource, changed arguments or a later workflow revision to inherit permission. The grant binds the approved identity and canonical arguments, adding validation, persistence and an audit trail. | [Grant binding schema](migrations/000013_m4_effect_grant_binding.up.sql) · [PostgreSQL integration tests](internal/incident/production_integration_test.go) |
| **Check durable evidence independently and test the checks with mutations.** | Reusing production validation as the oracle can reproduce its mistakes. A separate checker and a small reference model add maintenance and require complete evidence. Selected mutations establish whether the gate detects specific broken guards. | [Invariant checker](internal/invariants/checker.go) · [Reference model](internal/reference/model.go) · [Mutation manifest](mutations/manifest.json) |

### Task transport

The Kafka task path can publish ahead of its consumers and retain notices in
the broker. The PostgreSQL-only task path keeps the task backlog in the
outbox and waits for a durable claim or duplicate disposition for each
handoff. Both paths use Kafka for events.

Reconciled drain measures the time from the consumer restart command to the
last durable change required to verify that the workflow and transport
backlogs drained, including durable consumer progress on the Kafka task path.
The endpoint qualifies after 30 continuous seconds of quiet within a 600 s
deadline. Reconciled drain took 23.93–30.65 s via Kafka and 55.92–72.00 s via
PostgreSQL-only task dispatch. The comparison used three paired tests that
acknowledged a task only after a durable claim or durable duplicate disposition,
using a test-only acknowledgment mode. Each pair ran on its own GitHub-hosted
runner with single-node kind and fixed consumer slots, with about 290
unclaimed attempts at restart after a 150 s consumer outage at 2.00 pure
workflows/s. The first durable progress comparison was unresolved. The
comparison measures the complete task paths as configured
and does not isolate retention's share. Drain timing includes pod startup,
resumption of consumer lanes and the interaction between relay publication
and consumer claims.
[Backlog-recovery results](experiments/portfolio/backlog-recovery/j6-v1/results.md) ·
[Drain protocol](experiments/portfolio/backlog-recovery/protocol.md).

PostgreSQL also stores a dead-letter-style quarantine for malformed or
unmatched broker records. The transaction stores the record and reason and
advances the contiguous consumer watermark, allowing the worker to
acknowledge the poison record without creating executable work.
[Delivery endpoint](internal/api/delivery.go) ·
[Quarantine implementation](internal/state/m3.go) ·
[Transport integration test](internal/state/m3_integration_test.go).

### Identity and deployment compatibility

Local development Compose exposes an unauthenticated public API. The v0.2.0
release profile enables JWT authentication and namespace authorization. The
API derives the actor and namespace access from the authenticated identity.
Worker control uses Kubernetes TokenReview for projected service account
tokens. The hosted API qualification exercised that Kubernetes identity
boundary on single-node kind. The release quickstart uses a test-only
TokenReview fixture.
[Public API authentication](internal/api/public_auth.go) ·
[Release Compose profile](deploy/j8/compose.yaml) ·
[Worker TokenReview](internal/k6auth/tokenreview.go) ·
[Hosted qualification](experiments/portfolio/public-api-auth/46307787503/results.md) ·
[Release quickstart](deploy/j8/README.md#release-compose-quickstart-on-linuxamd64).

The deployment compatibility check requires parity between the candidate runtime and
worker activity registries. It checks every pinned definition referenced by
nonterminal work, including future nodes and paused workflows. The deployment
procedure must freeze submissions through the check and rollout. Fresh kind
installs run migration and compatibility jobs before enabling public
submissions. [Compatibility implementation](internal/state/registry.go) ·
[Compatibility evidence](experiments/portfolio/k8s-recovery/k2-prerequisites-v1/demand-registry-k2b.md#registry-compatibility) ·
[Kind deployment](deploy/k8s/README.md).

### Retry budgets

The v0.2.0 profile enables the timeout replacement policy for expired claimed
pure or cooperating attempts. Replacement consumes a durable per-node-iteration
allowance separate from reported-failure retries. Both paths use the same
absolute deadline. Exhaustion or deadline expiry stops replacement and records
the failure reason in workflow history. Unclaimed redispatch and uncertain
non-cooperating effects follow their existing paths.
[Timeout policy and validation](experiments/portfolio/timeout-retry-policy/protocol.md) ·
[Release profile](experiments/portfolio/release-verification/v0.2.0/results.md) ·
[Timeout implementation](internal/state/timeout_retry.go).

The recorded-provider study uses a separate opt-in call budget. It reserves
calls durably before invoking the provider and carries the reservations across
worker restarts. Its retry timing honors the recorded `Retry-After` minimum.
[Provider state](internal/state/j4_provider.go) ·
[Recorded-provider results](experiments/portfolio/recorded-llm-recovery/j4-46849750378-1/results.md#b2-provider-resilience-cells-opt-in-policy-on).

### Release pipeline

The pipeline builds both stock images once, produces SBOMs and scans, and
records artifact hashes. A separate scan review maps policy decisions to the
recorded scan findings. Before publication, the release workflow checks the
recorded release approval against the candidate commit and the exact build
and scan review artifacts. It promotes the same image bytes and checks the
published digests with the cold quickstart and API contract checks before
publishing the tag and assets.
[Release workflow](.github/workflows/j8.yml) ·
[Release approval implementation](internal/j8release/grant.go) ·
[Release results](experiments/portfolio/release-verification/v0.2.0/results.md).

The release workflow uses Sigstore to sign a custom in-toto attestation for
each image digest. Its predicate records the earlier build and the release
workflow's verification and promotion of those bytes. The predicate type is
specific to this project and distinct from the SLSA provenance predicate.
[Release attestation protocol](experiments/portfolio/release-verification/protocol.md#sealed-build-attestation).

## Build versus buy

This project keeps the transaction, transport and checker visible for controlled
failure studies. The operating and migration implications below follow from the
documented execution models.

| Platform | Replay and versioning | Effect semantics | Operating burden and lock-in | Sources |
| --- | --- | --- | --- | --- |
| This engine | Advances persisted graph state with a pinned definition and activity versions. | At-least-once dispatch, durable claims and receipts, approval-bound effects and reconciliation for unknown outcomes. | Operate the API, schedulers, workers, PostgreSQL and Kafka. Migration requires translating the graph, state and effect contracts. | [Engine](internal/engine/engine.go) · [Worker](python/workers/kafka_worker.py) |
| Temporal | Deterministically replays workflow code from event history. Worker Deployment Versioning can pin executions to a worker version. | Completed activity results are reused in replay. An activity with an unrecorded completion can retry, so external effects need idempotency. | Use Temporal Cloud or operate a Temporal Service. In both cases deploy workers and maintain Temporal SDK and replay compatibility. | [Workflows](https://docs.temporal.io/workflows) · [Worker versioning](https://docs.temporal.io/best-practices/worker) · [Activities](https://docs.temporal.io/activity-definition) |
| DBOS | Re-enters workflow code and reuses recorded step results. Recovery selects an executor running the workflow's application version. | Unfinished steps may retry. DBOS transactions have exactly-once commit semantics within the database boundary. External calls in retried steps need application-level idempotency. | Operate the application and its system database. Conductor coordinates distributed recovery. Migration requires adapting SDK annotations and system state. | [Workflow semantics](https://docs.dbos.dev/python/tutorials/workflow-tutorial) · [Recovery](https://docs.dbos.dev/production/workflow-recovery) |
| Restate | Replays a durable invocation journal. In-flight invocations are pinned to their registered service deployment. | Journaled results and SDK calls are reused. An external action inside an unfinished durable step can repeat. | Run the Restate server or use Restate Cloud and deploy service handlers. The SDK, invocation journal and deployment registration are migration boundaries. | [Journal semantics](https://restate.dev/blog/every-system-is-a-log-avoiding-coordination-in-distributed-applications) · [Versioning](https://docs.restate.dev/services/versioning) · [Hosting options](https://restate.dev/pricing) |
| AWS Step Functions | Interprets Amazon States Language. Published versions are immutable snapshots and aliases route new starts. | AWS documents exactly-once Standard workflow execution, at-least-once asynchronous Express and at-most-once synchronous Express. Configured retries and external integrations still have their own effect contracts. | AWS operates the service. Applications depend on AWS integration, IAM and state-machine APIs. | [Workflow types](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html) · [Versions and aliases](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-cd-aliasing-versioning.html) |

## How correctness is checked

The checker reads persisted history, state and effect evidence to test invariants
such as stale ownership, lost accepted work and duplicate accepted results.
Named crash boundaries put the engine into states a happy-path test rarely
reaches. The reference model and Go fuzz targets exercise transitions and
parsers. The mutation gate requires a healthy baseline and the expected
contract-specific failure after an injected change. [Named fault results](experiments/m5/f01-f11-results.json)
· [Reference model](internal/reference/model.go) · [Mutation gate](mutations/README.md).

The README lists the release's mutation-gate executions, the final manifest
count, and the earlier test inventory and mutation snapshots.
[Correctness evidence](README.md#correctness-evidence).

The Kubernetes lifecycle checker uses durable evidence and observed
interventions to evaluate the exercised scenarios. On single-node kind on one
GitHub-hosted runner per job, aggregate safety checks recorded zero lost or
duplicated submissions among 118,038 accepted, and zero stale result commits.
160 of 161 episodes passed. One retained invalid episode with censored
evidence prevents a complete campaign verdict.
[Kubernetes lifecycle report](experiments/portfolio/k8s-recovery/k4-v1/acceptance/results.md) ·
[Episode data](experiments/portfolio/k8s-recovery/k4-v1/acceptance/k4-summary.json).

## Incident-investigation prototype

A separate Python prototype evaluates retrieval-grounded incident diagnosis.
The held-out hybrid retrieval arm in one synthetic study made one
provider call for each of 60 cases. Mean model cost was about $0.0002 per
case, with 2.335 s median provider latency measured by the scorer. The
reported latency covers the remote provider call as timed by the scorer.
The report gives per-unit wall time separately and does not specify scorer
host hardware. The study's $25 model-spend cap reserves estimated spend
before calls and rejects a reservation that would exceed the cap.
[Cost and latency report](experiments/m8/dur056-solvable-agent-study/gate-b-results-run-001-20260929.md#per-run-telemetry-and-spend)
· [Budget enforcement](python/incident_agent/dur056_budget.py) ·
[Budget tests](tests/test_dur056_budget.py).

## Known limitations

- The measured kind deployment uses PostgreSQL and Kafka outside the cluster
  on the same GitHub-hosted runner as its single kind node. The database and
  broker share the host's resources with the pods. Lifecycle interventions
  cover process and container faults and voluntary eviction.
  [Kubernetes lifecycle report](experiments/portfolio/k8s-recovery/k4-v1/acceptance/results.md#limitations) ·
  [Kind package](deploy/k8s/README.md) · [Deployment resources](deploy/k8s/base/resources.yaml).
- The kind package includes a KEDA ScaledObject. The smoke test exercised
  authenticated demand polling with scaling paused. Autoscaling behavior
  was not measured.
  By default, the runtime exports Prometheus counters and gauges. Relay stage
  latency histograms are opt-in. [KEDA configuration](deploy/k8s/base/resources.yaml)
  · [Kind smoke test](experiments/portfolio/k8s-recovery/k3-smoke-v1/42031189823/manifest.json)
  · [Metrics implementation](internal/telemetry/metrics.go) · [Runtime switches](deploy/runtime-switches.json#L53-L60).
- The default demo runs pure activities. Approval and effect tests use
  simulated actions. The Python incident agent remains a separate prototype.
  A live model call running as a crash-resumable activity on the Go engine is not
  built. [Default deployment](deploy/local/compose.yaml) ·
  [Approval and effect integration test](internal/incident/production_integration_test.go) ·
  [Prototype evidence](experiments/m8/dur056-solvable-agent-study/README.md).
