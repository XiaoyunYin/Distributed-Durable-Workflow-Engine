# API

The runtime serves these versioned routes when `DATABASE_URL` is configured.
It has two modes:

- **Authenticated mode (opt-in, `RUNTIME_PUBLIC_API_AUTH=1`).** Routes are
  split across listeners. The public listener accepts tenant RS256 JWTs
  verified against a local JWKS, with exact issuer and audience and required
  `sub`, `namespace` and `exp` claims, and authorizes each request against the
  token's namespace. The approver of a decision is the token subject, and
  self-approval is denied. Operator and worker-control routes are served on
  private listeners that require Kubernetes TokenReview identity, and the
  demand route uses a dedicated bearer token. A wrong or missing credential
  returns `401` before any body handling or storage access. A hosted
  qualification passed all 389 registered controls.
  [Authentication results](../experiments/portfolio/public-api-auth/46307787503/results.md)
  · [Protocol and route matrix](../experiments/portfolio/public-api-auth/protocol.md)
- **Local development mode (the default; switch unset or `0`).** There is no
  authentication. The standalone runtime binds to `127.0.0.1` by default and
  the local Compose ports are published only on localhost. Do not expose
  this mode to an untrusted network.

- `POST /v1/workflows` submits a workflow. The server canonicalizes and hashes
  the execution-defining submission `{definition_id, definition_version,
  initial_node_id, initial_input, payload}`; `namespace` plus
  `submission_key` is the idempotency scope. `workflow_id` and `actor_id` are
  transport/audit fields and are not part of that identity.
- `GET /v1/workflows/{workflow_id}` returns status and accepts optional
  `expected_revision` for a stale-read check.
- `GET /v1/workflows/{workflow_id}/history` returns ordered transition history.
  `after_revision` is a cursor and `limit` is 1–1000 (default 100).

The worker control seam is:

- `POST /v1/worker-deliveries` records a Kafka task delivery before its broker
  offset is committed. Fields: `event_id`, `event_type`, `schema_version`,
  `topic`, `partition`, `offset`, and base64 `payload` (raw bytes, including
  malformed JSON). The response gives `disposition`, `commit_offset`,
  `next_offset`, and an optional authoritative `task`. Invalid/unknown records
  become durable poison obligations, not executable tasks. The runtime worker
  group is `runtime-workers-v1`; do not use this endpoint for a different group.
  Input, activity version, and current attempt come from PostgreSQL after the
  broker identity/payload has been matched against the outbox.

- `POST /v1/workflows/{workflow_id}/nodes/{node_id}/iterations/{iteration}/claim`
  with `worker_id`, `request_id`, and optional `attempt_lease_ms` and
  `expected_attempt`. Kafka workers must supply the delivered attempt number:
  a delayed delivery must not claim a replacement attempt. Omission is retained
  for the direct development control seam.
- `POST .../heartbeat` with `attempt_number`, `claim_token`, and optional
  `extension_ms`.
- `POST .../result` with `attempt_number`, `claim_token`, `attempt_state`, and
  `payload`, and optional `event_type`; it returns the durable result receipt. An
  omitted event type is normalized to the publishable `activity.result` event.
  An explicit unsupported event type is rejected with `422 INVALID_EVENT_TYPE`.
Claim retries reuse
  `request_id`; result retries reuse the attempt number and token.

M4 approval/cancellation control is lease-fenced:

- `POST /v1/workflows/{workflow_id}/nodes/{node_id}/iterations/{iteration}/approval`
  creates an exact canonical proposal, including the target resource and the
  state/arguments to apply, while the scheduler holds the lease.
- `POST /v1/approvals/{intent_id}/decision` records an approver decision for
  the exact proposal hash. In authenticated mode the approver is the
  tenant token's subject. In local development mode the approver identity is
  taken from the request, so that mode must stay on localhost.
- `POST /v1/approvals/{intent_id}/apply` lets the lease owner apply an approved
  proposal and issue a bounded dispatch grant for one stable logical effect
  key. The effect service rejects a mutation without that exact grant.
- `POST /v1/workflows/{workflow_id}/cancel-request` records a client intent;
  `POST /v1/cancellations/{request_id}/apply` lets the lease owner apply it or
  mark it best-effort after a grant has already been issued.

The create-approval, apply-approval, and apply-cancellation requests carry the
lease reference returned by the scheduler's acquisition. For example:

```json
{"partition_id":2,"owner_id":"bb828395-1cf3-49fd-bbb3-054a93111695","epoch":4,"lease_nonce":"57fff958-feda-4c33-83aa-7b5daa7d90cb"}
```

Preserve the reference across retries and queued work. A missing or malformed
`lease_nonce` returns `400 INVALID_REQUEST`. A well-formed reference for a
different lifetime or an expired lease returns `409 STALE_LEASE`.

Migration 000027 requires a coordinated writer upgrade. Quiesce lease-bearing
API traffic and schedulers, drain their transactions, and prevent old binaries
from reconnecting. The migration clears held partition leases and returns
claimed wakeups to pending while preserving the epoch and worker claims.
Before starting upgraded writers, verify the ledger on the active writer and
WAL replay on every eligible failover candidate. Each scheduler must acquire
a new lease. A rollback to a writer that ignores the nonce requires the same
quiesced cutover and reopens the fencing gap.

Approval decisions are idempotent only when the intent, proposal hash,
approver, and decision match. Changed, expired, or duplicate conflicting
decisions are rejected. A grant is not an effect receipt: the cooperating
effect ledger still validates its stable key, approved target resource,
canonical argument hash, grant scope, and resource fence before applying a
mutation. The first successful application consumes the grant as `DISPATCHED`;
a retry may return the same receipt but cannot change the resource or
arguments.

Unknown non-cooperating outcomes are never retried automatically. An operator
must attach independently verified receipt evidence or explicitly abandon the
unknown outcome; both choices are actor-attributed in the effect-resolution
audit ledger.

The claim/heartbeat/result routes remain the authoritative control seam; the
delivery route connects the local Kafka worker to the durable inbox. In
authenticated mode they are served only on the private worker-control
listener behind TokenReview. In local development mode they are
unauthenticated and accept a caller-declared `worker_id`, so that mode must
not be exposed to an untrusted network.

If a response is lost after commit, retry the same execution-defining
submission and idempotency key. The API returns the existing workflow with
`created: false`. A changed execution-defining field returns `409
PAYLOAD_CONFLICT`; an unknown definition returns `404 DEFINITION_NOT_FOUND`;
an undeclared initial node returns `422 UNKNOWN_INITIAL_NODE`; and a reused
`workflow_id` returns `409 WORKFLOW_ID_CONFLICT`. Unknown workflows return
`404 NOT_FOUND`; a stale revision or cursor returns `409 STALE_REVISION`.
Database connection failures return `503 DATABASE_UNAVAILABLE`.

JSON object keys must be unique; duplicate keys are rejected. Canonicalization
sorts object keys, while JSON number spellings remain distinct (`1` and `1.0`)
because the decoder preserves their lexical form. The stored hash is prefixed
`sub-v1:`; a future canonicalization change must use a new version prefix.

A `503 DATABASE_UNAVAILABLE` response means the request did not receive a
definitive database outcome. A connection or commit failure can be ambiguous,
so retry the same execution-defining submission and idempotency key rather than
creating a new workflow identity.

The DUR-006 retention policy is conservative: workflow and transition-history
rows are not automatically pruned by this API, and history remains queryable
for the lifetime of the workflow. Retention/deletion is a later operational
policy and must preserve the documented ambiguous-client lookup behavior.
