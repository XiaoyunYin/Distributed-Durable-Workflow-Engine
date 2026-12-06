# J6 Kafka versus PostgreSQL-only backlog recovery protocol

Slice 0 draft for Claude's review, 2026-11-30. This revision applies the
Round 868 decisions to the Sonnet builder's Round 865 draft. Registration
base `eb15377`. There are no J6 observations. Build, qualification and
measurement each require Claude's review of this protocol and the exact
candidate. Items marked `TBD-by-Claude-review`
depend on J9a results or the exact candidate head and are listed in
[Open items](#open-items-tbd-by-claude-review). Where this protocol says
"J2 rule", use the cited [J2 protocol](../load-envelope/protocol.md) with
the J6 requirements below. The repaired relay loop is registered in
[J9a's protocol](../relay-throughput/protocol.md).

## Question, claim and outcome classes

**Question.** After a witnessed consumer outage with submissions
continuing, how does recovery with the Kafka task path compare with the
PostgreSQL-only task transport? Both use fixed consumer slots, matched
dequeue discipline, claim-before-acknowledgment and the repaired relay loop.
Kafka remains healthy for events in both arms. The results describe the
two task paths as built, including their different coupling between relay
publication and consumer claims (D2).

**Primary metrics, per arm and repeat.** Measured from the witnessed
restart command `R_cmd`, in database-clock time with the J2 bracket
uncertainty `u`.

- `M1` first durable progress: the first committed accepted claim of a
  backlog attempt from the checked restart snapshot, bounded by the D5
  claim witness. Report the first accepted result receipt beside it.
- `M2` reconciled drain: from `R_cmd` to the last durable change needed
  for the checked workflow and transport drain, including
  durable consumer progress in arm `K`. The endpoint qualifies after
  30 continuous seconds of quiet within the 600 s deadline (see
  [Drain and reconciliation](#drain-and-reconciliation)).

Secondary and structural measures are in
[Measurements at restart](#measurements-at-restart). Duplicate receipts
and lost identities are integrity outcomes, not performance metrics.

**Outcome classes.** Preserve every proved integrity failure first and
also report invalid and unperformed cells with reasons. A timing class
requires valid evidence from all three outage pairs, both control pairs,
qualification, the independent checker and every equivalence check. Each
metric needs three finite paired observations. Report a valid censored
drain for `M2` and keep any independently eligible `M1` observations.

| Class | Condition | Permitted public sentence |
| --- | --- | --- |
| `INTEGRITY_FAILURE` | Proved duplicate or invalid accepted receipt, loss of an accepted identity, second accepted claim of one attempt, or acknowledgment ahead of a durable claim or duplicate disposition. | “The independent checker or J6 verifier found [count and identity-level finding] in the [arm and cell].” Withhold the campaign timing claim even if the stop leaves later cells unperformed. |
| `INVALID_OR_INCOMPLETE` | Any required cell invalid or unperformed, or qualification, controls or equivalence failed. | “J6 did not produce a valid backlog-recovery comparison. [List failed gates and unperformed cells.]” Retain valid measurements as labelled diagnostics. |
| `CENSORED_DRAIN` (`M2`) | A valid checked 600 s deadline expiry in any outage arm. | “Reconciled drain was censored at the 600 s verification deadline in [arms and repeats]. [Report residuals.]” Withhold the `M2` timing class. |
| `KAFKA_FASTER` (per metric) | The upper end of `K`'s across-repeat timing envelope is strictly below the lower end of `P`'s. | “The Kafka task path [first made durable progress / reached reconciled drain] in [a–b] s versus [c–d] s for the PostgreSQL-only task transport, across three paired repeats.” |
| `POSTGRES_FASTER` (per metric) | The upper end of `P`'s envelope is strictly below the lower end of `K`'s. | Same sentence with the arms exchanged. |
| `TIE_OR_NULL` (per metric) | The two timing envelopes overlap or touch. | “There was no resolved difference in [metric] in these three pairs. The ranges were [a–b] s for the Kafka task path and [c–d] s for the PostgreSQL-only task transport.” |

For an endpoint bracket `[E_lo, E_hi]` and restart bracket
`[R_lo, R_hi]`, use `[E_lo − R_hi, E_hi − R_lo]`, intersected with
nonnegative durations where event order is independently established.
Retain raw brackets and the J2 `u`. Each envelope spans the smallest
lower bound and largest upper bound over that arm's three repeats. Publish
all three paired `K − P` differences with bounds `[K_lo − P_hi,
K_hi − P_lo]`. Complete separation implies the same direction in every
pair. This is a descriptive rule for the observed ranges.

**Structural restart sentence for each reconciled cut.** “At restart the
Kafka task path showed [a] unpublished task outbox rows and [b] unread
Kafka task notices, covering [c] distinct unclaimed attempts. The
PostgreSQL-only task transport showed [d] unpublished task outbox rows and
[e] unread notices, covering [f] distinct unclaimed attempts.” Include
the offset bracket, crossing notices and any overlap between the counts.
These counts show where retention placed backlog. The timing comparison
covers the complete task paths, so it does not isolate retention's share
of any timing difference.

**Never claimed.** Kafka durability or availability, broker failure
(B5's separate registration is below), HA, production recovery or
capacity, exactly-once delivery or effects, any outage length or rate other
than the registered one, shipped-worker recovery, retention expiry,
non-pure activities, external side effects, a general
statement that either transport is better, or a PostgreSQL-only
deployment (Kafka stays deployed for event-class rows in both arms, see
[D2](#registered-design-decisions)).

## Scope boundary with B5

PLAN's B5 (three-broker Kafka outage drill) keeps its evidence in this
file and under `<campaign-id>/broker-kill/`. This registration covers J6
only. B5's engine-relay settings, controller topology, probe cadence,
deadlines and controls are registered by a separate reviewed append-only
amendment to this file before any B5 build. B5 reuses J6's durable workflow
reconciliation and independent witnesses. Nothing here constrains B5's
numbers, and the `broker-kill/` evidence directory is reserved.

## Population, workload and seeds

- **Workload.** One pure activity per workflow, `pure.echo/v1`, using a
  new `pure` arm of the J2 sender and plan that selects `pure.echo` for
  every arrival ([W1](#build-work-items)). The input is
  `{"run_id": ..., "sequence": i}` and the expected output is that input,
  as in J2. Admission shedding stays disabled and the J2 no-shedding
  verification applies. No external side effect exists, so no effect
  claim.
- **Rate and size.** Select one `(R, O)` with the frozen grid below.
  Open-loop arrivals use J2's absolute monotonic deadlines
  ([`Offset(i, rate)`](../../../internal/dur053/load.go)), with 16 in
  flight, a 10 s request deadline, and zero queue or catch-up.
- **Outage population per arm.** Schedule the kill for 60 s and the
  restart for `60 s + O` from the same run origin. The plan has
  `ceil(60 × R)` warm-up slots and exactly 300 slots in the scheduled
  outage window on the same absolute grid. Stop releasing sends at the
  scheduled restart deadline and reconcile all in-flight requests,
  including commits after the restart snapshot.
- **Backlog floor.** At the restart snapshot an arm must hold at least 200
  distinct accepted attempt identities that are `DISPATCHABLE` with no
  durable claim. Otherwise that arm is invalid
  (`BACKLOG_BELOW_FLOOR`) and so is its pair. The residual from before
  the kill (accepted and non-terminal at `T_k`) must not exceed 10 identities
  (5% of the floor) or the arm is invalid
  (`PRE_OUTAGE_NOT_DRAINED`).
- **No-outage control population.** Use the same population and timeline
  with the cuts at `60 s` and `60 s + O` and no kill.
- **Kill-at-acknowledgment control population.** 300 identities
  (nominal `300 / R` seconds). The harness arms the hook at 30 s. See
  [Controls](#controls).
- **Seeds and identity.** Use `<campaign-id>/<cell>/<pair>` as the source
  of the shared pair workload ID (encode the first 128 bits of its
  SHA-256 as lowercase hex) and derive the seed as the first 31 bits of the
  SHA-256 of the UTF-8 string `<campaign-id>/<cell>/<pair>`, where `<cell>`
  is `outage`, `no-outage`, `kill-at-ack` or `qualification`. The two arms
  of a pair use the workload ID wherever J2 currently uses `RunID` to
  construct workflow IDs, submission keys, definition IDs or payloads
  (including the echo payload's `run_id`). Each arm has its own execution
  ID, absolute origin and fresh state. The execution ID identifies journals,
  infrastructure and artifacts and never enters workload identity or
  payload bytes. Use the same workload namespace after the verified reset.
  Record both IDs, all seed derivations and the planned byte digests before
  dispatch. The campaign ID and derived IDs and seeds bind to the exact
  candidate (TBD-2). [J2 plan generator](../../../internal/dur053/load.go)
- **Comparable obligations.** Outbox inserts generate arm-local event
  IDs. Reconcile each arm's sender journal and map outbox rows to the
  planned workflow and claimable attempt identity
  `(workflow_id, node_id, iteration, attempt_number)`. Compare baseline
  outbox type multisets by workflow after this mapping. EQ8 excludes
  `attempt.redispatch` and rows proven
  by attempt and revision lineage to be additional obligations from
  outcome-dependent retries. Compare the baseline logical obligations
  (including the one accepted result and its consumption) even when a
  retry fulfilled them. At a checked censored cut, compare stages reached
  in both arms and verify and report the outstanding stages by identity
  as residuals. Retain the exempt rows, report the counts, and reconcile
  their identities in each arm. [Outbox insertion](../../../internal/state/store.go)

### Frozen sizing rule

Apply the grid once when J9a closes. Let `S_min` be the minimum unrounded
distinct seeded publications/s of the repaired arm across J9a's three
valid completed seeded pairs. Use each pair's registered numerator and
denominator. J9a's mixed-row fixture runs with workers and scheduling
stopped, so this is a screening bound. A valid gain below 3× is usable.
J6 requires the reviewed repaired mode to be merged.
See [J9a seeded service rate](../relay-throughput/protocol.md#seeded-service-rate).

| Order | `R` (workflows/s) | `O` (s) | `ceil(O / 30 s)` | Screening demand (rows/s) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2.00 | 150 | 5 | 22 |
| 2 | 1.50 | 200 | 7 | 19.5 |
| 3 | 1.25 | 240 | 8 | 17.5 |
| 4 | 1.00 | 300 | 10 | 16 |
| 5 | 0.75 | 400 | 14 | 15 |

The screen budgets six baseline rows per workflow using the J9a fixture
plus `ceil(O / 30 s)` redispatches per attempt for the half-open outage
window, allowing a carry-in attempt to be due at its start. Use the first
row for which `R × (6 + ceil(O / 30 s)) ≤ 0.6 × S_min`. Compute the
comparison at full precision and round up only the redispatch allowance.
For scheduling, compute each absolute `Offset(i, R)` once with the J2
truncation to nanoseconds. Every grid row has integral `60 × R` and
`R × O = 300`, so warm-up and outage fall on slot boundaries. Archive the
inputs and calculations. If three valid completed repaired rates are
unavailable or no row qualifies, stop with qualification and measurement
unperformed. The selected row is TBD-1. Both arms must then demonstrate
the warm-up residual and restart floor in full-size qualification.

### Amendment 1 (2026-12-03, before any J6 observation)

J9a [closed without a complete valid campaign](../relay-throughput/j9a-q8-799d53f2/results.md#closure).
Use the minimum unrounded distinct seeded publications/s of the repaired
arm across exactly three individually valid, completed seeded pairs with
committed records: `j9a-q3-60f049e2` pairs 2 and 3 and
`j9a-q4-7bf9b515` pair 3. Use each pair's registered numerator and
denominator from its committed results and verdict-derived report. Exclude
q6 because this repository holds no q6 results record.

The rule provides a screening bound. The selected row must still pass
full-size qualification in both arms, including the unchanged warm-up
residual and restart floor. The rest of the sizing rule still applies,
including the requirement to stop unperformed if any of the three rates
is unavailable or no row qualifies.

## Arms and equivalence

The treatment is the path from a committed task outbox row to a worker's
durable claim and acknowledgment. Both arms use the repaired relay mode,
the same workers, and the same claim API.

| | Kafka arm `K` | PostgreSQL-only arm `P` |
| --- | --- | --- |
| Task-class rows | The task relay publishes each row synchronously to Kafka (`acks=all`). A broker acknowledgment allows outbox finalisation. | The task relay delivers each row synchronously to the slot that owns its lane. A durable claim or duplicate disposition with D5 proof allows outbox finalisation. |
| Consumer ack | Offset commit, issued only after the durable claim commits or a durable duplicate disposition. | The relay's finalisation of the outbox row, issued only after the same events. |
| Backlog during outage | Successful publications accumulate as unread Kafka notices. Unpublished task rows can also remain. | Undelivered rows stay `PENDING`/`CLAIMED`; the task backlog lives in the outbox. |
| Event-class rows | Event relay to the Kafka events topic. | Same. |

### Registered design decisions

- **D1 One code path.** Both task relays are `transport.Relay` with
  `FullBatchLoop` selected by `RUNTIME_RELAY_FULL_BATCH_LOOP=1` and the
  J9a defaults: batch size 10, poll interval 1 s, retry backoff 1 s, claim
  lease 60 s, batch selection by `created_at, event_id`, PostgreSQL NOTIFY
  on `durable_agent_outbox` plus the poll ticker, per-row synchronous
  publication, and the J9a stop policy
  (continue only after `err == nil && Claimed == BatchSize && Failed == 0`,
  checking cancellation and drain between passes). Arm `P` supplies a
  different `transport.Broker`, so the claim, durable publication start,
  finalisation and loop code are shared. Sort each J6 task batch by
  `(created_at, event_id)` before publication in both arms. The SQL orders
  batch selection, and `UPDATE ... RETURNING` leaves row order unspecified.
  The DUR-035 dispatcher claims 32 rows and can finalise on enqueue
  before a worker claims. [Relay](../../../internal/transport/transport.go) ·
  [Wakeup loop](../../../internal/transport/relay_wakeup.go) ·
  [Outbox claim](../../../internal/state/m3.go) ·
  [DUR-035 dispatcher](../../../cmd/dur035-dispatch/main.go)
- **D2 Ablation on the task path only.** Event-class rows (every outbox
  row that is not `attempt.dispatch` or `attempt.redispatch`) go through a
  second relay instance with the same settings to the Kafka events topic in
  both arms. Keep Kafka healthy and preserve the scheduler's event wake
  path without sharing task publication retries. Use the term
  **PostgreSQL-only task transport** for `P`. Its relay waits for a durable
  claim or duplicate disposition before a successful handoff and can only
  publish one row at a time. `K` waits for each broker acknowledgment and
  can publish ahead of its four consumers. Attribute timing differences to
  these two task paths as built. The restart counts describe backlog
  placement. [Relay](../../../internal/transport/transport.go) ·
  [Event ingestor](../../../cmd/runtime/scheduler.go)
- **D3 Ack after durable claim in both arms.** The production Kafka
  worker's `handle_delivery` commits the offset after durable inbox
  disposition, then invokes `ActivityRunner.run_task`, which calls claim.
  A crash in that window can advance the original offset while the attempt
  remains unclaimed. The scheduler can recover it by redispatch after the
  dispatch lease expires, on a different timeline. J6 uses an opt-in mode
  outside the K profiles: receive, commit `ClaimAttempt` (leaving the
  attempt `CLAIMED` with a persisted token) or obtain a durable duplicate
  disposition, acknowledge with D5 proof, then execute a new claim. In
  `P`, outbox finalisation is the acknowledgment, so the slot waits for
  finalisation confirmation before executing. Each public result discloses
  claim-before-acknowledgment and is limited to these two registered arms.
  [Kafka worker](../../../python/workers/kafka_worker.py) ·
  [Activity runner](../../../python/workers/runner.py) ·
  [Claim and timeout transactions](../../../internal/state/store.go)
- **D4 Redispatch handling.** `attempt.dispatch` and `attempt.redispatch`
  are the same notice class carrying one attempt identity. A claim presents
  `ExpectedAttempt`. The first accepted claim wins. For a later notice the
  consumer makes a durable read and dispositions it as
  `DUPLICATE_ALREADY_CLAIMED` (that attempt number is `CLAIMED` or terminal)
  or `STALE_SUPERSEDED` (a later attempt number is current), then acks. Any
  other failure leaves the notice unacknowledged for retry. A notice never
  produces a second claim, and every disposition is journaled with notice
  ID, row type, lane or offset and time. Keep `RUNTIME_TIMEOUT_RETRY_POLICY`
  unset. `RuntimeWork` scans `engine.workflow_executions` in the run
  namespace for `workflow_id > cursor`, ordered by `workflow_id`, in pages
  of 100. It selects `RUNNABLE`, `WAITING_ACTIVITY` and `WAITING_TIMER`
  workflows and workflows with unconsumed wakeups or pending cancellations.
  The query's K6-only `WAITING_APPROVAL` branch is disabled. Advance the
  cursor for each visited ID, reset to empty on a short page, and scan
  after the 500 ms ticker or the Kafka event-ingestor wake signal. Pin the
  5 s per-query and per-workflow iteration timeouts and the 15 s scheduler
  ownership lease. For a current `DISPATCHABLE` attempt with an expired
  `heartbeat_deadline` on the DB clock, `TimeoutAttempt` checks ownership,
  revision and deadline, renews the 30 s dispatch lease and emits
  `attempt.redispatch` for the same attempt. The consumer claim lease is
  60 s with a 5 s activity heartbeat in both arms. [Repair query](../../../internal/state/runtime.go) ·
  [Paging and wake scheduling](../../../internal/engine/service.go) ·
  [Event wake](../../../cmd/runtime/scheduler.go) ·
  [Timeout selection](../../../internal/engine/engine.go) ·
  [Timeout transaction](../../../internal/state/store.go) ·
  [Worker defaults](../../../python/workers/runner.py)
- **D5 Causal claim and acknowledgment witness.** In the J6 profile,
  append an immutable witness row in the same transaction as each new
  accepted claim, with attempt identity, claim request, token hash,
  worker and a database-clock lower bound sampled after the claim update.
  The independent witness reads committed rows on a separate DB
  connection and brackets visibility on the DB clock. The first positive
  read's upper bound bounds the commit even if the claim response was
  lost. Idempotent claim responses reuse the original record. For `M1`
  use the minimum lower and minimum upper bounds across qualifying
  claims. Archive the reads and retain any unresolved commit brackets.
  For each delivery, the witness must independently observe the matching
  committed claim or, on the duplicate path, read the durable attempt
  state supporting the D4 disposition. It durably journals that observation
  before returning a permit bound to that delivery, disposition, attempt
  and the offset or publication try. The adapter consumes the permit
  before issuing the Kafka commit or authorizing the successful `P`
  return that precedes outbox finalisation. Journal issue and completion
  and check that every durable ack joins back to its permit. Failed or
  ambiguous observation leaves the notice eligible for retry. The proof
  is the independently observed state and the permit's causal chain.
  K4's `finalized_at` is sampled inside the transaction after advisory
  lock `(530004, 1)`. Leave K4 audit capture and K6 capture disabled in
  both arms to exclude their commit-order lock overhead. Include the
  same J6 witness writes, read path, permit overhead and connection
  budget in both arms. [Claim transaction](../../../internal/state/store.go) ·
  [K4 audit trigger](../../../migrations/000021_k4_claim_audit.up.sql)
- **D6 Static lanes and slots.** Use the pinned kafka-go `Hash` balancer
  (v0.4.49 at the base) with the event ID bytes as the key on the ordered
  Kafka partition list `0` through `7`, RF 1. `P` computes that same
  partition for each outbox row using the same pinned implementation.
  Keep the Kafka producer synchronous with `acks=all`, one write attempt
  per relay try and a 10 ms batch timeout.
  Slot `s` owns lanes `2s` and `2s + 1` for `s` in `0..3`, two slots per
  pod. In `K`, assign partitions directly and explicitly seek to the
  last durable committed next offset for each lane (zero on a verified
  fresh topic). Use a run-scoped offset namespace for synchronous manual
  commits without group subscription or join. Witness owners, positions,
  actual reads and commits. In `P`, route each row to its fixed owner.
  Static assignment removes group coordination and likely favors `K`'s
  time to first claim. Fixed slots forgo redistribution if slots return
  unevenly, with uncertain effect on drain. [Kafka producer](../../../internal/transport/transport.go) ·
  [Pinned dependency](../../../go.mod)

### Delivery discipline

Each slot holds one notice from dequeue through acknowledgment and, for a
new claim, through activity completion. It has zero queued or prefetched
deliveries. In `K`, fetch only one assigned lane at a time, rotating the
first probe across its two lanes. Use a minimum fetch size of one byte
and a broker fetch wait of at most 100 ms. Keep at most one 1 MiB fetch
response buffer per slot, with a 1 MiB maximum task record batch. Dispatch one
record and discard unconsumed bytes before the next fetch. Advance the
durable next offset by one confirmed record at a time. In `P`, bound the
entire synchronous delivery, including connection, claim or duplicate
read, permit and response, to 1 s from `Publish` entry. A busy or missing
slot rejects immediately, with no queue, and a delivery timeout returns
failure without authorizing outbox finalisation. A late durable claim
is reconciled on retry under D4. Both adapters leave unresolved delivery
eligible for retry and disallow a second delivery while a slot is busy.

Trace every pass ID, ordered batch member and publication start and end,
including failures, plus each lane position, slot admission, claim,
disposition, ack and execution boundary. Verify serial relay publication
and in-batch order on both paths and per-lane FIFO as handed off by the
transport (`K` by offset, `P` by serial relay delivery order). Check
occupancy and replay from the traces. A failed publication can be retried
on a later pass. Preserve both tries and check the order of actual
handoffs instead of treating SQL return order as delivery evidence.

### Equivalence gate

Check effective settings before each sender starts. Check the run
properties from traces and persisted evidence after each arm. Both
full-size qualification arms must pass. An unexplained difference stops
the pair as invalid. In `equivalence.json`, the allowed differences are
the registered task broker and consumer adapters, the treatment value of
`RUNTIME_J6_TASK_TRANSPORT` (`kafka` in `K`, `pg` in `P`), arm execution
IDs and arm-local event IDs. Relay-scope values (`task`, `event`) match by
role, and all other switches and effective settings match.

| ID | Check |
| --- | --- |
| EQ1 | One immutable candidate: the same runtime, worker, consumer, checker and sender image digests in both arms, running IDs equal intended, same overlay, schema and migration inventory. |
| EQ2 | D1 settings and trace coverage match by relay role. Record them from the constructed relays. |
| EQ3 | D4 query, paging, wake sources, timeouts and leases match. Pin 16 ownership partitions and match the runtime replica set and resources. |
| EQ4 | Same consumer image, activity, heartbeat and result path, four slots, D4 claim lease and heartbeat, and the same CPU and memory allowances. Verify fixed ownership and resume positions as in D6. |
| EQ5 | Verify real batch and per-lane delivery order, serial relay publication, delivery timeout and slot occupancy using the delivery discipline traces. Recompute the Kafka lane for each ID and match the broker-witnessed partition in `K` and the dispatcher route in `P`. |
| EQ6 | Every acknowledgment has matching D5 causal proof of a committed claim or a durable duplicate disposition. Check the independent witness and durable transport progress in both directions. |
| EQ7 | Redispatch handling equal: both arms use the D4 dispositions and the disposition ledger is complete (every consumed notice has one). Zero second accepted claims. |
| EQ8 | Paired workflow and definition IDs, keys, payload digests, activities and slot offsets match byte for byte. Compare per-workflow baseline outbox type multisets as specified in the workload, exempting `attempt.redispatch` and proven outcome-generated retry rows. |
| EQ9 | Infrastructure equal: same PostgreSQL and Kafka digests and settings, same node and runner class, same limits. Both arms have a healthy Kafka. |
| EQ10 | No cross-path leakage: arm `P` produced zero messages to the task topic (end offsets all zero) and arm `K` made zero direct task deliveries. |
| EQ11 | Instrumentation equal: same witnesses, sampling cadence, stage timings, claim witness and checker in both arms. |

An unseen dispatcher setting is not assumed equal. Record every effective
setting for each arm: relay and scheduler settings above, Kafka topic
partitions, replication factor, retention and `acks`, consumer slot count
and lease, and PostgreSQL durability settings.

## Design

### Measured cells

| Cell | Count | Arm order | Notes |
| --- | ---: | --- | --- |
| Outage pair, repeats 1, 2, 3 | 3 | `K→P`, `P→K`, `K→P` | One job per repeat, both arms serially on its own runner. |
| No-outage pair | 1 | `P→K` | Same timeline with no kill. |
| Kill-at-acknowledgment control pair | 1 | `K→P` | Both arms. |

Recreate the application namespace, PostgreSQL state, Kafka topics,
offset namespace and witnesses between arms, verify the reset and empty
state and record it. Pull and load every image once at job setup so
neither arm pays a cold pull. The campaign uses `kind` with Calico, the
registered runtime replica set and J2's no-shedding submission path.

### Outage procedure

1. Start the sender at the origin. Hold the consumers up for the 60 s
   warm-up.
2. At the 60 s mark issue the hard kill. Record the actual command time
   `T_k`, bracketed on the DB clock. Scale the consumer Deployment to
   zero and delete its pods with zero grace so consumers cannot drain
   gracefully. Leave the relay, dispatcher, scheduler, API, PostgreSQL
   and Kafka running.
3. The kill command is the outage origin. Confirm death independently
   within 5 s of that command. Record the death bracket and the witnessed
   dead duration separately. Confirmation never shifts the sender or the
   restart schedule. Take the warm-up residual at the kill cut, with the
   DB read bracket and crossing identities retained. Require the upper
   bound on its count to be at most 10.
4. Throughout the outage the sender continues. The scheduler continues to
   create attempts and to redispatch unclaimed ones. Relays keep running.
5. Capture the [restart cut](#measurements-at-restart) in the final 5 s
   before the scheduled restart, with consumers confirmed dead. At the
   fixed `60 s + O` deadline issue the restart (scale to two pods). The
   sender's offer window ends on that same deadline. `R_cmd` is the
   controller's actual command send, bracketed by DB-clock reads.
   Issue the command only after the scheduled offer window closes. Both
   commands must be within 1 s of their targets and `R_cmd − T_k` within
   1 s of `O`. A late or unbracketed cut invalidates the arm. Never extend
   the outage for a late cut.
6. Observe through reconciled drain or the 600 s deadline. Record
   `R_ready` when all four slots' ownership and actual reads or delivery
   probes have been witnessed. Both primary clocks start at `R_cmd` and
   include pod startup and lane resumption. Report `R_cmd → R_ready`
   separately. Any slot may resume and claim from `R_cmd` onward.

### Controls

- **No-outage pair.** Same workload, rate, timeline and snapshot marker,
  no kill. Every integrity check and the equivalence gate apply. The pair
  shows each arm's baseline backlog and drain.
- **Kill-at-acknowledgment control.** In each arm, arm a hook 30 s into
  the run that makes the first consumer slot exit when its durable
  `ClaimAttempt` has committed, D5 has witnessed the claim and no ack
  has been issued. Confirm the self-exit independently. Scale consumers
  to zero and kill any survivors, then restart both pods 45 s after that
  kill command. In each arm, witness an unacknowledged durable claim at
  death, then redelivery of its original notice after restart. In `K`,
  read the uncommitted offset again. In `P`, retry the same outbox row
  with a higher `RelayAttempts`. Require the D4 duplicate or superseded
  disposition, timeout of the abandoned claim, completion of a later
  attempt, and exactly one accepted result per workflow. An unwitnessed
  hook or a missing link in that chain invalidates the control. It has
  no backlog floor. [DUR-027 self-exit pattern](../../../cmd/dur027-crash-fixture/main.go)
- **Checker controls (qualification only, on copies).** Withhold one
  accepted workflow's receipt, duplicate one accepted receipt, and hide one
  unread notice (or one unpublished row) from the restart snapshot. Each
  must fail reconciliation by the exact identity. Run a healthy sibling
  replay of each copy.

For both control pairs, start the drain deadline at the end of the
scheduled offer window and require a completed checked drain. The
no-outage cut does not require a backlog floor or `M1` observation.

### Full-size qualification

Run a complete, unmeasured outage pair (`K→P`) on the chosen head and
selected grid row, on one runner, with the registered workload, kill,
restart, deadlines, resets, resources and evidence pipeline. Both arms
must demonstrate a warm-up residual of at most 10, a restart floor of
at least 200, a clean witnessed outage, completed reconciled drain,
integrity, and all equivalence checks. Include the checker controls,
live/offline replay, export and cleanup within budget. A failure stops
measurement. Keep the failed evidence and use the same screened grid
choice for any separately reviewed qualification of a repaired candidate.

### Witnesses

An independent witness process, separate from the controller that issues
the kill and from the engine and consumer components under measurement,
has read-only credentials and its own journal. It records:

- Kubernetes and node runtime: consumer pod UIDs and deletion, container
  IDs, termination and exit codes, and the replacement UIDs and ready
  times. Check termination at the node even if the pod object has gone.
- Broker and adapters: each new pod UID and slot's lane ownership, the
  actual `K` reads by topic/partition/offset/event ID, and each lane's
  durable resume offsets and log end offsets over time. For an empty
  lane, record a witnessed read at its end. In `P`, witness each slot's
  readiness and each lane's probe routing without claiming work.
- PostgreSQL: the durable claims from D5 with worker identities and
  commit brackets, outbox state counts by class, and the
  attempt and workflow states.
- Arm `P`: the dispatcher's delivery outcomes as recorded in
  `engine.outbox_publications` and D5 proof. [Publication ledger schema](../../../migrations/000006_m3_transport.up.sql)

Confirm death from the terminated containers and old pod UIDs within 5 s
of `T_k`. Require zero committed consumer claims in the fixed half-open
interval `[confirmed death, R_cmd)`. Use the independent claim record,
DB-clock brackets and causal start evidence for new slots. A claim proved
inside the interval is `OUTAGE_NOT_CLEAN`. If a bracket crosses a boundary
and the evidence cannot resolve its side, the outage proof is invalid.
`R_ready` requires new ready pod UIDs plus witnessed ownership and reads
or probes for all four slots within 120 s of `R_cmd`. New slots may make
claims as soon as they return after `R_cmd`. Keep the witness within the
registered resource and connection budgets (TBD-4).

## Measurements at restart

Take the cut in one `REPEATABLE READ` PostgreSQL transaction, including
the snapshot identifier and DB-clock bracket for snapshot acquisition.
Read all Kafka task partitions immediately before acquiring the snapshot
and immediately after the transaction, before restarting consumers in the
outage cells. Archive both complete offset vectors, with DB-clock bounds,
earliest retained positions, durable next offsets `C` and log ends `H`.
Consumers remain dead during outage cuts, so `C_before = C_after` is
required. Relays continue publishing.

Read the covered Kafka records with an independent assigned reader that
never commits. The definite unread set is `[C_after, H_before)` per
partition (empty if the endpoints cross in the no-outage control).
The possible unread set is `[C_before, H_after)`. Report the definite
count and the range through the possible count. List boundary records
individually, including publications in `[H_before, H_after)` and reads
covered by any next-offset advance. Join them by Kafka position, event ID
and attempt identity to the snapshot rows, publication tries, disposition
ledger and later exports. Label whether the outbox row was visible at the
snapshot, whether finalisation crossed the snapshot, and whether the
offset crossed the Kafka cut. The relay's broker-ack to outbox-finalisation
gap can place one event ID in both views. Retain those overlaps and count
the union once by attempt. If a crossing is accounted for but its exact
broker visibility at the PostgreSQL cut is unknown, retain it in the range.
Missing offsets, expired records, unexplained crossings or IDs, or offset
regression invalidate the cut. Report counts per arm as rows/notices and
as distinct attempt identities.

| Measure | Definition |
| --- | --- |
| Unpublished outbox rows | Rows in `PENDING` or `CLAIMED`, by class: task (`attempt.dispatch`, `attempt.redispatch`) and event, by type, with oldest age and total `RelayAttempts`. |
| Already-published unread notices | `K` uses the broker offset ranges above, including a notice whose outbox finalisation is still pending. `P` has zero broker task notices. Independently join each `PUBLISHED` task row in `P` to its prior claim or duplicate-disposition permit. A proved premature finalisation is an integrity failure. An unexplained gap in proof invalidates the evidence. |
| Backlog identities | Distinct accepted attempts in `DISPATCHABLE` with no durable claim in the PostgreSQL snapshot. Enforce the floor on that set and retain the identities admitted or scheduled between the cut and restart. |
| Retained-obligation check | For each backlog identity, reconcile its unpublished rows or unread notices. Report any stranded identity, or one represented solely by a boundary notice, separately and follow it through redispatch and closeout. |
| First durable progress | `M1` above, plus the first accepted result receipt. |
| Reconciled drain | `M2` above. |
| Duplicate receipts | Accepted result receipts beyond one per `(workflow, node, iteration)`, and any accepted receipt for a non-current attempt. Expected zero. |
| Redispatch duplicates | By arm: `attempt.redispatch` rows created, notices consumed for an attempt that was already claimed or terminal (`DUPLICATE_ALREADY_CLAIMED`) and superseded (`STALE_SUPERSEDED`), and any second accepted claim (expected zero). |

Also report, labelled secondary: `R_cmd → R_ready`, attempts per workflow,
relay failures and `RelayAttempts` during the outage, relay stage timings
(J9a), Kafka offsets, consumer disposition ledger, resource traces and the
J2 bracket uncertainty `u`.

## Drain and reconciliation

Every accepted work identity and durable receipt is reconciled by the
independent checker: the J2-pinned
[`cmd/dur049-checker`](../../../cmd/dur049-checker/main.go) at
[`checker.lock.json`](../load-envelope/checker.lock.json) (Amendment 3
replaces this pin for J6 with the J6 checker lock and its opt-in J6 mode), live and
offline with identical verdicts, and a separate J6 verifier that joins the
sender journal, the witnesses, the claim witness, the disposition ledger
and checked cuts in both directions. Reconcile planned, sent, acknowledged
and committed keys, final revisions, receipts, payloads and witnessed
invocations. Check for unexpected namespace workflows and resolve
ambiguous submissions from committed state. Apply J2 sender validity,
1 s sampling with a maximum 5 s gap, and bracket uncertainty `u`.

Both arms must have every accepted identity terminal and reconciled, all
outbox rows published, and zero outstanding work or active claims. In
`P`, every task row must have a checked finalisation and D5 disposition.
In `K`, in addition to outbox finalisation, each lane's durable next
offset must reach its witnessed log end. Reconcile every task notice from
the lane's verified starting position through that end, including
duplicate and redispatch notices, to a D4 disposition and D5-backed
commit. Record a stable terminal offset cut bracketing the corresponding
PostgreSQL check. A broker notice whose workflow already finished still
counts toward transport drain.

Once these predicates hold, require 30 continuous seconds of quiet.
Restart quiet on any change to the terminal, receipt, outbox, claim,
disposition or Kafka offset fingerprint. `M2` ends at the last required
durable change of the eventual quiet cut. Use durable timestamps or
brackets from the last checked pre-change and first checked post-change
observations, including the durable Kafka offset commit if it cleared the
last obligation. Quiet validates that endpoint and counts toward the
600 s deadline from `R_cmd`.

If the deadline is reached with complete checked evidence but drain or
quiet is unfinished, record `CENSORED_DRAIN`. Archive the deadline cut and
residual attempt and workflow IDs, outbox row states, claims, unread
positions and IDs, disposition gaps and elapsed quiet. Record which
predicates remain. The 600 s deadline censors verified drain completion,
so it supplies no exact `M2` or inferred `M2` endpoint when only quiet
remains. If no qualifying claim is seen by the checked deadline, report
first progress as unobserved at cutoff and withhold its comparison.
Pending work and unread notices are residuals. A lost identity requires
positive proof, such as a witnessed durable acceptance absent from the
authoritative state under the complete reconciliation checks. Missing
required cutoff evidence makes the arm invalid. Any independently proved
integrity failure survives censoring, invalid cells and a campaign stop.

## Hosted execution

Public GitHub-hosted `ubuntu-24.04` Actions at $0, no AWS, fixture
workload only, a separate J6 namespace, workflow, evidence root,
concurrency group and wall-time ledger outside K3–K7. One runner per job,
single kind node, PostgreSQL and Kafka in sibling containers, workers and
checker colocated.

| Job | Count | Per-job forecast (min) | Per-job hard cap (min) |
| --- | ---: | ---: | ---: |
| Qualification | 1 | 119–127 | 140 |
| Outage pair | 3 | 99–107 | 120 |
| Controls (no-outage pair, kill-at-ack pair) | 1 | 153–169 | 180 |

An arm reserves `A = 8 + ceil((60 + O + 600) / 60) + 5` min for
reset and verification, run and drain, and checked closeout and export.
Use the same allowance for the shorter kill-at-acknowledgment control.
Set aside 30 min for job setup and 15 min for final replay, cleanup and
upload. Add `2 × A` for a pair, `4 × A` for the controls job, or `2 × A`
and 20 min for qualification checks. Across the grid, `A` is 27–31 min
and the forecast is **569–617 runner minutes**, with the unchanged **680
runner-minute** hard cap. Before measurement dispatch and before each arm,
re-forecast using the greater of the registered allowance and any observed
qualification time for each remaining stage, including the full final
reserve. Stop if a cap or other admission condition cannot be met. Cap
compressed evidence at 500 MiB per job and 2,500 MiB total.

**No retries, substitutions or dropped outliers.** The first attempt of
every job is the only measured attempt. Retain a failed first attempt and
its partial evidence. A pair never reruns. A repaired qualification problem
needs a reviewed fix and a newly registered campaign ID before any
measurement repeats. Record unperformed cells with reasons.

**Resources.** Use the J2 runtime, worker and observer requests and limits.
The second relay matches the existing relay (100m CPU / 64Mi requested,
1000m / 256Mi limits) with one replica and zero surge. Keep `P`'s delivery
listener in the existing worker container budget. Give the independent
witness one replica with no surge, 100m / 64Mi requested, 500m / 256Mi
limits, one read-only DB connection and a 2 s statement timeout. Charge
the checker and exporter to the existing J2 allowances. Against J2's
baseline 82 of 100 DB connections including admin reserve, the second
relay adds four and the witness adds one, for 87. Recompute with the
exact candidate's pools, limits, reserves and surges. Verify the rendered
bound and `pg_stat_activity` at runtime (TBD-4).
[J2 resources and budgets](../load-envelope/protocol.md) ·
[Connection budget](../../../deploy/k8s/connection-budget.json)

**Pins and modes.** Pin by digest and reject tag-only references:
runtime, worker, consumer, sender, checker (binary SHA-256 from
`checker.lock.json`), kind node image, PostgreSQL, Kafka (the existing
digest in
[`deploy/k8s/tools.lock.json`](../../../deploy/k8s/tools.lock.json)), and the
harness. Both arms select the repaired relay mode explicitly
(`RUNTIME_RELAY_FULL_BATCH_LOOP=1`, as PLAN §19 requires of every J task
from J9a on, with the J6 profile already permitted in
[`deploy/runtime-switches.json`](../../../deploy/runtime-switches.json)).
Pin task-topic retention at 24 h (`retention.ms=86400000`,
`retention.bytes=-1`, `cleanup.policy=delete`) and the D6 partition and
delivery settings. Keep `RUNTIME_J9A_STAGE_TIMINGS` unset in both arms
and use the shared J6 trace to record the corresponding relay stages.
Record effective modes, schema, overlay and settings from the running
pods, constructed relays and broker.

Register these J6-only opt-ins in `deploy/runtime-switches.json`.

| Switch | J6 value | Unset behavior |
| --- | --- | --- |
| `RUNTIME_J6_TASK_TRANSPORT` | `kafka` or `pg` by arm | Legacy Kafka task path |
| `RUNTIME_J6_RELAY_SCOPE` | `task` or `event` by relay role | Existing unscoped claim |
| `RUNTIME_J6_CLAIM_BEFORE_ACK` | `1` in both arms | Existing worker acknowledgment and claim path, with no J6 witness |

Keep these switches unset outside `J6`. Keep the registered K manifests
byte-identical. Lock and hash the J6 overlay before qualification. Keep
production API routes unchanged and register the J6-only listener and
the additive D5 witness migration in the exact candidate inventory
(TBD-3). A rendered or running mode, route or migration drift fails
closed.

**Stop rules.** Stop before dispatch on missing review, pins,
qualification, equivalence or budget. Stop an arm on `OUTAGE_NOT_CLEAN`,
`BACKLOG_BELOW_FLOOR`, `PRE_OUTAGE_NOT_DRAINED`, an equivalence mismatch,
a sender-validity failure, a clock-bracket failure, an integrity violation,
missing required samples, OOM or an unrelated restart, artifact loss,
job or step budget overrun, or unverified cleanup. A checked expiry of
the per-arm drain window is handled by the drain rules. Retain proved
integrity failures, and separately list any invalid or unperformed
cells. Always run an
export and teardown finalizer, verify absence of job-owned pods, containers,
volumes, topics, credentials and listeners, and record residuals.

## Build work items

Not built by this slice. Each item ships with tests, and each switch has
one unset-mode legacy-equivalence test in a job outside the PostgreSQL K6
fixtures job.

- **W1** J2 sender and plan `pure` arm (all arrivals `pure.echo`), with
  shared workload ID and separate execution IDs. Keep default plan bytes.
- **W2** J6 task relay broker for arm `P`: a `transport.Broker` that
  delivers a task-class row synchronously to the slot owning its lane and
  returns success only after that slot's durable claim or durable duplicate
  disposition with the D5 permit. Implement the pinned timeout, busy
  rejection and durable finalisation confirmation before execution.
- **W3** Topic-scoped outbox claim, explicit task-batch sort and trace,
  and a second relay role instance, with the unset behavior unchanged.
- **W4** Consumer J6 mode: receive, durable claim or duplicate disposition,
  ack, execute (D3, D4), with the disposition ledger, static lane
  assignment and durable manual resume for arm `K`, the direct adapter
  for arm `P`, and the delivery discipline trace.
- **W5** Kill-at-acknowledgment hook in the consumer (post-claim, pre-ack),
  inert unless armed by the J6 profile.
- **W6** Lane function shared by arm `P` and the checker, plus a check
  against Kafka-witnessed partitions.
- **W7** Independent witness process and its read-only credentials,
  broker and Kubernetes readers, both restart offset cuts and the
  committed-read-to-permit path.
- **W8** J6 verifier joining sender, witnesses, claim witness, disposition
  ledger and snapshots, with the checker controls above and offline replay.
- **W9** Equivalence gate tool producing `equivalence.json` from running
  pods and constructed relays.
- **W10** J6 overlay (second relay, consumer delivery listener, lane map),
  registry entries, migration inventory and connection-budget re-check.
- **W11** Hosted harness and workflow: qualification, outage and controls
  jobs, reset between arms, hard kill and restart actuators, finalizer and
  cleanup receipts, forecast guard, evidence packaging and replay.
- **W12** J6-only atomic claim witness and additive migration (D5).

**Sequencing.** Build only on `codex/j6-*` branches. Keep a single
registry under PLAN §19. Keep J6 shared-file edits off main and campaign
branches until J4 and J10 have measured and J7 is integrated. J10's
inherited J7 seal previously rejected a registry change (REVIEW.md,
Round 714). After those gates, restack in PLAN §18 order and compare the
exact frozen path sets and hashes against J4's `tracked_inputs()` and
the J7 `sealed_files` manifests, including the J7 seal inherited by J10.
Compare and record the exact intended and actual migration inventories.
Review the manifest deltas and requalify the exact merge candidate in
plan order before measurement. The J11 Argo CD pin follows J6.
[J4 inputs](../../../deploy/j4/campaign.py) ·
[J7 seal gate](../../../cmd/j7-media/hosted_gate.go) ·
[Runtime switch registry](../../../deploy/runtime-switches.json)

## Evidence and public claims

Publish under `experiments/portfolio/backlog-recovery/<campaign-id>/`
(`broker-kill/` is reserved for B5):

- `campaign.json` and a digest-bound `index.json`: protocol and tooling
  commits, campaign ID, J9a rate inputs and grid selection, planned cells
  and their order, workload and execution IDs, seed derivations, pinned
  digests, job, attempt and artifact IDs, and the full cell ledger.
- `qualification/`: `equivalence.json`, full-size evidence for both arms,
  checker controls with healthy siblings, forecast, reset and cleanup
  receipts.
- `outage-1/`, `outage-2/`, `outage-3/`, `controls/no-outage/` and
  `controls/kill-at-ack/`, each with `kafka/` and `pg/`: plan, sender
  journal, effective settings, equivalence, witness journals, restart
  snapshot and both Kafka offset cuts with the crossing-ID reconciliation,
  claim witness and permit records, batch and delivery traces, disposition
  ledger, reconciled terminal or deadline cut and residuals, live and
  offline checker verdicts, J6 verifier verdict, timing brackets, resource
  traces, cleanup and hashes.
- `results.md` with metrics and uncertainty bounds for each arm and
  repeat, the three paired differences per eligible metric, the structural
  restart table, censoring and residuals, any proved integrity finding,
  the timing classes, invalid and unperformed cells, and the claim limits.

After Claude reviews the evidence (`NO_BLOCKING_FINDINGS` at a committed
target and green main CI), update the public claim map with the eligible
sentences or disposition, evidence links, actual population and limits.
For an eligible result, replace the DESIGN build-vs-buy statement that
outage recovery is unmeasured with the bounded comparison. Use the same
wording for any README summary. For invalid or incomplete measurement,
publish the disposition, keeping the comparison unmeasured. [Claim map](../recruiter/claim-evidence.md) ·
[Build versus buy](../../../DESIGN.md)

Every public result states the configuration and ack boundary. Use this
context with the applicable outcome and structural sentences. “On one
GitHub-hosted runner with single-node kind, J6 compared the Kafka task
path with the PostgreSQL-only task transport after a [O] s consumer
outage at [R] pure workflows/s. Both used fixed slots, acknowledged after
a durable claim or durable duplicate disposition, and kept Kafka healthy
for events.” Report the witnessed dead interval separately from the
kill-command interval. If the grid screening stops before selection,
publish that stop without a rate or outage claim. Explain the D2 relay
coupling and the D6 startup and drain limits alongside any timing result.

## Non-goals and limits

One GitHub-hosted runner with one kind node, PostgreSQL, Kafka, workers,
witness and checker colocated and sharing CPU, memory and disk. Runner
speed varies, so only the same-runner paired comparison within a job is
the unit. One outage length, one rate, one pure workload, four fixed
consumer slots, eight lanes, and one Kafka broker with replication factor
1. The workload exercises consumer loss and restart in the registered J6
acknowledgment mode. The checker verifies durable workflow obligations
and receipts. The J6 verifier checks transport evidence and claim ordering.

## Open items (`TBD-by-Claude-review`)

1. **TBD-1 Selected rate and outage.** J9a's three repaired seeded rates
   determine `S_min` and the frozen grid result, including a possible stop.
2. **TBD-2 Candidate pins and identities.** Bind the exact head, build and
   overlay digests, campaign ID, execution and workload IDs, and derived
   seeds before qualification.
3. **TBD-3 Candidate inventory.** Record the exact inherited and J6-only
   migration inventory, the D5 witness migration number and checksum, the
   J6 listener inventory and the frozen-path hash comparison at restack.
4. **TBD-4 Candidate connection budget.** Recompute and verify the exact
   rendered budget with reserves and headroom under the 100-connection
   bound at the build head. The baseline arithmetic is registered above.

## Qualification registration (2026-12-03, pre-data)

### TBD-1 resolution

The committed [q3 results](../relay-throughput/j9a-q3-60f049e2/results.md)
and [q4 results](../relay-throughput/j9a-q4-7bf9b515/results.md) identify the
eligible pairs. The linked reports cross-check each count and integer
duration with its sealed verdict. For each row the exact rate is
`distinct_published × 10^9 / active_duration_ns`. The decimal column is
for display.

| Registration slot | J9a record | Original pair | Distinct seeded publications | Active duration (ns) | Exact rate (rows/s) | Rate (rows/s, approx.) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | [j9a-q3-60f049e2](../relay-throughput/j9a-q3-60f049e2/report.json) | 2 | 3,600 | 43,827,377,000 | 3,600,000,000 / 43,827,377 | 82.14043929665241 |
| 2 | [j9a-q3-60f049e2](../relay-throughput/j9a-q3-60f049e2/report.json) | 3 | 3,600 | 40,316,817,000 | 1,200,000,000 / 13,438,939 | 89.29276336472693 |
| 3 | [j9a-q4-7bf9b515](../relay-throughput/j9a-q4-7bf9b515/report.json) | 3 | 3,600 | 41,140,748,000 | 900,000,000 / 10,285,187 | 87.50448582023837 |

The q3 and q4 report SHA-256 values at the registration base are
`c57ebd8e8c143cddfaf114e25e4ae7cd7393ab774ec1b730f34010d52706f6ed` and
`7ef271c9b964cd6aac08169effd22a7bc197e53a9f53b512bcd434efc400e57c`,
respectively. Use slot numbers for the planner's `j9a_rates[].pair`
field and preserve the original campaign and pair in `source_campaign`,
`source_pair` and the evidence reference.

`S_min = 3,600,000,000 / 43,827,377` rows/s, from q3 pair 2.
`0.6 × S_min = 2,160,000,000 / 43,827,377` rows/s (about
49.28426357799145). Grid row 1 has `ceil(150 / 30) = 5` and demand
`2.00 × (6 + 5) = 22` rows/s. The exact comparison is
`22 × 43,827,377 = 964,202,294 ≤ 2,160,000,000`.
Select **row 1, 2.00 workflows/s and 150 s**. It has 120 warm-up slots,
300 outage slots and 420 total scheduled offers per qualification arm.
The other grid demands in order are 19.5, 17.5, 16 and 15 rows/s.
Full-size qualification applies the registered gates to both arms.

The arm allowance is `8 + ceil(810 / 60) + 5 = 27` min. Forecast
119 min for qualification, 99 min for each of three outage jobs and
153 min for controls. Measurement sums to 450 min and the total is
569 min, leaving 111 min under the 680-minute cap. Re-forecast with
observed qualification timings as specified under Hosted execution.

### TBD-2 candidate and identities

The qualification campaign prefix is `j6-q1`. The qualification pair
uses `kafka → pg`. The worktree base is
`afb01209f2367cba07a83c4615e10e7abdb495e9`. Bind the final registration's
`head` and the workflow's `reviewed_head` to the same fully reviewed
40-character commit at the tip of `codex/j6-slice0`. Generate `pins`
using `python scripts/j6_plan.py pins` from a clean checkout of that
commit, and use Claude's committed-head review reference as `review`.
The source pins cover the harness, overlay, migration inventory and
protocol. Keep the final pin values in the external dispatch registration
so the protocol hash can cover this section.

Amendment 2 below replaces the pre-published image requirement in the
next three paragraphs: each job builds the two application images itself.
Use linux/amd64 platform manifests with the
full source commit as `org.opencontainers.image.revision`. Build the
`runtime` and `worker` targets of `deploy/j6/Dockerfile` with
`REVISION` set to that commit. The runtime manifest binds the API,
worker-control, scheduler, task and event relays and witness. The worker
manifest binds the consumers and the sender and checker containers. The
checker binary SHA-256 is
`823646d3fbd3584b6d22d305ab7aefd4d3f74f9b4e6e12f5604b122bc7be717e`.
Amendment 3 replaces that J6 checker pin with the J6 checker lock.
Use the following fixture images from the tools lock.

| Fixture | Immutable reference |
| --- | --- |
| kind node | `kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f` |
| PostgreSQL | `postgres:18.6-bookworm@sha256:1c59e2c3c818eaa0f0628f695b36e7c9e362d6b219b36a54a32df645cbd7e1af` |
| Kafka | `apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837` |

The current planner forms the qualification campaign ID as
`j6-q1-<head[:12]>-<GITHUB_RUN_ID>-qualification`. It hashes
`<campaign-id>/qualification/1` for the shared workload ID (first
32 lowercase hex characters) and seed (first 31 bits). The namespace
is `j6-<workload-id>`. Each arm execution ID is `j6-` plus the first
32 lowercase hex characters of SHA-256 of
`<head>/<campaign-id>/qualification/1/<arm>`. The sender records the
normalized workload digest and precommit before the first offer. The
current implementation obtains the run ID after dispatch and requires
that ID to derive the workload. The Population section requires the
concrete IDs, seeds and planned byte digests before dispatch. Resolve
that timing conflict in review before dispatch. Amendment 2 resolves it.
The exact reviewed commit is also pending.

### TBD-3 candidate inventory and sequencing

The intended and rendered database inventory is the top-level engine
ledger migrations 1–23 and 27 followed by J6's migration 59. Apply the
witness reader grants after the migrations and compare the sorted
applied ledger with the rendered inventory during qualification.
Migration `000027_lease_nonce.up.sql` has SHA-256
`22513d18fa0820747cbcaab6db6df2b040bf687ba1b15219c85b1e60f5dcb41a`.
The J6 D5 migration `000059_j6_claim_witnesses.up.sql` has SHA-256
`3717da9c8d749465436d14ae2ecd4f01e733367c329430cf1621a464b2fe46cc`.
The intended inventory includes `POST /j6/deliver` and `GET /j6/probe`
on the consumer listener and `POST /v1/j6/claim-delivery` and
`POST /v1/j6/publication-status` on private worker-control. Verify the
private routes and their absence on the public API at qualification.

Relative to main's `6b44e8180bbaecf9283b75729e8f11a8f336e7a6`, the
restack changes two of the 65 J4 tracked paths,
`cmd/runtime/lifecycle.go` and `deploy/runtime-switches.json`.
The J7 seal still lists 10 paths, with one updated hash for the
registry. The J10 seal, including the inherited J7 inputs, changes from
452 to 464 paths, with 12 additions, 12 updated hashes and no removals.
The three J6 inventory and workflow fix paths and this protocol have
empty intersection with all three path sets. The K deployment manifests
match main. Keep the qualification on the exact reviewed candidate and
apply the registered sequencing and requalification gates before
measurement.

### TBD-4 rendered connection budget

Both overlays have 51 active role connections at maximum replica and
surge counts. The API and worker-control each account for 12, the
scheduler accounts for 18, the task and event relays each account for
4 including their notification connection, and the witness accounts
for 1. The other clients and reserves account for 32. The total is
83 of 100 with 17 spare, within the registered 87-connection bound.
Verify the bound against live `pg_stat_activity` during qualification.

### Amendment 2 (2026-12-03, before any J6 observation)

Claude decided both changes below on technical grounds before any J6
qualification or measurement dispatch. The Sonnet fallback builder implemented
them. They add no claim, rate, outage, population or cap.

**2a. Each job builds the application images.** The registration no longer
carries `images`, and a registration that names images is rejected, so no
pre-published image or outward publication is needed. It carries `build`
instead: recipe `j6-inline-build-v1` (the `runtime` and `worker` targets of
`deploy/j6/Dockerfile`, `linux/amd64`, `--provenance=false`, build argument
`REVISION` set to the full reviewed head, a job-local registry from the
tools-lock digest) and `inputs_sha256`. That value is the SHA-256 of the
canonical JSON map from path to the SHA-256 of the committed Git-blob bytes
at the reviewed head of `deploy/j6/Dockerfile`, `.dockerignore`, `go.mod`,
`go.sum`, `requirements-worker.txt` and every file under `cmd`, `internal`,
`migrations` and `python`. The value does not depend on the checkout's line-ending
conversion, on untracked or ignored files, or on uncommitted edits. Only a tree
without `.git` (the mutation runner's export) hashes raw file bytes instead.
`python scripts/j6_plan.py build` prints it. Admission recomputes both on the
exact-head checkout and stops on a mismatch.

In the setup stage of every job, before any arm, cluster, sample or offer, the
job requires HEAD to equal the reviewed head, stages exactly the hashed blob
bytes into a scratch directory, re-hashes what it wrote and requires the
registered `inputs_sha256`, so what is hashed is what is built. It then starts the
registry container, builds both targets from that staged context, pushes them
and takes the manifest digest from the pushed image. It also reads each pushed
manifest back from the registry and requires one `linux/amd64` image manifest (not
an index) whose digest equals the reference. Digests must have the form
`localhost:5001/j6-<role>@sha256:<64 hex>`.
The kind node pulls them by digest, and the existing checks still require a
platform manifest whose `org.opencontainers.image.revision` equals the full head.
The job retains `image-build.json` (recipe, every input hash, source tree,
digests, registry manifest media types and image IDs, Docker version) and
`image-inventory.json`, and the packet's `campaign.json` records the digests.
Tag-only and unpinned references stay rejected for everything else: kind node,
PostgreSQL, Kafka, the registry image, the Dockerfile base images and the
checker binary (SHA-256).

This does not weaken EQ1. The job builds once and renders the same two digests
for every role in both arms, so no arm-specific image exists. The digests are
fixed before the first arm and recorded before the first offer. EQ1 still compares
every running pod's image ID with those pins. Builds in different jobs may yield
different digests from identical inputs because Docker builds are not guaranteed
byte-reproducible. Cross-job comparability therefore rests on the identical
registered head and input hashes, not identical digests. The unit of comparison is
the pair inside one job, and each job reports its own digests. The registry
container is removed in teardown, and cleanup verifies its absence.

Time: the job budget adds a 10-minute build allowance once per job to the setup
allowance (qualification observes a longer build, and measurement enforces the
greater of the allowance and the qualification-observed time). Forecast minutes
for grid rows 1 to 5: qualification 129, 131, 131, 133, 137; each outage job
109, 111, 111, 113, 117; controls 163, 167, 167, 171, 179. The measurement
total with qualification is 619, 631, 631, 643, 667 against the unchanged 680
(headroom 61, 49, 49, 37, 13). The per-job hard caps stay 140, 120 and 180. This
supersedes the forecast figures under Hosted execution and the TBD-1
resolution (row 1 is 619 minutes, headroom 61).

**2c. Verifier binding and image-route smoke (Round 1130, pre-data).** The
offline verifier shares the registration schema check with hosted admission and
requires the registration head, the campaign head and the sealed precommit head to
be equal, then recomputes every expected identity from the registration head. A
PASS packet must carry `image-build.json`, `image-inventory.json`, and for every
sealed pair its `equivalence.json` and each arm's `schedule.json`,
`precommit-plan.json` and `arm.json`, and the verifier cross-checks the recipe,
head, input-map hash, image references, registry manifest type, node image IDs,
image revision labels, schedules, plan digests and per-arm summaries against the
registration and the sealed precommit. A packet that stopped before it sealed
anything is a defined failed-before-seal form (no identity or image members, no
pairs, every arm UNPERFORMED, identities equal to the registered derivation). A
size-cap stop packet keeps the sealed identity and image members when they exist.
A pull-request job (`build-smoke` in `j6.yml`, outside the campaign and not counted
by its ledger) builds both targets with the same recipe, checks one platform
manifest per image in the job-local registry, pulls both by digest into the pinned
kind node through the `hosts.toml` and `ctr --hosts-dir` route, records the image
IDs and removes the registry and cluster. It adds no claim, rate, outage,
population or cap.

**2b. Identity timing.** GitHub assigns the run ID at dispatch, so no concrete
campaign ID can exist before it. Before dispatch the registration fixes the
prefix, the reviewed head, the grid and these formulas, which `IDENTITY_FORMULAS`
in `scripts/j6_plan.py` repeats. The campaign ID is
`<prefix>-<first 12 hex of head>-<GITHUB_RUN_ID>-<job>`. The pair source is
`<campaign-id>/<cell>/<repeat>`. The workload ID is the first 32 lowercase hex
characters of its SHA-256 and the seed is the first 31 bits. The namespace is
`j6-<workload-id>`. An arm's execution ID is `j6-` plus the first 32 lowercase hex
characters of the SHA-256 of `<head>/<source>/<arm>`. The planned byte digest is
the SHA-256 of the canonical JSON of the J2 pure-plan rows (`workflow_id`, `key`,
`activity`, `scheduled_ns`, `request`) for that workload ID, namespace, seed,
rate and count. The planner computes it without the sender, and a test pins it
to rows produced by the Go plan generator at three registered rates. Every
concrete value is therefore a deterministic function of the registered prefix,
the run ID and the reviewed head, and the job has no free choice. Random
credentials never enter workload identity.

Each job's first action, before the image build, the cluster, any sample or the
first offer, writes `identity-precommit.json` (all concrete IDs, seeds,
namespaces, execution IDs, counts, rates and planned byte digests) and
`identity-precommit.sha256`. The campaign record carries its SHA-256. Before each
arm the job re-hashes the file and requires the schedule to equal the sealed row,
and after the sender's own precommit it requires the sender's plan digest to equal
the sealed one. The offline verifier (`scripts/j6_results.py`) recomputes the file
from the registration and the packet's run ID, head and job, and rejects a missing
or altered file, a digest mismatch, or an arm whose workload digest differs from
the sealed one. The Population rule to record IDs, seeds and planned byte digests
"before dispatch" is read as: formulas and inputs before dispatch, concrete values
sealed and hashed before the first offer. The run ID cannot be known earlier.

### Amendment 3 (2026-12-06, before any J6 measurement)

Claude decided the changes below on technical grounds after the unmeasured
qualification `j6-q10` (run 47574054491) stopped on the checker, and before any
J6 measurement dispatch. The Claude Opus 5.5 builder implemented them (builder
and reviewer are both Claude models). After the gpt-6.2-sol cross-review
(Round 1184, R560 to R568) and the `j6-q11` death-proof finding (R569), the
same builder tightened 3a to 3c and added 3f, still before any measurement.
They add no claim, rate, outage, population or cap, and no registered bound
changes: the 60 s consumer claim lease, the 5 s activity heartbeat, the 1 s
delivery bound, the 900 ms witness request budget and the 1 s permit client
timeout stay as registered.

**Trigger.** In `j6-q10` the replacement consumer claimed two backlog attempts
about 40 ms after its first fetch. The witness refused both permits within
8 ms, most likely because the API server did not yet show the new container as
running (the refusal reason was not recorded). The worker dropped the committed
claims. Each sat out the 60 s lease, went `TIMED_OUT` and was completed by
attempt 2, and the pinned checker failed `claimed attempt missing invocation
witness` for both. The end state is legitimate under D4 and D5, but the 60 s
penalty is a harness artefact that would bias `M1` and `M2` in arm `K` only.

**3a. D5 clarification: the adapter re-requests a refused permit.** For a
`CLAIMED` disposition, when a permit try fails with a transport error (no HTTP
response) or HTTP 409 or 503, the adapter re-requests the permit for the same
binding and delivery ID after a 25 ms pause. Every try, the first included,
runs against one absolute deadline, slot admission plus the registered 1 s
delivery bound, across connect, request, headers and body: no socket phase gets
more than the time left, and never more than the registered 1 s. A permit
accepted at or after that deadline, or after an abort, is a failure. A retry
starts only after a transient failure, only while the deadline still has room
for the pause, and only before the deadline. On exhaustion, abort or any other
failure the delivery stays unacknowledged as before and D4 reconciles it; both
adapters handle every terminal permit failure as one error type, so the slot
keeps running. A late or mismatched permit, a malformed or truncated body, any
other status and a duplicate disposition are not retried. Every failed try is
journaled as one `permit_failed` worker-ledger row with `permit_try` (1, 2,
...), `try_start_ns`, `status` (the received HTTP status, also when the body
read fails after it, or 0 without a response) and a reason of at most 256
characters. A retried delivery's `permit` row also carries `permit_try`,
`try_start_ns` and `accepted_ns`. The J6 verifier accepts `permit_failed` as
the only repeatable delivery stage. It checks the required fields of every such
row before any filtering, and requires: tries numbered 1 to n in ledger order,
each row bound to the delivery's own disposition binding, admission worker and
admission, and inside the delivery's lifetime (after the disposition, before
any permit and before the release); each try starting no earlier than the
previous failure (or the disposition) and ending after it starts; for every
failure followed by another try or a permit, a `CLAIMED` disposition, a
transient status (0, 409 or 503) and room for the pause before admission plus 1
s; every retry starting at least 25 ms after the previous failure and before
admission plus 1 s; and a permit after failures being the next try, started at
least 25 ms after the last failure and accepted before admission plus 1 s
(`PERMIT_FAILURE_RECORD`, `PERMIT_RETRY_RULE`).

**3b. D5 clarification: the witness waits for pod status inside its budget.**
When the identity step finds no running container for the slot, the witness
lists the slot's pods again every 25 ms until the existing 900 ms request
budget ends, then refuses with 409, but only while the delivering worker's
container is genuinely not yet observed: its pod is listed with a container
that has not started, or no pod of the slot is listed yet. A restarted or
exited container in the delivering worker's pod, slot pods that do not include
the delivering worker, a slot pod without a name or UID, ambiguous slot
ownership, a different running slot owner and every other identity error are
refused at once. The witness never issues a permit before it observes the
delivering worker's running container. Each refusal after an authenticated
request is logged and journaled as a `refusal` record with a sequence number,
stage (`binding`, `identity`, `kafka`, `state` or `journal`), HTTP status, a
reason redacted of the witness secrets and cut to 256 bytes, the delivery's
public identity and the time. The request-supplied worker ID is included only
for the stages after identity, once the observed slot owner has proved it. At
most 1,024 refusals are reported per witness process. Logging and journaling
run on one background writer, off the request path, through a queue of at most
64 refusals: a refusal that finds the queue full is dropped and counted
(`dropped`), and a refusal journal row is not synced, so neither can delay a
permit or exceed the request budget. The J6 verifier type-checks those records
and reports their counts by stage and status in `j6-verdict.json`
(`WITNESS_REFUSAL_RECORD`). A refusal is diagnostic only and never stands in
for a permit. The harness also keeps the witness container's log tail (at most
4,000 lines, scrubbed) as `witness.log` in each arm's packet, at most 1 MiB
including omission markers and the final newline.

**3c. Checker J6 mode.** `cmd/dur049-checker` gains the opt-in flag
`-j6-superseded-claims` (default off) with its required input `-j6-evidence`.
Both are refused unless given together with `-arrivals` and `-witness-export`,
and both are refused with the lifecycle and clock-probe modes; the check runs
before any mode dispatch. Without them every verdict and report byte is
unchanged. With them the checker accepts exactly two shapes that
claim-before-acknowledgment makes legitimate under D4 and the
kill-at-acknowledgment control:

- a claimed attempt with no invocation `start`, and
- an invocation with a `start` and no `end` (a kill between them),

each only when, in both the trace projection and the attempt's single hashed
raw `engine.activity_attempts` row (state, current flag, result, claim token
and worker), the attempt is `TIMED_OUT`, not current and without a result; it
has no `ATTEMPT_RESULT_RECORDED` history and no
`engine.attempt_result_evidence` row; and a later attempt of the same workflow,
node and iteration exists whose projection agrees with its raw row. Live and
offline runs read the same hashed rows, so they reach the same verdict. The
attempt must have at most one invocation start: in J6 mode a second start for
one attempt is itself a violation. A start must match the engine claim. The
evidence input (`j6.checker-evidence.v1`) holds the `execute_start` and
`execute_end` rows of every worker delivery ledger and the arm's `kill.json`,
or null when nothing was killed. The two ledgers must agree: a claim without a
start must have no `execute_start` or `execute_end`, and an unfinished
invocation must have an `execute_start` and no `execute_end`. For an unfinished
invocation the later attempt must also have `SUCCEEDED` with a recorded result,
and independent kill evidence is required: a death receipt in `kill.json` for
the invocation's own pod whose `finished_at` is after the invocation start,
with the start before the kill command's upper database bracket. Without it a
missing log tail cannot be told apart from an interrupted execution. Malformed
or missing evidence fails the campaign. Any other claimed attempt without a
start, or unfinished invocation, still fails as before. The report lists every
accepted case under `campaign.j6_superseded_claims` (`unexecuted_claims` by
attempt key and `unfinished_invocations` as invocation ID and attempt key, both
sorted). The J6 harness passes both flags in every checker run that has proof
inputs, retains the evidence as `checker-evidence.json`, requires the field and
records the accepted cases in `checker-replay.json`. After 3a and 3b a
qualification or outage cell should report no accepted case; a non-zero count
is a reason to investigate. The kill-at-acknowledgment control needs the first
shape for its abandoned claim.

J6 invocation-ledger writes fail closed. A worker that cannot durably write an
invocation `start` does not execute, a session that has lost a write starts
nothing more, and a worker that cannot write the `end` reports no result. The
exported inventory takes the attempted count from the session's own sequence
numbers, so a lost write shows as an error instead of being hidden by counting
the surviving rows.

**3d. J6 checker lock.** J6 pins its checker by
[`deploy/j6/checker.lock.json`](../../../deploy/j6/checker.lock.json) instead of
the J2 lock, which stays unchanged as J2 evidence. The lock keeps the J2 lock's
toolchain, environment and flags (`go1.27.4`, `CGO_ENABLED=0`, `linux/amd64`,
`GOAMD64=v1`, `-p 1 -mod=readonly -buildvcs=false -trimpath -ldflags=-s -w`),
pins `go.mod` and `go.sum`, and builds `./cmd/dur049-checker` from
`git archive` of the reviewed head (`go.mod`, `go.sum`, `cmd/dur049-checker`,
`internal`, `migrations`, LF line endings). Its binary SHA-256 is
`341c232eace1f2dde8b04c58002127822bd07655bac1e74cd865b43a7aa5a769`.
[`scripts/j6_checker.py`](../../../scripts/j6_checker.py) builds and verifies
it during setup and reproduces it with `--revision <commit>` or `--worktree
--print`. The same recipe applied to the J2 lock's source commit reproduces the
J2 digest `823646d3...717e`. Both files are harness inputs.

**3e. Live/offline agreement (R558).** The live and offline checker reports
must agree exactly except for two order effects of the checker's map
iteration: the order of `violations` (compared as sorted lists, so a
duplicated or missing entry still differs) and the floating-point sums
`busy_seconds` and `reexecuted_seconds` (equal within 1 ns). In `j6-q10` both
effects occurred.

**3f. Death proof before deletion (R569).** In `j6-q11` (run 47635360375) the
kill's 5 s death-proof wait expired for one pod: the zero-grace deletion let
the kubelet remove the exited container before the node reader inspected it.
The kill step now inspects each killed or self-exited container on the node
right after its `crictl stop` returns, caches the receipt (or keeps the reason
there is none), and deletes the pods only after every inspection has returned.
Scaling to zero still runs alongside as the recreation fence. The node stays
the proof source, the termination lookup answers from the cache, and the 5 s
bound is unchanged.
