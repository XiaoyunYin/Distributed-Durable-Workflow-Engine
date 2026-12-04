# J10 PostgreSQL streaming standby promotion

## Claim and population

Compare client-acknowledged survival and resumption intervals after hard loss of
a PostgreSQL primary process. Run one primary and one physical streaming
standby in separate PostgreSQL 18.6 containers and named local volumes beside
one Calico kind node on the same public GitHub-hosted `ubuntu-24.04` runner.
Keep the client ledger, Kafka and retained effect sink storage separate from
both PostgreSQL data volumes. Use the J7 tool and image lock, the same runtime
and worker build on both arms, and an independently sealed checker. This is a
single-host process-loss comparison.

Start each cell with freshly seeded PostgreSQL and a distinct retained Kafka
broker for that cell. Within a cell keep Kafka unchanged through promotion
and retain the existing scheduler and worker consumer identities. Reconcile
inbox, offset, outbox and poison dispositions in the independent checker.
After old consumers exit, compare broker group offsets with the promoted
database. Rewind only offsets ahead of the recovered durable position and
read back the exact offsets before starting target consumers. Retain broker
and topic identities, partition ranges, rewinds, and final drain evidence.
Apply the engine migrations `000001` through `000023` and the separate effect
sink migrations `000001` through `000004`. Require these exact inventories
before arming. Select `RUNTIME_RELAY_FULL_BATCH_LOOP=1` for profile `J10`
on both endpoints. Require J9a's reviewed registry row and runtime reader
before arming, with the effective selection witnessed on the running
fixture. Keep unrelated runtime opt-ins unset. J10 introduces zero runtime
switches and zero migrations.

| Order | Cell | Arm | Cut |
| --- | --- | --- | --- |
| 1-6 | `s1,a1,s2,a2,s3,a3` | Alternating sync and async | SIGKILL after M07 acknowledgment |
| 7 | `stall-s` | Sync | Cut WAL delivery after M06, then SIGKILL with M07 waiting |
| 8 | `stall-a` | Async | Same WAL cut, then SIGKILL after M07 acknowledgment |
| 9 | `lost-different` | Async | Lose acknowledged takeover, reissue to different owner |
| 10 | `lost-same` | Async | Lose acknowledged takeover, same surviving scheduler owner reuses its ID |

Pair `s1/a1`, `s2/a2` and `s3/a3` with the same image, resource
profile, fixture definitions and offered load. Execute the lost-takeover
cases on separately seeded pairs so one probe cannot repair or poison the
other. The replicated stale-lease challenge belongs to the six plain cells
and the two stall controls.

The `lost-takeover` dispatch mode reruns only the registered `lost-different`
and `lost-same` async drills, in that order, after the R511 lease-lifetime
fencing fix. Keep the original `UNSAFE` measurement on record. The rerun
uses the R511 v2 evidence and requires a passing qualification seal for
the exact reviewed revision and candidate.

Reuse the J7 deterministic `pure.echo@v1` marker plan and external fsynced
ledger. In every cell offer M01 through M06 on the primary once each, five seconds
apart, with a 100 ms send tolerance, 1 s response bound and 250 ms fsync
bound. Require all six durably acknowledged before M07. In plain cells offer
M07 one cadence later and require its acknowledgment before killing the
primary. In stall controls and lost-takeover cases, allow up to 60 s after
M06 to prepare the fault. Seal the actual M07 scheduled timestamp before
sending and preserve the same send tolerance. Register one offer while the
stall is active and kill within 2 s of that offer in these cells. For the
plain cells kill within 2 s of M07's fsynced acknowledgment. After endpoint
switch offer M08 once through the promoted writer and verify its identity
and echo result. M09 through M15 are outside the J10 population. No catch-up, client
retry, or speculative replay enters the comparison.

No database query, source log or later successful retry upgrades a missing
response to a client acknowledgment. An acknowledgment enters the pre-kill
cohort only when the matching successful response and its fsync both precede
the kill request. Record a request in flight at kill separately from its
eventual disposition, even if the HTTP client later returns. Preserve
ambiguous, rejected, and not-sent outcomes. For an intentionally blocked
control, detach network observation from the single journal writer so it can
record the cut while M07 is outstanding.

## Streaming and promotion

Use a physical base backup with streaming WAL and a named physical slot
`j10_slot`. Require matching PostgreSQL system ID and starting timeline,
distinct volume and endpoint identities, `fsync=on`,
`full_page_writes=on`, `wal_level=replica`, and exactly one streaming
receiver with application name `j10_standby`. Use an isolated replication
route with its own credentials. Keep SQL observation available when the
controller gates replication traffic.

| Phase | `synchronous_standby_names` | `synchronous_commit` |
| --- | --- | --- |
| Sync primary | `FIRST 1 (j10_standby)` | `on` |
| Async primary | empty | `on` |
| Promoted writer, both arms | empty | `on` |

The asynchronous arm waits for local WAL flush. The synchronous arm also
waits for durable flush by the named standby. The promoted writer returns to
local durable commit because the original primary is gone and there is no
replacement standby. Verify server configuration and the actual application
writer session after promotion. Reject session, database, or role overrides.
[PostgreSQL 18 WAL and commit settings](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)

Record standby WAL received-and-written and flushed from
`pg_stat_wal_receiver`, and replay from `pg_last_wal_replay_lsn()`.
Then sample the primary flush LSN and the matching replication row. Bind each
sample to database identity, timeline, the receiver name and a controller
bracket no wider than 100 ms. A healthy reference requires replay through
the primary's pre-stall witness. A replay pause alone is insufficient. For
the fault, gate the owned replication route without permitting an alternate
route. Retain the gate witness, a healthy sample and two samples inside the
closed window spanning at least 500 ms. Require unchanged receive and flush
positions across the window, with primary local flush advancing beyond the
standby. Require a `SyncRep` wait on M07's identified write in the sync
control and a durable client acknowledgment in the async control. The sync
control reserves a single writer pool for this one request. Bind its
PostgreSQL application name to M07 and verify that its sole backend is in
`SyncRep` while the HTTP offer is still outstanding. Keep the gate closed
through confirmed primary exit.
[PostgreSQL 18 WAL receiver fields](https://www.postgresql.org/docs/18/monitoring-stats.html#MONITORING-PG-STAT-WAL-RECEIVER-VIEW)

The controller freezes writer admission before the kill, issues SIGKILL to
the admitted primary container and requires exit 137 and restart disabled.
Detach its data and replication routes. Prove refusal from the old endpoint
and denial of the old writer identity on the new endpoint. Derive T0 from
confirmed exit and observed unavailability, within 2 s of the kill
request. Promote the admitted standby, confirm `pg_is_in_recovery()=false`,
same system ID, higher timeline and a checkpoint on the new timeline.
Record a read-only population export on the new authority before writer
admission. Apply and verify the promoted settings above, open only the target
route, retire cached pools and prove a new durable write via that route.
Preserve the former primary volume through observation and remove it only at
owned teardown. Never let it rejoin this experiment.
[PostgreSQL 18 standby and promotion](https://www.postgresql.org/docs/18/warm-standby.html)

| Gate | Deadline from confirmed outage |
| --- | ---: |
| Standby promotion verified | 60 s |
| Writer endpoint switched and independently probed | 120 s |
| First acknowledged new write read back on the promoted timeline | 180 s |
| Terminal reconciliation, invariant and effect verdicts | 600 s |

Retain the kill request, T0, promotion, switch and new-write observations
from the same boot monotonic clock. Report each elapsed phase or its timeout.
The independent checker reconciles terminal survivors and new work against
the pre-write visibility export and ledger. Zero acknowledged loss is
required in both sync cells and controls. A zero-loss async plain cell is
valid. Any async loss must agree with the promoted pre-write export and
the observed WAL gap. A seeded control removes a witnessed surviving
acknowledged ID from the terminal export and must fail even in the async
arm. Retain missing acknowledged IDs and ambiguous/in-flight identities as
separate sets, including independently present ambiguous writes.

## Fencing and effect admission

Hold one scoped workflow's source lease. Verify the same full lease reference,
expiry and workflow rows after standby replay crosses its source commit
position. Keep target scheduler intake closed for that scope. Wait on target
DB time for expiry, acquire normally with a different owner and a higher
epoch, and challenge the original reference against the current workflow
revision through the ordinary store operation. Require typed
`LEASE_NOT_OWNED`, byte-equivalent scoped durable state and outbox before
and after denial, and a fresh-owner transition that advances durable history.
Keep DB clock brackets within 100 ms and retain both outcomes. Record
terminal progress through the independent checker.

For each lost-takeover cell, replay a baseline lease and scoped workflow.
Close WAL delivery, then acquire and acknowledge one committed source
takeover after baseline expiry. Establish the original source worker claim
after this cut. Export full old and takeover lease references with expiry,
claim identity and both source witnesses before the kill. Prove from the
promoted read-only authority that the baseline survived and the acknowledged
takeover and claim did not. The sample before the takeover must already show
the frozen standby flush below the source transaction's later commit bound.

Reacquire over the baseline using normal `AcquireLease`. In the different
case use a new owner ID. In the same case keep the scheduler process alive and
admit it under the exact owner ID created at service startup. Retain the
process start identity for source takeover and target reissue. Observe the
actual reissued epoch, including reuse of the lost epoch, with no synthetic
epoch bump or token substitution. Apply the lost scheduler reference with
the target's current revision. Separately present the exact lost worker
result token after a normal replacement claim and make a valid fresh result
submission. Bind both operations to their corresponding before/after
snapshots, full lease references or claim fingerprints, and durable ledger
outcomes. Keep exact claim tokens in the private controller evidence only.
A denial due to outage, bad credentials, or an unrelated stale revision
cannot establish safety.

In each lost-takeover cell join the retained cooperating-effect sink's
resource, intent, logical key, receipt and mutation journal across promotion.
Admit one source application and preserve its receipt on the independent
sink. After promotion exercise the same logical effect, verify the signed
lookup and count admitted applications, physical mutations and receipts.
Retain both traces and independent checker outcomes for each owner case.
If an old reference or result takes effect, a scoped invariant breaks, or a
second application is admitted for the logical effect, retain the unsafe
evidence and trigger J17's bounded TLA+ task. Treat a validated unsafe result
as an experimental finding with an unsafe verdict. Safe reissue requires
both owner cases, both typed denials with no state advance, fresh progress,
a valid checker verdict and one effect admission. Close through D15 only
with Claude's review, the tested limits and both retained cases. Failure to
qualify, incomplete evidence or unperformed cells leaves J17 open and
untested. Epoch equality by itself is reported explicitly alongside the
observed scheduler, worker and effect dispositions.

## Qualification, budget and publication

Finish runner qualification in the first execution slice. Use two separate
qualification cells `q-sync` (sync plain) and `q-async` (async stall),
isolated from the measured roster. Both must exercise complete setup,
promotion, checker and cleanup. The asynchronous qualification cell also
exercises the retained sink's signed application and lookup path. Require
four logical CPUs, 12 GiB installed
RAM, 12 GiB free on filesystems holding Docker and evidence before each cell,
at least 6 GiB free and 2 GiB available RAM throughout, no swap growth or
unexpected OOM/restarts. Cap each PostgreSQL data volume at 512 MiB excluding
WAL, WAL at 512 MiB per engine volume, and private exports at 256 MiB per
cell. Retain a sample at least every five seconds and at setup, cut,
promotion, export and teardown. Use a 128 MiB WAL keep floor and a 1 GiB
slot retention limit. A reached disk, WAL, export or RAM guard stops the
cell. Limit each engine database to 1 CPU, 1 GiB and 100 connections, the
sink DB to 0.5 CPU, 512 MiB and 16 connections, and Kafka to 1 CPU and
1.5 GiB with a 512 MiB heap. Use J7's runtime, worker and sink limits.
Require at least 25% connection reserve on each database and observe CPU,
I/O and WAL peaks. Clock, stall, effect, route and isolation witnesses must
qualify as well as resources.

Use public GitHub-hosted Actions at $0 and keep J10 jobs outside the K
ledger. Cap each job at 350 runner minutes. Reserve 35 min for bootstrap,
20 min per cell, 5 min between cells and 35 min for final export and
teardown. Qualification and `lost-takeover` each forecast 115 min. Full
measurement forecasts 315 min.
Before each cell recalculate with the greater of registered allowances
and observed comparable times and leave the full final reserve. If
qualification, clocks, capacity, forecast or evidence fail, stop and
publish remaining cells as unperformed. Keep the first attempt and full
stop record, including partial outcomes and cleanup residuals. Pin the
passing qualification and exact reviewed checkout before measured admission.

Publish the reviewed candidate and tool identities, the campaign roster,
resource checks, bound WAL and phase evidence, external ledger, independent
verdicts, and redacted effect and fence evidence under the campaign ID.
Bind every published input in a digest manifest and require offline replay
of the verdict. Retain private credentials, claim tokens, raw PostgreSQL
files, WAL and secrets outside publication. Preserve artifact identities
and fingerprint joins on both sides of redaction. State the single-host
scope, matched low load, actual loss denominator, timeouts, ambiguities,
and any incomplete cell. The result supports only the witnessed
process-loss and fencing comparison. It establishes no site-loss, HA,
capacity or production guarantees.

## Offline tooling boundary

`go run -p 1 ./cmd/j10-promotion dry-run --root .` prints the command
plan, cell order, effective settings to verify, admission status, and the
forecast for each mode without executing runner commands. `admit --root .` returns a
nonzero status until the reviewed J9a registry row and runtime reader are
present. The hosted workflow also checks the reader and registry at a single pinned
main revision before creating resources. After integrating the prerequisite,
reseal with `go run -p 1 ./cmd/j10-promotion reseal --root .` and review the
updated `deploy/j10/candidate.json` along with the exact checkout.

The per-drill bundle includes policy, topology, marker plan, acknowledgment
ledger, WAL positions, phase timings, pre-write and first-write visibility,
fences, effects, and terminal checker exports. Seal `index.json` with
`index --dir <absolute-directory>` and retain its SHA-256 independently.
Replay with `verify-drill --dir <absolute-directory> --index-sha256 <seal>`.
An `UNSAFE` verdict is a witnessed J17 trigger, `FAIL` is a breached
measurement or checker gate, and `INVALID` is an incomplete or unbound
observation. Both owner cases must pass under the same campaign and revision
before D15 review.

The public `j10.yml` workflow runs Docker-free tooling on pull requests and
accepts `qualification`, `measurement` and `lost-takeover` via dispatch on
attempt 1. Both measurement modes require the passing qualification seal
from the reviewed revision and candidate, verified against the upstream
run and artifact digest.
The retained artifact includes the candidate, campaign status, verified
bundles and verdicts, resource samples, Kafka evidence, and cleanup receipts.
If a stage stops early, it also retains completed observations and the
verified acknowledgment prefix. The private controller directory stays on
the runner.
