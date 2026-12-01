# J9a relay throughput protocol

Slice 0 registration for review, 2026-11-28. Hosted qualification and
measurement require Claude's review of the protocol and sealed candidate,
and a completed registered J2 measurement. Record the campaign ID, immutable
inputs and qualification evidence before arming any measured job. J9b
requalification and soak require a separate reviewed registration.

## Modes and failure model

- `RUNTIME_RELAY_FULL_BATCH_LOOP` unset or literally `0` selects one pass
  per wakeup. Literally `1` selects the repaired relay. All other
  present values fail runtime startup. J4 reports the canonical value
  and effective mode from the constructed relay.
- A pass may run immediately again only if
  `err == nil && Claimed == BatchSize && Failed == 0`. Check context
  cancellation and drain before each repaired pass, including between
  full passes. Startup, periodic polling and PostgreSQL NOTIFY still
  trigger the same wakeup path. Notifications can coalesce.
- Hold the current batch size (10), poll interval (1 s), retry backoff
  (1 s), claim lease (60 s), claim order (`created_at, event_id`), per-row
  synchronous Kafka publish and durable finalization fixed. The loop does
  not change the attempt, lease, broker acknowledgement or crash boundary.
- In the failing-broker control, seed at least ten full batches of
  initially claimable supported rows with zero attempts, hold new arrivals
  and distinct later wakeups, and return a broker error for every publish.
  Require one pass on the failed wakeup. Relative to the pre-wakeup
  snapshot, `sum(delta RelayAttempts) <= BatchSize` and
  `max(delta RelayAttempts) <= 1` (at defaults, at most ten total and one
  per row). With a complete claim and failure finalization, require exactly
  ten attempts on that first batch and zero on the remainder. This bound
  applies per wakeup. A later independent wakeup can retry eligible rows.
- The measured comparison is healthy PostgreSQL and Kafka on a single
  GitHub-hosted runner per job. Separate controls cover a burst followed
  by no arrivals, short claims, broker rejection or an acknowledgement
  error, claim/finalization error and cancellation/drain at pass boundaries.
  A broker error can be ambiguous and an acknowledgement can precede a
  crash before finalization. Stable event IDs and durable obligations still
  govern retries. The comparison does not establish broker exactly-once,
  multi-host behavior, HA, production throughput or capacity.
- Keep K manifests byte-identical and enforce the runtime-switch registry
  and existing K migration, route and mode checks. K5/K6 and J5a/J5b
  require absence or literal `0`. The default flips only at K5/K6 closeout.
  Subsequent J runtime profiles select `1` explicitly, with the registered
  legacy controls below and the J5 exceptions.

## Paired measurement

Use three first-attempt hosted jobs, in job-number order `off → on`,
`on → off`, `off → on`. Each pair runs serially on its own runner and
uses the same immutable candidate runtime digest, worker digest, build
inputs, pinned dependencies and resources. Use the same candidate across
all three jobs. Recreate application namespace, PostgreSQL state, Kafka
topics, consumer state and witnesses between arms. Retain intended and
running digests, environment and effective mode evidence, rendered overlay,
schema and migration inventories, resource limits and instrument settings.
The two arms differ only in the registered relay mode. Verify each reset
and use equal seeds within a pair. Record the three pair seeds beforehand.
Qualify the instrumentation and reset at the exact candidate first.

### Seeded service rate

1. Use a sealed 3,600-row fixture of J2 short-workflow outbox obligations
   drawn from 600 reconciled workflows with six rows each. Record the
   canonical ordered manifest of event ID, event type, topic, aggregate
   revision, payload digest and durable creation timestamp. Restore one
   identical clean image of its claimable rows in each arm, with fresh
   broker topics and no prior publication or attempt evidence for those
   IDs. Require identical claimable IDs, row types, payloads and ordering
   inputs. Verify the same ordered batch membership and publication-start
   order from the witness. Hold all other publishers, scheduling, workers
   and sources of new outbox rows or notifications inactive.
2. Durably record a database-clock activation marker in the harness
   journal while the relay is held. Immediately release the same initial
   wakeup mechanism in both arms and leave the regular ticker running.
   Bracket the release and require its
   database-clock upper bound to be within 100 ms of the marker. Retain
   the raw timestamps and a first-to-last-publication sensitivity. Observe
   through completion or a 600 s cutoff. A healthy repaired arm should
   finish on its initial wakeup. Count wakeups and their source to verify
   that independently of elapsed time.
3. Count distinct seeded event IDs with committed `PUBLISHED` state and
   `published_at` in the closed interval from activation to activation
   plus 600 s, joined to the broker witness by stable ID. For completed
   backlog, active drain seconds are the last such
   `published_at` minus the durable activation marker, on the same DB
   clock. Include poll waits. Use no quiet, setup or checker time in this
   denominator. Require every seeded ID, a positive interval, checked
   outbox/publication and broker evidence, no final active claims and no
   unexpected IDs or arrivals. Retain broker duplicate counts independently
   of the distinct numerator. For a valid cutoff with residuals, report
   the observed distinct count over 600 s and the checked residual as
   diagnostics, and mark the completed-backlog criterion failed.
4. The registered gain is **at least 3.00×** the legacy distinct publication
   rate in **each** of the three valid, completed pairs, using unrounded
   ratios. This requires a material gain above the poll-limited legacy
   rate of about 10 rows/s observed in R411's no-arrival window (rehearsal
   45946992943) and limits reliance on a fast runner or one favorable
   ordering. Use all three jobs and no selective repeats. A valid failure
   stays in the table. An invalid or unperformed pair leaves the planned
   three-pair claim incomplete. Repair a qualification problem under
   review and use a newly registered campaign if repeating measurement.

### Matched workflow drain and historical bridge

In each paired job, run a fresh matched load episode in each arm using
J2's final registered short-workflow mix, sender, worker settings and
checker. Preselect J2's A hold and C step: 120 s warm-up and 1,800 s hold
at A (7.136100570066256/s), then 300 s at C (24.33102566649034/s), with
the exact rates and arrival rounding taken from J2's registered tooling.
Use identical slot offsets, seeds, workload generation and worker
topology, with a new absolute origin and unique J2 run ID per arm.
Preserve each arm's planned keys, workflow IDs, payloads, phase and
transition evidence. Arm only after full-population sender, observer,
export and live/offline
checker qualification under these resource limits. Use at least J2's
21,002-identity A qualification bound.

Run one separate fresh bridge job with that identical episode on the
**J2 rebuilt registered profile**, using the immutable runtime and worker
digests from its completed campaign, its registered overlay and the legacy
relay. Reserve the first pair's load seed for this bridge. Bind the J2
result receipt, image IDs, tools, workload and schema before dispatch.
Use the same independent external observation and checker across the
bridge and the candidate arms where the registered profile permits.
Record any unavailable internal diagnostics and all version or topology
differences. Use the bridge for context on legacy workflow drain, outside
the same-runner gain criterion.

Apply J2 sender-validity checks for every phase, including actual
on-time sends before each next nominal slot, complete journals and no
unexplained misses, cap refusals or unresolved admissions. Reconcile
scheduled, sent, acknowledged and committed keys and workflow IDs.
Preserve admitted timeouts as timeouts. Compare the planned and delivered
cohorts across arms by phase, slot sequence, activity and payload inputs
after accounting for run-specific identifiers. Require identity equality
within each arm's J2 reconciliation. Missing or mismatched load
invalidates the comparison. Use J2's bracketed, identity-reconciled
drain from scheduled send stop through the final checked read, with a
600 s cutoff **including 30 continuous seconds of quiet**. Track
expected and actual terminal identities, final revisions, receipts,
payloads, invocation witnesses, outstanding work, unpublished rows and
active claims. Restart quiet on fingerprint changes. On expiry, retain a
checked residual snapshot inside the reserved closeout time and classify
an integrity violation or uncheckable cut ahead of a clean drain expiry.
Report the J2 step verdict, including a valid step with overload
unconfirmed, and the observed drain seconds or cutoff and residuals per
arm. A valid checked expiry is a result alongside seeded relay service.

## Stage attribution and tuning

- Collect wall-clock timings for claim (including DB wait), publication
  start capture, synchronous broker send/ack, finalize, and wakeup
  wait. Join J2 end-to-end stages using durable times, read brackets and
  stable IDs offline. Record samples, counts, sums and coverage for each
  stage plus queue age by row type, active claims, broker offsets, DB wait
  and I/O, runtime CPU and throttling. Qualification reconciles histogram
  bucket/count/sum observations with witnessed durations. Use classic text
  histograms, bounded labels, the current telemetry renderer, and an opt-in
  distinct from this relay mode. Verify the K scrape contract with
  instrumentation disabled. Treat missing required coverage as invalid.
- Set `RUNTIME_J9A_STAGE_TIMINGS=1` on the candidate relay in **both**
  arms. Absent or literal `0` preserves the legacy scrape. Other
  values fail startup. This independent switch gives the off/on arms
  the same instrumentation while the historical J2 bridge uses its
  pinned runtime and external evidence.
- Scrape `durable_j9a_relay_stage_seconds` by runtime role and fixed
  stage. Claim, capture, synchronous broker publish, and finalize count
  each call to that stage, including errors. For the seeded arm retain
  the start and end scrape cuts and the startup, poll and NOTIFY counts.
  The startup trigger contributes a zero duration. The poll and NOTIFY
  waits run from entering the select to consuming the trigger. An
  immediate follow-on pass adds no wakeup observation.
- Replay the J2 checker and phase join first. Feed each checked
  `phase-rows.json` array to `cmd/j9a-stage-histograms` on stdin and
  archive the resulting `durable_j9a_workflow_stage_seconds` text beside
  the runtime scrapes. This renders the four raw winning-attempt spans
  and scheduled-to-success total with a fixed offline role. Publish
  censoring, uncertainty and J2's quantitative results from the checked
  evidence. The histogram projection counts the complete joined rows
  only and leaves the raw durations available for replay.
- Both families use bucket upper bounds of 0.0001, 0.0005, 0.001, 0.005,
  0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300 and
  600 seconds, plus `+Inf`. Check counts, sums and cumulative buckets
  against the witnessed fixture and joined phase rows.
- In matched diagnostic runs during qualification, take relay CPU profiles
  and goroutine stacks while the queue is nonempty using the existing
  private pprof listener. Use equal five-second CPU captures and two
  bracketing goroutine snapshots per arm. Retain raw pprof, build identity,
  window and occupancy evidence. Disable active profiling during the rated
  windows. Use wall time and stage/queue evidence to distinguish blocking
  DB or broker time from CPU time. Review oldest dispatch age against the
  event queue and choose any priority change only from demonstrated
  contention and with fairness and checker review. If the evidence cannot
  separate competing stages, report the limiter as unresolved.
- For a demonstrated SQL hotspot retain representative before/after
  `EXPLAIN (ANALYZE, BUFFERS)` plans, query parameters, data shape, cache
  conditions and server/version settings. Execute mutating plans on
  disposable fixtures and keep this work outside measured windows.
  Publish “no tunable SQL hotspot” when supported. Any opt-in index
  requires registered migration scope, matched write-overhead measurement
  and independent checker results. Confirm one reviewed tuning candidate
  at most, on three fresh paired jobs with the same order, workload and
  eligible gain criterion. Preserve and publish the original comparison.

## Hosted budget and publication

Use only public GitHub-hosted Actions at $0 and a separate J namespace,
time and evidence ledger. Reserve the following runner minutes.

| Job | Count | Per-job forecast | Per-job hard cap |
| --- | ---: | ---: | ---: |
| Qualification and diagnostic controls | 1 | 125 | 150 |
| Initial pairs | 3 | 195 | 210 |
| J2 bridge | 1 | 110 | 120 |
| Fresh tuning confirmation, if admitted | Up to 3 | 195 | 210 |

A pair reserves 30 min setup, 75 min per arm (10 seeded, 37 load, 10
workflow drain, 5 checked closeout/export and 13 reset and verification)
and 15 min final replay, cleanup and upload. The bridge reserves 30 min
setup, 65 min for its single load arm and 15 min final closeout.
Qualification reserves 30 min setup, 80 min for a full A-volume episode,
controls, profiling and reset qualification, and 15 min closeout.
The initial forecast is 820 runner minutes with a 900-minute cap.
Conditional tuning raises these to 1,405 and 1,530 minutes. Cap complete
compressed evidence at 500 MiB per job and 4,000 MiB total. Before
dispatch and before each arm, forecast all remaining stages with the
greater of registered reservations and observed comparable stage times,
including final closeout. Stop with remaining cells unperformed if time,
storage, integrity, cleanup or admission checks cannot be met. Keep
collected evidence and the stop reason. Run no replacement automatically.

Publish under `experiments/portfolio/relay-throughput/<campaign-id>/`.
For every arm retain pins, commands, workload manifests, raw timestamps,
stage and resource evidence, rates and denominators, checked residuals,
checker verdicts and replay, budget, cleanup and artifact hashes. Publish
the ledger of planned, completed, invalid and unperformed IDs and
stage evidence, profiles and applicable query plans. Record all paired
ratios, individual rates and the min–max spread, all workflow-drain
outcomes and the separate bridge result.

- **Pass.** Report the registered gain only with three valid passing
  pairs, the behavioral controls and independent checks, and a valid bridge
  outcome, including a checked bridge expiry.
- **Fail or null.** Publish valid observations and which criterion failed.
  Keep valid checked expiries, absent gains and unresolved attribution in
  the record.
- **Invalid or unperformed.** Publish the failed gate, available diagnostics
  and excluded or unstarted cells. Withhold the campaign gain claim when
  its required evidence is incomplete. Preserve independently valid
  results with their exact scope.

## R446 hosted setup and budget disclosure

Qualification and measured pairs pull the digest-pinned candidate into
containerd on every `j9a-measure` node using J2's registry mirror configuration
and `ctr` pull command. J9a polls `crictl inspecti` for up to 30 seconds per
candidate or J2-locked image on each node to verify CRI registration. Numbered
command logs retain the pull and inspection output.
Before workload apply, J9a verifies that every rendered `Never`-policy
application or overlay image has a matching CRI repository digest on each
node. Missing candidate digests stop the job with `J9A_CANDIDATE_NOT_ON_NODE`.
The cleanup receipt records stop-time diagnostics failures in `diagnostics_gap`.
`cleanup_verified` reflects resource teardown.

| Campaign | Run | Reviewed head | Job | Disposition | Runner time consumed | Unperformed |
| --- | --- | --- | --- | --- | --- | --- |
| `j9a-q1-196a7995` | `46282237863`, attempt 1 | `196a799533fc0f1a4428b870be5451a462129902` | Qualification 0 | Invalid setup. The migration pod reported `ErrImageNeverPull`. | 6 min 46 s | Both seeded arms and the qualification workflow episode |
| `j9a-q3-60f049e2` | `46588220857`, attempt 1 | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` | Qualification 0 | PASS | 67 min 39 s | None |
| `j9a-q3-60f049e2` | `46598462265`, attempt 1 | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` | Pair 1 | INVALID / UNPERFORMED. `workflow-off` stopped on `command-119-docker-timeout` with evidence of a hosted I/O stall and invalid sender delivery. | 52 min 38 s | Off workflow verdict and both on episodes |
| `j9a-q3-60f049e2` | `46598462265`, attempt 1 | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` | Pair 2 | Completed. Valid pair, on/off 8.20×; see [results](j9a-q3-60f049e2/results.md). | 116 min 5 s (packet clock) | None |
| `j9a-q3-60f049e2` | `46598462265`, attempt 1 | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` | Pair 3 | Completed. Valid pair, on/off 8.91×; see [results](j9a-q3-60f049e2/results.md). | 112 min 10 s (packet clock) | None |
| `j9a-q3-60f049e2` | `46598462265`, attempt 1 | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` | Bridge 0 | Completed. Valid bridge, checked 600 s drain expiry; see [results](j9a-q3-60f049e2/results.md). | 55 min 39 s (packet clock) | None |
| `j9a-q4-7bf9b515` | `46662963702`, attempt 1 | `7bf9b51506757f1683b8be59cbfa371c146d2e90` | Qualification 0 | PASS | 67 min 53 s (hosted job clock) | None |
| `j9a-q4-7bf9b515` | `46676829309`, attempt 1 | `7bf9b51506757f1683b8be59cbfa371c146d2e90` | Pair 1 | UNPERFORMED. Bootstrap stopped on `bash exited 1`; see [results](j9a-q4-7bf9b515/results.md). | 1 min 58 s (hosted job clock) | Both arms |
| `j9a-q4-7bf9b515` | `46676829309`, attempt 1 | `7bf9b51506757f1683b8be59cbfa371c146d2e90` | Pair 2 | INVALID. `runner-io-fault` at `workflow-on` with 21.08% I/O PSI and 16.35% interval iowait; see [results](j9a-q4-7bf9b515/results.md). | 14 min 31 s (hosted job clock) | On workflow verdict and both off episodes |
| `j9a-q4-7bf9b515` | `46676829309`, attempt 1 | `7bf9b51506757f1683b8be59cbfa371c146d2e90` | Pair 3 | Completed. Valid pair, on/off 8.73×; see [results](j9a-q4-7bf9b515/results.md). | 126 min 23 s (hosted job clock) | None |
| `j9a-q4-7bf9b515` | `46676829309`, attempt 1 | `7bf9b51506757f1683b8be59cbfa371c146d2e90` | Bridge 0 | UNPERFORMED. Bootstrap stopped on `bash exited 1`; see [results](j9a-q4-7bf9b515/results.md). | 1 min 55 s (hosted job clock) | Legacy off arm |
| `j9a-q5-8f83fbba` | `46756571277`, attempt 1 | `8f83fbba456b1bf97d846bafea9c91fc25d2663c` | Qualification 0 | INVALID. `runner-io-fault` at `workflow-on` on the first joint crossing, with 10.62% I/O PSI `some avg10` and 11.42% interval iowait against the 10.0% floors. Cleanup passed. | 24 min 13 s (hosted job clock) | Both seeded arms |

Charge the consumed run to the registered budget. Qualification still
requires a reviewed exact main head and a fresh campaign ID.

### 2026-12-01 q5 hosted budget amendment

Claude approved this amendment in `REVIEW.md`, Round 937. Public
GitHub-hosted runner minutes cost $0. The cumulative cap for initial and
repair campaigns rises from 900 to 1,524 runner minutes. This admits
exactly one further full campaign, q5, with one qualification, three
pairs and one J2 bridge at the per-job forecasts and hard caps registered
in [Hosted budget and publication](#hosted-budget-and-publication).

The q1, q3 and q4 ledger charges total 623 min 37 s. The q5 forecast is
820 minutes. Adding the 900-minute q5 hard reservation gives a cumulative
hard reservation of 1,523 min 37 s, within the 1,524-minute cap.

Conditional tuning remains subject to separate review. This amendment
authorizes q5 only. Any campaign after q5 requires a new reviewed amendment.

## R480 runner I/O amendment for the next campaign

Register this rule before qualification at the next reviewed head. Apply it
symmetrically to both modes and both execution orders in the seeded
no-arrival service windows and matched J2 workflow episodes. Apply the same
rule in qualification and in the historical bridge workflow episode.

Read the runner's `/proc/pressure/io` and aggregate `/proc/stat` CPU line
together at a 15 s cadence. During workflow episodes, the attribution sampler
reads the runner before the PostgreSQL and Kafka probes, through the return
or unwind of the J2 drain exercise. For each seeded arm, take an initial
reading just before launching the armed command, sample every 15 s while it
runs, and take a final reading at checked return. This brackets activation
and the end of the measured service window, including short arms that end
between regular polls. The seeded sampler reads only those two proc files.
Both modes use the same instrumentation. The DB-clock activation marker,
release bracket, 600 s cutoff and durable publication denominator are as
registered above.

Classify an arm as **`runner-io-fault` (INVALID)** on the first sample with
both `some avg10` **≥10.00%** and interval iowait **≥10.00%**.
Iowait is 100 times the change in aggregate iowait ticks divided by the sum
of changes in user, nice, system, idle, iowait, IRQ, softirq and steal ticks
between consecutive retained runner samples. Guest ticks are already counted.
A first sample, a missing or malformed reading, regressing counters, or a
nonpositive tick interval cannot establish a crossing. Resume from a fresh
adjacent valid pair after a missing or malformed reading.

The q3 qualification and both completed pairs supply the healthy comparison.
The floors come from workflow streams only. The q3 seeded packets carry DB
and relay cgroup resource samples and contain no host PSI or aggregate
iowait samples for a seeded window. These are maxima across each retained
workflow stream, rounded independently to two decimals. The two maxima need
not occur in the same sample.

| q3 job | Workflow mode | Runner samples | Max `some avg10` | Max interval iowait |
| --- | --- | ---: | ---: | ---: |
| Qualification 0 | on | 184 | 0.31% | 0.47% |
| Pair 2, first | on | 190 | 1.19% | 0.91% |
| Pair 2, second | off | 196 | 1.05% | 0.90% |
| Pair 3, first | off | 194 | 0.60% | 0.55% |
| Pair 3, second | on | 184 | 0.49% | 0.53% |
| Bridge 0 | off | 195 | 0.80% | 0.62% |
| Pair 1, stopped | off | 151 | 78.85% | 78.62% |

The 10% floors leave more than eightfold headroom over both healthy maxima.
Pair 1 had 78 joint crossings. Its first was 16.10% pressure and 11.70%
iowait, 15.034 s after scheduled origin at the runner read's upper bracket.
At peak pressure, iowait was 71.35%. Requiring both signals corroborates
runner-visible I/O wait within the sample interval. The counters measure the
shared runner and cannot identify which workload or infrastructure component
caused the pressure.
Freeze the floors across qualification and measurement.

On a crossing, interrupt the seeded exec or signal the active workflow
sender to stop, then begin closeout without waiting for the scheduled end.
Record the invalid arm, unperformed cells and the crossing with its prior
sample bracket in `stop.json` and `status.json`. Retain the runner samples
in the packet and all main, health and sampler errors in `stop.json`.
Preserve partial sender records, terminal polls, retained PostgreSQL, Kafka
and runner samples, and available closeout state and errors. Report observed
application symptoms, including delivery
misses, backlog, database waits and any integrity or drain findings alongside
the runner classification. A crossing invalidates the pair and uses up its
first attempt. No selective retry. Sender, checker, scrape coverage and
checked drain validity requirements still apply. Pair 1's original packet
retains 1,003 non-accepted offers, 15,961 successful workflows and 11,377
unpublished outbox rows at stop. Its ledger disposition uses the original
sender-validity rule. The three-pair q3 campaign claim is withheld.

The pre-stop terminal observer continues after a transient `OSError`, with
each error retained. Fail with `J2_TERMINAL_POLL_GAP` when more than 30 s
elapses since the most recent successful poll completion or polling startup.
This covers two full 8 s command timeouts and their 4 s waits with room for
the recovery read. The check runs at polling boundaries and preserves the
existing command timeout. A missed read only widens the conservative
first-observed timestamp bound. The separate 5 s gate-series coverage and
the registered send, drain and checker rules still apply. The 15 s health
monitor tolerates two consecutive `OSError`s and fails closed on the third
with `J2_HEALTH_POLL_FAILURE_LIMIT`. A successful health poll resets the
counter. Resource or integrity findings stop on the first observation.

## R485 pre-arm setup retry

Before any cluster or measured arm exists, run the pinned J2 image and
exporter restore script for at most three attempts in the same hosted job.
Each attempt must pass the script's download, SHA-256 and unzip checks.
Prove the J9a ownership inventory is empty before each attempt. Wait 5 s
before attempt 2 and 10 s before attempt 3. Bound each attempt to 480 s
or the remaining registered setup time, whichever is shorter. Remove both
restore archives and both layout directories after each failed attempt and
retain every attempt's outcome and bounded command diagnostics in
`evidence/j2-restore-attempts.json`. A failed ownership check, cleanup failure,
expired setup budget or exhausted restore attempts stops the job with its
remaining arms unperformed. This setup retry may never run once any cluster
or measured arm exists. The no-measurement-retry and no-selective-repeat
rules still apply to every measured job and arm.

### q6 hosted budget and runner I/O amendment

Claude approved this amendment in `REVIEW.md`, Round 956. It applies to q6
only.

Charge q5 qualification 46756571277, attempt 1, INVALID at workflow-on,
24 min 13 s. Prior charges of 623 min 37 s bring the ledger to 647 min 50 s.
Authorize q6 only at $0 on public hosted runners. Forecast 820 min and
reserve 900 min, giving 1,547 min 50 s against a new 1,548-minute cap.
Retain existing per-job caps, storage limits and remaining-stage forecasts.
Require a fresh campaign ID and passing qualification at the exact reviewed
head before measurement. q7 and conditional tuning require separate review.
The q1, q3, q4 and q5 outcomes stay in the ledger. The three-pair gain claim
stays withheld until a campaign completes it.

Once per job, at bootstrap entry before builds, restore or cluster creation,
read the two R480 proc sources at 0, 15, 30, 45 and 60 s with no active probe.
Charge this minute to setup. Stop on confirmed pressure or incomplete screen
coverage. Record the reason, retain samples and mark every arm unperformed.
No rescreen, runner replacement or transfer of screen history into an arm.
Complete coverage is five valid readings whose four adjacent intervals each
span at least 14 s and less than 30 s. The typed stop reasons are
`J9A_RUNNER_SCREEN_PRESSURE` and `J9A_RUNNER_SCREEN_INCOMPLETE`. The screen
stops at the confirming reading, so a confirmed crossing takes precedence
over incomplete coverage. Otherwise it attempts every slot once and decides
after the last. It retains every reading, isolated crossing and interval span
in `runner-screen.json` and `stop.json`. The ownership proof and cleanup
receipt are those of R485.

Use the R480 joint thresholds and iowait calculation throughout q6.
A crossing requires both some avg10 >= 10.00% and interval iowait >= 10.00%.
Confirm on two consecutive crossings from three adjacent valid readings.
For confirmation each interval must span at least 14 s and less than 30 s
by the upper monotonic brackets, allowing cadence jitter but no skipped poll.
A noncrossing or ineligible interval breaks the streak. A missing or malformed
read breaks adjacency. Start fresh for each seeded window and workflow episode.
Retain the seeded return/deadline read even when its interval is too short.
Record all readings and isolated crossings. Include all elapsed service time.

Apply identically to qualification, both modes and orders, and the bridge.
On confirmation in an active arm, apply R480 runner-io-fault INVALID closeout.
Retain both crossing intervals and all three brackets. Independent sender,
integrity, coverage and drain gates retain their registered dispositions.
Publish every planned cell. Zero measurement retries or cross-campaign pooling.

Short seeded windows have limited coverage under this rule, in both modes and
orders. With the 15 s cadence a seeded window of about 41 s yields the armed
reading, one reading near 15 s, one near 30 s and a return reading about 11 s
after the last, so it holds at most two eligible intervals (the return interval
is shorter than 14 s). A seeded-window fault confirms only if both of those
intervals cross. A shorter stall is retained as an isolated crossing and does
not invalidate the arm.

This replaces R480's first-sample trip for q6 and leaves the other R480 text
(thresholds, iowait definition, closeout and the q3 floors) unchanged. The
rule lives in `scripts/j9a_runner_io.py`, which `j2_integrated_diagnostics`
re-exports. Only J9a uses it. J2's registered campaign code does not reach
`RunnerIOWatch`. q3, q4 and q5 are disclosed only as motivation. q4 pair 2
and q5 each stopped at their first crossing, and their retained sender
outcomes were all accepted, so persistence in q4 is unknown. q3 pair 1
showed a sustained stall with 78 joint crossings. The rule is frozen before
any q6 dispatch and is not tuned on q6 data.
