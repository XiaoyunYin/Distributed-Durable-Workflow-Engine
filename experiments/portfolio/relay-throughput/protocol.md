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
| `j9a-q7-30d30e9b` | `46925603293`, attempt 1 | `30d30e9bdee216e51502d7f3a165374fc581591e` | Qualification 0 | ABANDONED. Cancelled during qualification after `main` moved off its head, so it could never dispatch the observer or measurement stage. No verdict. | 34 min 58 s (hosted job clock) | All cells |
| `j9a-q7-57baff07` | `46931056997`, attempt 1 | `57baff07380f85585106d31ec5c4a5ccbd29431f` | Qualification 0 | WITHHELD. Stopped at `workflow-on` with `invalid J2 sender`: one `missed-deadline` among 21,002 offers, 42.735331 ms behind its slot. Drain passed and no `runner-io-fault` was registered; see [results](j9a-q7-57baff07/results.md). | 69 min 01 s (hosted job clock) | Observer qualification, pairs 1 to 3 and bridge 0 |
| `j9a-q8-799d53f2` | `47102485084`, attempt 1 | `799d53f26fec45c369ae4af1b4e5b6d2d9248154` | Qualification 0 | INVALID. `runner-io-fault` at `workflow-on`, 27.7 s into the workflow episode: two confirming 15 s intervals at 11.92% and then 22.48% I/O PSI `some avg10` with 11.87% and then 16.92% interval iowait, against the 10.0% floors. Cleanup passed. Campaign WITHHELD and J9a closed under the q8 closure rule; see [results](j9a-q8-799d53f2/results.md). | 18 min 42 s (hosted job clock) | Observer qualification, pairs 1 to 3 and bridge 0 |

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

## 2026-12-02 q7 amendment

**Registration for review, before q7 data.** q6 remains **WITHHELD**. Pair 2 off returned `invalid_gate_inputs` with a 5.934521 s step gap. Four scrapes reached the exporter and observed an unhealthy query. The SQL failure class is unresolved. Pair 2 on had a checked 600 s expiry. Pairs 1 and 3 and the bridge retain their individual results. The following rules apply only to a fresh campaign on the reviewed implementation head. Repository citations use `fdeff5e` unless a pin is named. `PLAN.md` and `REVIEW.md` refer to the main checkout. (`REVIEW.md:71060-71075,71081-71109`.)

### R499 — Preserve the reason for an INVALID step

When J2 returns a step status outside `pass` and `failed_gate`, retain that literal status before interpreting growth. Apply the same structured stop when independent per-series replay rejects step coverage. Preserve sender, checker and integrity failures at their existing gates. An eligible `failed_gate` or an evaluable step with overload unconfirmed remains reportable. The current adapter raises before the hosted workflow summary is written. (`scripts/j9a_workflow.py:144-173,192-230`, `scripts/j9a_hosted.py:1005-1021`, `scripts/j2_offline.py:357-381,395-416`.)

Write a versioned `step_stop` object into the packet's `evidence/stop.json`. The record has the following fields.

| Fields | Meaning |
| --- | --- |
| `schema=j9a.step-stop.v1`, `reason`, `campaign`, `head`, `kind`, `job`, `arm_index`, `mode`, `run_id` | Use a one-based arm index. Use reason `J9A_STEP_GATE_INVALID` for a rejected status or `J9A_STEP_COVERAGE_INVALID` for independent coverage failure after an accepted status. |
| `j2_status`, `cohort=step`, `start_ns`, `end_ns`, `offered`, `admitted`, `checked_success`, `in_window_success_count` | Copy the raw gate status and cohort counts. The step spans `[hold_end_ns, stop_ns)`. |
| `gate_maximum_gap_ns`, `allowed_maximum_gap_ns=5000000000`, `affected_series`, `series` | Retain J2's complete-sample maximum and, for every registered metric, its own `maximum_gap_ns` and one-based `empty_bins`. List each metric exceeding the bound or missing a bin. A rejected gate can have an empty affected list. |
| `failed_queries`, `failed_scrapes`, `health_count_window_ns`, `episode_path` | Copy the cell's counts of scrape observations with `j2_query_ok=0` and `up=0`, respectively, over `[origin_ns, stop_ns)`. Record both endpoints and the relative raw episode directory. Counts of SQL executions come from the exporter attempt stream below. |

Recompute from the retained schedule, cohort, raw Prometheus series and cell coverage. Record unavailable fields as null with the missing or malformed input named. Never infer a zero, a J2 status or a failure class from absent evidence. Keep the original typed stop through cleanup, including the stage, independent errors and cleanup outcome. Write `status=INVALID`, the classification, arm identity and reason to `evidence/status.json`. Identify the interrupted arm's *verdict* as incomplete and list subsequent unstarted cells separately. Retain completed sibling summaries and the checked residual for the interrupted arm. A stopped packet carries no successful summary for that arm and no sealed passing verdict. (`scripts/j2_integrated_evidence.py:108-119,127-175`, `scripts/j2_measure_telemetry.py:162-212`, `scripts/j9a_hosted.py:248-291,1116-1130,1286-1319`.)

The JSON report carries the complete object on the invalid job. Its printed table or adjacent reason identifies job, mode, cohort, raw status, observed and allowed gaps, affected metrics, empty bins and both failure counts. A reader can follow the packet path to the raw observations. Keep legacy stopped packets readable with their original reason. The campaign disposition includes the failed pair or bridge, with its gain claim **WITHHELD**. The regression fixture has a valid sender, six populated step bins, four reachable query-unhealthy scrapes, zero failed scrapes and a 5,934,521,000 ns gap. Require INVALID through hosted closeout and report rendering even with both other pairs passing and a valid bridge. (`scripts/j9a_report.py:290-296,346-372,469-539,542-565`, `tests/test_j9a_report.py:374-417`, `REVIEW.md:71093-71097`.)

### R500 — Qualify the observer on both full workflow episodes

After the regular exact-head qualification and before any measurement dispatch, run a separate first-attempt hosted job, `observer-qualification` job 0. It restores the qualified candidate and runs **off then on**, serially on one runner. Use the pair-1 load seed, a verified fresh state and unique origin and run ID per arm. Each arm sends 21,002 identities through the registered 120 s A warm-up, 1,800 s A hold and 300 s C step (13,702 before the step and 7,300 during it). Keep the regular qualification's seeded controls, profiling, reset and full on episode. The additional job contributes two workflow checks and zero measured pairs. (`protocol.md:47-59,106-128,186-195`, `scripts/j9a_workflow.py:80-97,144-173`, `scripts/j9a_hosted.py:1109-1130`, `internal/j9aharness/bundle.go:219-249,261-292`.)

For each candidate workflow arm, retain `evidence/profile/workflow-arm-<n>/exporter-attempts.jsonl` beside the raw scrape series. Emit one bounded record per serial collection with a sequence number, UTC start/end brackets, monotonic query duration in ns, outcome and failure class (`none`, `statement_timeout`, `context_deadline`, `connection`, `other_db`, `decode` or `unknown`). Use the most specific evidenced cause. Record the DB-returned `sampled_at` on success and null when no source timestamp was returned. Never substitute collection, HTTP or last-success time for a missing database timestamp. Retain attempt continuity, capture bounds and any truncation or collector loss. Keep stale-cache observations distinguishable from failed reads. Capture logs before reset or teardown, including on stop. A repeated scrape of a cached sample supplies no new database observation. Preserve the registered series and failed-read/stale scrape responses byte-for-byte for identical samples. (`experiments/portfolio/load-envelope/exporter/main.go:17-58,61-84,93-100`, `experiments/portfolio/load-envelope/exporter/main_test.go:12-48`, `scripts/j2_control_evidence.py:92-117`.)

**Acceptance.** Replay both raw episodes. For every series in `scripts/j2_qualify_volume.py:71-84`, require usable observations in all six step bins and **no gap greater than 5,000,000,000 ns in either arm**. Use distinct DB sample timestamps in the half-open step with the two window edges included for the gap calculation. Require the metric at a healthy scrape (`up == j2_query_ok == 1`), and apply J2's separate complete-sample gate across metrics. Exactly 5 s is eligible. Record the per-arm, per-series maxima and empty bins, the health counts and complete exporter attempt records. Require all existing hold coverage, sender, identity, live/offline checker, drain, cleanup, storage and replay gates. A checked expiry is eligible. An incomplete or failed qualification produces no admission receipt. (`scripts/j2_control_evidence.py:92-115`, `scripts/j2_measure_telemetry.py:162-221`, `scripts/j2_offline.py:332-380`, `scripts/j9a_workflow.py:144-165,192-229,245-268`, `protocol.md:130-148,224-231`.)

**Projection investigation before freezing the implementation head.** On a disposable representative database outside timed episodes, retain `EXPLAIN (ANALYZE, BUFFERS)` for the deployed function and its inner SELECT, including plan nodes, actual rows/loops, reads/hits, timing, namespace sizes, PostgreSQL settings/version and cache conditions. Exercise both arm shapes, including the legacy backlog around 1,813–2,012 unpublished rows and the 7,460-row residual. Compare plan cost in elapsed time with the 2 s statement limit and available failure evidence. Four unhealthy scrapes alone cannot attribute a SQL bottleneck. Keep the pinned projection unless the investigation identifies it as the bottleneck. (`experiments/portfolio/load-envelope/exporter/monitor.sql:12-43`, `protocol.md:196-202`, `REVIEW.md:71085-71091,71099-71107`.)

If a lower-cost projection is justified, put it in the J9a-only SQL path in the inventory. Retain before/after plans on the same data and differential results on recorded empty, active, backlogged and drained snapshots. Compare **every** returned value, type and metric mapping, including namespaced workflow counts, unpublished rows, zero/default and age of the oldest eligible current attempt, and all seven wait buckets. Evaluate both SELECT bodies against identical rows, statement time, backend identity and captured activity/wait rows. Live waits and age can change between statements even in one transaction. Also verify the installed function's live use of `statement_timestamp()` for sample time and age, microsecond exposition, restricted search path, grants and namespace isolation. Require exact equality and the full-volume coverage pass. Keep one serial read-only exporter connection, 2 s SQL timeout, 3 s client context, one-second ticker and scrape cadence, five-second stale handling and the registered resource limits. (`experiments/portfolio/load-envelope/exporter/monitor.sql:3-47`, `experiments/portfolio/load-envelope/exporter/main.go:17-28,35-84,93-99`, `scripts/j2_measure_telemetry.py:70-119`.)

**Profile boundary.** Build the candidate observer once during regular qualification from the J9a Go source below, using J2's pinned exporter build recipe and dependencies with that source staged at its COPY path. Retain its OCI layout, image digest, source/build hashes and installed SQL hash. Select this observer for both candidate qualifications and every measured candidate workflow arm. Use the original pinned SQL by default. J9a's hosted adapter owns image restore, node and running-digest verification, candidate SQL installation when selected, and a candidate preflight equivalent to J2's source, rendered configuration, live role/session, freshness and image checks. Verify the actual candidate source against its own receipt. Preserve J2's preflight for the bridge. (`experiments/portfolio/load-envelope/exporter/Dockerfile:1-9`, `scripts/j9a_hosted.py:422-463,620-649,681-713,983-1005`, `scripts/j2_verify_overlay.py:375-380,407-427,430-457`, `scripts/j2_measure_telemetry.py:122-159`.)

The historical bridge uses the J2 rebuilt runtime, worker, sender/checker, exporter lock and original monitor SQL from the pinned checkout. Record the candidate/bridge observer difference. J2 registered code, locks and profiles receive zero edits. Claude reviews the observer diff, immutable inputs and candidate/bridge equivalence before measurement, including success, failed read, stale and repeated scrape cases and the conditional SQL comparisons. Changing the bridge or J2 projection, exporter, lock, privileges, cadence or coverage semantics requires a separate prospective profile amendment, equivalence review and exact-profile qualification before use. (`experiments/portfolio/relay-throughput/harness.md:3-9,33-36`, `experiments/portfolio/load-envelope/exporter.lock.json:1-7`, `.github/workflows/j9a.yml:48-50,93-101`, `protocol.md:119-128`.)

### Dispatch, claim and J ledger

Use `j9a-q7-<head8>` with the first eight hexadecimal digits of the **reviewed merged implementation SHA**. Both qualifications and measurement must match the full SHA and campaign. Review both attempt-1 PASS receipts before dispatch. Bind the observer receipt to the regular qualification receipt, run IDs, workflow and job kinds, both packet/index hashes, runtime/worker/exporter digests, SQL hash, two episode identities and replayed coverage. Reject a missing, substituted or partial receipt. Recheck measured coverage independently in each arm. (`scripts/j9a_hosted.py:182-205,620-647,1182-1236`, `.github/workflows/j9a.yml:74-101,108-137`, `protocol.md:403-409`.)

Measure the three preassigned first-attempt pairs (off/on, on/off, off/on) and one fresh valid J2 bridge. Require the **unrounded seeded on/off rate ≥3.00× in each of the three valid completed pairs**, with matched workflow evidence, qualification controls and independent checks. The workflow cutoff is 600 s from scheduled send stop including 30 continuous seconds of quiet. Publish checked expiries and residuals. Retain q6's pre-arm screen and two-consecutive-joint-crossing I/O rule in both qualifications, pairs and bridge. Zero measurement retries, no rerun rule, no cross-campaign pooling and no counting surviving pairs toward an incomplete claim. R485 applies only before cluster/arm creation. Publish each planned cell and retain valid below-floor results. (`protocol.md:47-59,82-102,130-148,233-251,384-396,413-441`, `scripts/j9a_report.py:433-452,469-509`.)

**q6 actuals.** Charge attempt 1 by hosted job elapsed time, including the invalid job. Times below are GitHub's `started_at` and `completed_at`, UTC on 2026-12-02. Qualification was run 46793771132 and measurement was run 46802762130. (`REVIEW.md:70405-70419,71060-71075`.)

| Job | Start → finish UTC | J minutes charged |
| --- | --- | ---: |
| [Qualification 0](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46793771132/job/143162608897) | 02:18:41 → 03:24:39 | 65 min 58 s |
| [Pair 1](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46802762130/job/143193112076) | 03:29:14 → 05:31:13 | 121 min 59 s |
| [Pair 2, INVALID](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46802762130/job/143193112260) | 03:30:49 → 05:45:55 | 135 min 06 s |
| [Pair 3](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46802762130/job/143193112335) | 03:32:14 → 05:37:26 | 125 min 12 s |
| [Bridge 0](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46802762130/job/143193112289) | 03:32:00 → 04:32:24 | 60 min 24 s |

q6 consumed **508 min 39 s**. The prior 647 min 50 s brings the J9a line of the J ledger to **1,156 min 29 s**. The 1,548-minute authorization was for q6 only. Request the following public hosted reservation at $0, subject to separate owner/budget review before dispatch. (`protocol.md:206-231,403-411`.)

| q7 job | Count | Forecast per job (min) | Hard cap per job (min) |
| --- | ---: | ---: | ---: |
| Regular qualification and controls | 1 | 125 | 150 |
| Observer qualification, two workflow arms | 1 | 125 | 150 |
| Measured pair | 3 | 195 | 210 |
| Historical bridge | 1 | 110 | 120 |
| **Total** | **6** | **945** | **1,050** |

Of this total, 820/900 min covers the regular campaign and 125/150 min covers only the additional job. Its workflow-only forecast reserves 8 min for restore/setup, 37 load + 10 drain + 2 checked export + 2 reset/verification per arm, and 15 min for closeout/upload. This schedule uses the regular qualification's built artifacts. Reforecast before dispatch and before each arm using the greater of each stage reservation and comparable observed duration, including reset, logging and packaging. Charge all elapsed time. The other five jobs keep their existing stage reservations. Keep 500 MiB compressed per job, 4,000 MiB total and the existing 80% projected measurement packet admission limit. Count both observer arms and their diagnostics in storage forecasts. (`protocol.md:211-231`, `internal/j9aharness/plan.go:27-48,52-78`, `scripts/j9a_hosted.py:293-324,1000-1032`, `scripts/j9a_packet.py:145-184`.)

The cumulative forecast is **2,101 min 29 s** and the cumulative hard reservation is **2,206 min 29 s**. Request a q7-only cumulative ceiling of **2,207 runner minutes**. Release unused reservations and post actuals per job. No tuning or replacement job is included. If the budget cannot admit both observer arms, their evidence is incomplete or either exceeds the coverage bound, stop before measurement. Publish **WITHHELD**, the failed gate, raw available evidence, charges and all unperformed cells. For a pre-measurement stop the report accepts the qualification stop as evidence, lists pairs 1–3 and bridge 0 as unperformed, and keeps qualification outside the measured packet list. If a measured arm later fails coverage, publish the incomplete campaign under the same rule. J9c remains pending for an explicit D039 owner decision. (`protocol.md:224-251,403-411,437-441`, `PLAN.md:3734-3742,4046-4054`, `REVIEW.md:71089-71109`.)

### Implementation paths and D039 merge order

The following is the complete planned source diff, including this registration and the separate local handoff. Qualification packets, hashes, plans and campaign reports are generated evidence under the existing publication rule (`protocol.md:233-251`). The J4/J7/J10 columns cover the actual J4 inputs, J7 manifest and J10 manifest **and** generator, including newly matching files.

| Path | J4 | J7 | J10 | J9a trees | Protected prefix¹ |
| --- | --- | --- | --- | --- | --- |
| `experiments/portfolio/relay-throughput/protocol.md` (registration) | No | No | No | All | — |
| `.github/workflows/j9a.yml` (dispatch, receipts and tooling checks) | No | No | No | All | Yes |
| `scripts/j9a_workflow.py` (step replay and typed stop) | No | No | No | All | Yes |
| `scripts/j9a_hosted.py` (profile selection, exporter build/restore, episodes, closeout and admission) | No | No | No | All | Yes |
| `scripts/j9a_packet.py` (observer receipt, packet size and stop retention) | No | No | No | All | Yes |
| `scripts/j9a_report.py` (stopped-arm reporting) | No | No | No | Later | Yes |
| `cmd/j9a-harness/main.go` (dry-run job inventory) | No | No | No | All | — |
| `internal/j9aharness/plan.go` (observer job and forecast) | No | No | No | All | — |
| `internal/j9aharness/bundle.go` (two workflow-only arms and receipt replay) | No | No | No | All | — |
| `internal/j9aharness/bundle_test.go` (job identity, budget and replay cases) | No | No | No | All | — |
| `tests/test_j9a_harness.py` (hosted stop, observer admission, profiles and SQL equivalence) | No | No | No | All | — |
| `tests/test_j9a_report.py` (structured and legacy stopped packets) | No | No | No | Later | — |
| `experiments/portfolio/relay-throughput/observer/main.go` (candidate exporter) | No | No | No | New | — |
| `experiments/portfolio/relay-throughput/observer/main_test.go` (collection and scrape equivalence) | No | No | No | New | — |
| `experiments/portfolio/relay-throughput/observer/monitor.sql` (only on demonstrated SQL bottleneck) | No | No | No | New | — |
| `REVIEW.md` (main-checkout handoff only) | No | No | No | Absent | — |

¹ All = present at `2d6024a`, `8f83fbb`, `0a70b40` and the measured q6 head `824ad01f`. Later = present at the last three. New and Absent = in none of those trees. Prefix is the additional Round 867 path screen. Active freeze clearance is checked separately at restack. Sources: `deploy/j4/campaign.py:50-52,80-103`, `deploy/j7/candidate.json:6-17`, `deploy/j10/candidate.json:6-444`, `internal/j10promotion/candidate.go:16-23,44-85,91-100`, `REVIEW.md:67088-67090,67098-67103,70859-70861,71060-71062`.

Sol takes the implementation after the current J6 local build. Keep it on the q7 branch while an intersecting freeze applies. Before merge and again before dispatch, compare the entire actual diff, including new paths, with all four inventories on the restacked head. A changed path set or profile requires review of the revised audit. Merge the reviewed J9a repair per task after the applicable J9a freeze clears, preserve the historical pins, then qualify the resulting exact main head. The planned diff requires no J4, J7 or J10 reseal. Serialize heavy hosted campaigns. Reviewed valid J9a evidence precedes J9c measurement. Where subsequent seals overlap, prefer J9c → J20/R6 → J6, with J6 restacked after J4 and J10 measurement and relevant freeze clearance. (`PLAN.md:3734-3752,4025-4035,4046-4054`, `docs/DECISIONS.md:2045-2055`, `REVIEW.md:71109`.)

## 2026-12-02 q8 amendment

**Registration for review, before q8 data.** q7 is **WITHHELD**. Its regular qualification stopped at `workflow-on` with `invalid J2 sender`: one of 21,002 offers was refused as `missed-deadline`, 42.735331 ms behind its slot. The observer qualification, pairs 1 to 3 and bridge 0 are unperformed. The [q7 results record](j9a-q7-57baff07/results.md) holds the evidence and charges. Claude decided this registration in `REVIEW.md`, Round 1058, on a read-only design consult. Repository citations in this section use `57baff0` unless a pin is named. `PLAN.md` and `REVIEW.md` refer to the main checkout.

### Registration

Register **exactly one** further campaign, `j9a-q8-<head8>`, with the first eight hexadecimal digits of the reviewed merged implementation SHA. The head must include this amendment and the code change below, merged to `main` and reviewed. Both qualifications and every measurement job must match the full SHA and the campaign. No second q8, no q9 and no tuning or replacement job are registered. Any later campaign needs a new reviewed amendment.

**Every scientific rule is unchanged from q7.** The following apply to q8 as registered, with no new threshold, tolerance or classification:

- **J2 sender validity.** J9a imports J2's rule: `sender_valid` is false for any entry in the sender's `timing_exceptions`, any request outside its slot, any remaining intent or any torn or unclosed journal. A single `missed-deadline` fails it. There is no lateness tolerance, no isolated-miss allowance and no reclassification of a timing exception as not counted. (`scripts/j2_integrated_evidence.py:86-90`, `scripts/j9a_workflow.py:413`.)
- **Runner I/O.** The R480 floors of 10.00% for I/O PSI `some avg10` and interval iowait, the q6 two-consecutive-crossing confirmation, the once-per-job bootstrap screen and the symmetric application to qualifications, seeded windows, workflow episodes, pairs and the bridge. The q3 floors stay frozen.
- **R499 and R500.** The structured step stop and the full observer qualification, off then on, before any measurement dispatch.
- **Coverage, drain and floor.** The 5,000,000,000 ns coverage bound, the 600 s drain cutoff with 30 continuous seconds of quiet, the three preassigned first-attempt pairs (off/on, on/off, off/on), one fresh valid J2 bridge and the **unrounded 3.00× seeded on/off floor in each of the three valid completed pairs**. Zero measurement retries, no rerun rule and no cross-campaign pooling. R485 applies only before any cluster or measured arm exists.
- **Disposition.** Publish every planned cell and retain valid below-floor results. Withhold the gain claim when required evidence is incomplete.

Round 1058 considered amending how an isolated sender timing miss is classified and rejected it. It would change the delivered-load contract that the J2 comparison and J9c rest on, one tail event cannot calibrate a lateness threshold, and a pressure-only rule gives no relief for q7, which had no registered I/O fault. q8 therefore keeps the strict rule and accepts that it may stop for the same reason. The read-only consult estimated roughly a 50% chance, within a wide range of about 14% to 79%, that all ten workflow episodes clear the sender gate. The chance of a fully valid campaign is lower and cannot be estimated reliably. That figure is a planning input. It is not evidence for any result.

### Code change

Live admission and replay each carried a literal q7 campaign check. They change together so that q8 receives every q7 verifier check and none is skipped:

| Path | Change |
| --- | --- |
| `scripts/j9a_hosted.py` | `CANDIDATE_CAMPAIGN_VERSIONS = ("q7", "q8")` selects the candidate observer in `verify`. `LIVE_CAMPAIGN_VERSIONS = ("q8",)` limits live admission to the open registration, so q7 replays but cannot be dispatched again. The exact `j9a-<version>-<head8>` form is required. |
| `scripts/j9a_packet.py` | Storage-forecast diagnostics no longer name q7. No limit changes. |
| `internal/j9aharness/bundle.go` | Replay applies the job-identity, observer-member and observer-campaign checks to exactly the q7 and q8 campaign IDs bound to the job head. |
| `tests/test_j9a_harness.py`, `tests/test_j9a_report.py`, `internal/j9aharness/bundle_test.go` | Wrong head, wrong attempt, substituted receipts and campaign versions, candidate and bridge observer selection for q7 and q8, historical q7 replay, rejection of q9, q6 and malformed IDs at admission, and a fixture of the q7 stop shape that must fail `sender_valid`. |

The rule is an explicit two-entry list, not a pattern over any `qN`. The change leaves `.github/workflows/j9a.yml`, J2's registered code, locks and profiles, the candidate observer and the campaign schedule untouched. The workflow takes the campaign ID as an input and needs no edit. Historical q1 to q6 replay is unchanged, because those campaigns were never candidate-observer campaigns.

### Sequencing and freeze

Serialize heavy hosted campaigns (D039: one heavy hosted campaign at a time). **q8 runs after J10 has its hosted slot.** Freeze `main` from the dispatch of the regular q8 qualification until the measurement dispatch, so the reviewed head stays `GITHUB_SHA` for every stage. Merge nothing to `main` in that window, including documentation. A merge in the window leaves the workflow unable to dispatch the remaining stages at the campaign head, as happened to the abandoned q7 run `46925603293`. That ends q8 as WITHHELD with its remaining cells unperformed, and no replacement is registered. Dispatch the stages as q7 specified: regular qualification, then the observer qualification, then the measurement run, with Claude reviewing both attempt-1 PASS receipts before measurement.

### Budget

Public GitHub-hosted runner minutes cost $0. The q7 forecast and reservation are re-registered for q8 per job, with the existing per-job hard caps, 500 MiB compressed per job, 4,000 MiB total and 80% projected measurement packet admission limit:

| q8 job | Count | Forecast per job (min) | Hard cap per job (min) |
| --- | ---: | ---: | ---: |
| Regular qualification and controls | 1 | 125 | 150 |
| Observer qualification, two workflow arms | 1 | 125 | 150 |
| Measured pair | 3 | 195 | 210 |
| Historical bridge | 1 | 110 | 120 |
| **Total** | **6** | **945** | **1,050** |

Reforecast before dispatch and before each arm with the greater of each stage reservation and comparable observed duration, and charge all elapsed time, as for q7. Stop with the remaining cells unperformed if time, storage, integrity, cleanup or admission checks cannot be met.

**Ledger basis.** The J9a line of the J ledger carries forward the per-campaign charges published in the q5, q6 and q7 amendments and results records. It is not an independently reconciled lifetime total over every J9a dispatch.

| Ledger item | Runner time |
| --- | ---: |
| Pre-q7 ledger: q1 6 min 46 s, q3 404 min 11 s, q4 212 min 40 s, q5 24 min 13 s, q6 508 min 39 s | 1,156 min 29 s |
| q7 regular qualification, run `46931056997` | 69 min 01 s |
| q7 abandoned qualification, run `46925603293` (hosted job 16:26:54 to 17:01:52 UTC) | 34 min 58 s |
| **Ledger after q7** | **1,260 min 28 s** |
| q8 forecast (cumulative 2,205 min 28 s) | 945 min 00 s |
| q8 hard reservation | 1,050 min 00 s |
| **Cumulative hard reservation with q8** | **2,310 min 28 s** |

The unused q7 reservation is released, and the q7-only ceiling of 2,207 runner minutes closes with q7. Request a **q8-only cumulative ceiling of 2,311 runner minutes**. It admits the 1,050-minute reservation on the 1,260 min 28 s ledger and nothing more. Post actuals per job and release unused reservation.

### Closure

If q8 is incomplete or WITHHELD for any reason, **the J9a technical campaign closes**. No further J9a campaign, amendment or tuning job is registered. The seeded ratios from earlier campaigns keep only their individual scope: q3 8.20× and 8.91×, q4 8.73× and q6 pairs 1 and 3. Publish the failed gate, the valid observations with their exact scope, the charges and every unperformed cell. A pre-measurement stop publishes its qualification stop outside the measured packet list, as q7 does. J9c then goes to the owner for an explicit D039 decision. J9c remains pending until a complete valid campaign or that decision.

### q8 outcome and ledger

**Recorded 2026-12-03, after q8 data.** q8 is **WITHHELD** and the J9a technical campaign is **closed** under the rule above. The regular qualification, run `47102485084` at head `799d53f26fec45c369ae4af1b4e5b6d2d9248154`, stopped at `workflow-on` on `runner-io-fault`: two consecutive 15 s intervals crossed both unchanged R480 floors (11.92% and 22.48% I/O PSI `some avg10`, with 11.87% and 16.92% iowait, against 10.00%). The observer qualification, pairs 1 to 3 and bridge 0 are unperformed. The [q8 results record](j9a-q8-799d53f2/results.md) holds the evidence. No scientific rule, threshold or classification was changed.

The owner decided on 2026-12-03 to drop J9c and close J9a. The earlier seeded ratios keep only their individual scope, and no campaign-level gain claim is made.

| q8 ledger item | Runner time |
| --- | ---: |
| Ledger after q7 | 1,260 min 28 s |
| q8 regular qualification, run `47102485084` (hosted job 12:07:20 to 12:26:02 UTC) | 18 min 42 s |
| **Ledger after q8** | **1,279 min 10 s** |
| q8 hard reservation (1,050 min 00 s) less actual | 1,031 min 18 s released |

The unused q8 reservation is released, and the q8-only ceiling of 2,311 runner minutes closes with q8. No further J9a reservation is requested. The cost remains $0 on public GitHub-hosted runners.

### Implementation paths

The planned diff is this registration, the [q7 results record](j9a-q7-57baff07/results.md), the ledger rows above and the code and tests in the table. None is in the J10 candidate inventory (`deploy/j10/candidate.json` `files`, or the generator's `hostedFiles` and `hostedDirs`), the J7 `sealed_files` or the J4 tracked inputs, so no reseal is planned. Compare the actual diff, including new paths, with the J4, J7 and J10 inventories on the restacked head before merge and again before dispatch. A changed path set requires review of the revised audit.
