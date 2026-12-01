# J9b relay requalification and soak protocol

Slice 0 registration draft for Claude review. It was written by the Sonnet
builder, base `eb15377`, 2026-11-30. There are no J9b observations in this
document. Hosted qualification and measurement require Claude's review of this
registration, the sealed candidate and the J9b workflow and tooling, and the
admission checks in [Admission](#admission). Items marked
`TBD-by-Claude-review` are not fixed by evidence available to the drafter and
are listed again in [Open registration items](#open-registration-items).

**Why a separate file.** The [J9a protocol](protocol.md) is the registration
under measurement, and it says J9b needs a separate reviewed registration.
This file leaves that text byte-identical, can be sealed into the J9b campaign
manifest by its own commit hash, and lets Claude review J9b without reopening
J9a. PLAN.md J9b accepts either a distinct J9b section or its own slice 0.
Both files sit under `experiments/portfolio/relay-throughput/`, so the J9a
workflow's path filter also runs the J9a tooling job on a pull request that
touches this file. That job is harmless and is not a J9b gate.

## Purpose, independence and claim

J9b requalifies the repaired relay profile at the full warm-up, soak and step
volume of one registered rate. It then runs a 30-minute stable soak, a valid
300-second overload step and an identity-reconciled drain, under the J2
sender, the J2 quiet-interval drain rules and the independent J2 checker. The
subject is the J9 repaired relay candidate (`RUNTIME_RELAY_FULL_BATCH_LOOP=1`)
on the J2 rebuilt registered worker, overlay, workload and observer.

**Independence from J9a.** J9a's measurement is running and its result is
unknown when this is registered. J9b takes from J9a only reviewed code and
tooling. It takes no gain figure, rate, stage time, threshold or outcome from
J9a measurement, and no J9a result can change a rate, gate or wording here. A
tooling or relay defect found by J9a becomes a review finding and a candidate
change. It never edits the registered values below. J9b proceeds whether J9a
reports a gain, a null result or a failed criterion, provided the admission
checks pass. J9b publishes no comparison with the legacy relay or with J9a. If
J9a independently supports a comparison, it is reported from J9a's own record,
separately. J2's published rebuilt-profile numbers may be quoted as history,
labelled with their campaign, runner and digests. J9b draws no ratio or gain
from them, because they are not same-runner pairs.

### Frozen public claim

Publish this sentence per job only when that job passes every measurement gate
in [Job verdict](#job-verdict). Fill the bracketed fields from the checked
replay and change no other word.

> **J9b soak, repaired-relay candidate profile, job [n] of 3 ([k] of 3 jobs
> qualified).** Observed [X] completed workflows/s at [p99 or labelled p95]
> [Y] s for 30 min at an offered 7.136 workflows/s for the registered short
> workload, with the repaired relay (`RUNTIME_RELAY_FULL_BATCH_LOOP=1`) and
> stage timings on, on single-node kind with PostgreSQL, Kafka and workers
> colocated on one shared GitHub-hosted runner ([cores] vCPU), admission
> disabled. The hold was followed by a valid 300 s overload step (overload
> [confirmed or unconfirmed]) and an identity-reconciled drain that finished in
> [D] s including 30 s of quiet. Live and offline checker verdicts matched.

X counts distinct hold-scheduled workflows with final-revision SUCCEEDED inside
the 1,800 s hold, divided by 1,800. The offered rate bounds it, so X is not a
capacity figure. Y is the bounded end-to-end latency of the hold-scheduled
workflows, including successes during the step or drain. Use p99 only when its
population has at least 200 values for that job, otherwise use p95 and label it.
Publish the three jobs' individual values, denominators and min–max spread
only when all three qualify. Never quote the best job alone.

Prohibited labels: engine capacity, maximum or sustainable throughput,
production throughput or SLO, multi-node scale, HA, exactly-once delivery,
provider performance, and any "faster than" or "fixed" statement about the
legacy relay.

### Publishing a failure

Every non-passing outcome is published as a result with the failed gate and
evidence path, in the same ledger as passes. A failed attempt is never
replaced. Publish this form, filling the fields:

> **J9b [qualification or soak job n] result: [gate ID] failed.** [One
> sentence of the observed value against the registered bound.] The candidate
> was [runtime digest prefix], the offered rate 7.136 workflows/s, and the
> profile and limits are those of this protocol. Evidence: [path]. No soak
> sentence is published for this job.

- **Qualification failure** (any Q gate): publish the failure form with the Q
  gate. Dispatch no soak job. Repair under review, then register a new campaign
  ID. The failed run's evidence and the runner time it used stay in the ledger.
- **Soak failure** (hold gate): publish the J2 "diagnostic only" form for that
  job. It reports the in-window numerator over 1,800 s, the bounded latency,
  counts, the step and drain verdicts, and the residuals, beside the failed gate.
- **Step failure** (invalid step): publish what delivered. An invalid step
  withholds the sentence, and the hold numbers are labelled diagnostic.
- **Drain failure** (a valid checked expiry at 600 s): a result. Publish the
  checked residual: unpublished rows, outstanding workflows, active claims and
  missing keys. It withholds the sentence.
- **Integrity, checker, headroom, timeliness or replay failure**: publish the
  gate. Withhold the sentence and mark any numbers diagnostic. A checker
  mismatch makes the job invalid, not a pass.
- If no job qualifies, publish a limitation sentence in the J2 form: "In [k]
  of 3 J9b jobs, [gate]. Zero of three jobs qualified for a soak observation."

## Rate selection

**Rule (frozen now, evaluated on J2 evidence only).** J9b runs exactly one
rate: the highest J2 grid rate that (1) passed the complete J2 cell criteria
in all three J2 jobs, and (2) has a continuous-episode upper bound
`ceil(120 R) + ceil(1800 R) + ceil(300 C)` within a volume at which J9b's own
observer and live/offline checker qualification passes on the repaired profile.
Condition 1 uses only J2's published
[results](../load-envelope/j2-load-envelope-v1/results.md). Condition 2 is the
J9b qualification gate Q4. The rule has no input from J9a measurement.

| Rate | Offered/s | Arithmetic | Identities | J2 cell result (legacy relay) | J9b |
| --- | ---: | --- | ---: | --- | --- |
| A | 7.136100570066256 | 857 + 12,845 + 7,300 | 21,002 | pass in jobs 1, 2, 3 | **run** |
| AB | 10.091970208646075 | 1,212 + 18,166 + 7,300 | 26,678 | pass in jobs 1, 2. Gate failure in job 3 | not run |
| B | 14.272201140132513 | 1,713 + 25,690 + 7,300 | 34,703 | drain failure in all three jobs | not run |

C is 24.33102566649034/s. `ceil(300 C)` = 7,300 for every row. The first term
is the 120 s warm-up, the second the 1,800 s hold. For A the warm-up and hold
together are 13,702 arrivals over 1,920 s, and the step adds 7,300 over 300 s,
for **21,002** planned identities per episode. A job's identity set is 21,002
planned, sent, admitted and succeeded keys, plus any committed timeout
identities.

- A is the J2-selected soak rate under J2's own rule, so J9b needs no new
  selection judgment. The rule picks A even if J9a gains are large.
- AB fails condition 1: it gate-failed in J2 job 3. Its volume of 26,678 was
  qualified for the legacy profile only.
- B fails condition 1, and it needs a fresh observer and checker qualification
  at 34,703 identities. As an extrapolation, not evidence, scaling J2's
  26,678-identity checker peaks linearly gives about 1.38 GiB live and about
  1.41 GiB offline `VmHWM` at 34,703. The J2 gate is 1.4 GiB. That is a reason
  to expect B to need checker work first.
- J2's conditions 1 and 2 were evaluated on the legacy relay. A higher rate on
  the repaired relay needs a repaired-profile grid and its own volume
  qualification, and is out of J9b. Such a run would be a separately reviewed
  registration.

## Frozen profile and pins

J9b reuses the J2 rebuilt registered deployment and workload exactly as J2's
[Frozen deployment and workload](../load-envelope/protocol.md#frozen-deployment-and-workload)
table states, with these differences only: the candidate runtime image, the
relay's two environment variables below, and the J9a stage-timing instrumentation.

- **Relay mode.** The J9b profile sets `RUNTIME_RELAY_FULL_BATCH_LOOP=1` and
  `RUNTIME_J9A_STAGE_TIMINGS=1` on the relay deployment through the rendered
  overlay, as J9a's `configure()` does (`scripts/j9a_hosted.py`). It sets no other
  opt-in switch. Verify in the rendered overlay, in the running relay pod
  environment and in the relay's reported effective mode. Verify that every other
  opt-in variable in `deploy/runtime-switches.json` is absent or `0` in rendered
  and running configuration, and that K manifests and the registry are
  byte-identical to the reviewed head. Any drift stops the job
  (`J9B_RELAY_MODE_DRIFT`). Timings are on because J9a's measured `on` arm used
  them. The soak claim then covers exactly that configuration, and the
  instrumentation's overhead is not separately measured. Disclose both facts.
- **Profiling.** Run no pprof capture during the rated windows.
- **Admission and workload.** Admission is disabled (`DUR050_ADMISSION_*` absent,
  verified rendered and running). Use J2's short mix, four worker slots, and the
  J2 sender in the precommit-v1 dispatch lane with the R422 half-open slot rule.

| Pin | Value | Status |
| --- | --- | --- |
| J2 tooling head | `df1bc3117d0d903a69b4a052aa61f95f30a3ffa8` (as `J2_HEAD` in `j9a.yml`) | fixed, unchanged unless review records a reason |
| Accepted J2 replay and receipt | SHA-256 `117260e0…0196` and `acdef337…f6f2` (as in `j9a_hosted.py`) | fixed |
| Worker image | `localhost:5001/dur053-worker@sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20` (`images.lock.json`) | fixed |
| Candidate runtime image | built in qualification from the reviewed head, restored by digest in every soak job, running `imageID` verified | TBD at admission |
| Exporter | `localhost:5001/j2-exporter@sha256:be3665b8…76bf8` (`exporter.lock.json`) | fixed |
| Prometheus | v3.13.0, SHA-256 `c6b27ea434f8389bfe233fbc7be381cf50587c286e871bc842008f5a1b1908a7` | fixed |
| Checker | standalone binary SHA-256 `823646d3fbd3584b6d22d305ab7aefd4d3f74f9b4e6e12f5604b122bc7be717e`, `GOMEMLIMIT=1200MiB` (`checker.lock.json`) | fixed |
| kind node, PostgreSQL, Kafka, add-ons | `deploy/k8s/tools.lock.json`, hashed in the manifest | fixed |
| J2 sender build | `j2-sender-build.json` for `J2_HEAD`, dispatch journal `precommit-v1` | TBD at qualification |
| Campaign ID, reviewed head, seeds | `j9b-<head8>`; seeds from J2's first-31-bits-of-SHA-256 rule on `<campaign>/job-<n>/soak`, recorded before dispatch | TBD at admission |
| Qualification receipt SHA-256 | of `qualification.json`, supplied as a dispatch input | TBD at qualification |
| Schema, overlay, rendered manifests | per-job SHA-256, equal to the qualification receipt's | TBD at qualification |

Retain intended and running digests, environment and effective-mode evidence,
rendered overlay, migration and schema inventories (including the J-only
migrations of the opt-in profile), and resource limits for every job.

## Hosted execution

Public GitHub-hosted Actions only, $0, no AWS, in a separate J namespace, time
and evidence ledger outside the K3–K7 ledger. One runner per job. Every job is
a first attempt: `github.run_attempt == 1`, `github.sha == reviewed_head`,
`workflow_dispatch`, public repository, hosted runner. No retries, no
replacement jobs, no substituted cells and no dropped outliers. All three soak
jobs are reported even if one is the outlier. A failed job's partial journals,
diagnostics and stop reason are retained and published.

| Job | Count | Content | Forecast (min) | Hard cap (min) |
| --- | ---: | --- | ---: | ---: |
| Qualification (`Q`) | 1 | Full A→C episode, repaired mode, unmeasured. Observer and checker volume qualification, headroom and timeliness gates, gate controls and reset | 120 | 150 |
| Soak (`S1`, `S2`, `S3`) | 3 | One fresh A→C episode in repaired mode, checked drain and replay | 100 each | 120 each |

- **Soak forecast, per job:** 30 setup (checkout, J2 image restore, candidate OCI restore
  and node pull, bootstrap; J9a's measured-job setup reservation) + 37 traffic
  (2,220 s) + 10 drain (600 s cutoff) + 3 expiry-evidence reserve (J2
  `budget.json`) + 15 checked export, teardown and upload + 5 verdict and
  replay = **100**. The 120-minute cap leaves the same 20 minutes of margin
  as J2's registered lane (90 forecast, 110 cap).
- **Qualification forecast:** 30 setup including the candidate build + 37 + 10 + 3
  + 15 + 25 for controls, offline replay, reset and verification = **120**. The
  cap is J9a's qualification cap. J9a's qualification job used 3,744 s with two
  seeded arms, so these are reservations and not timings.
- **Campaign total:** 120 + 3 × 100 = **420 forecast** runner minutes, cap
  150 + 3 × 120 = **510**. Every cap is under J2's 350-minute per-job campaign
  cap. Compressed evidence is capped at 500 MiB per job and 2,000 MiB in total.
- **Per-job refusal.** Before the first request, forecast the remaining stages
  using the greater of the reservation and the observed comparable stage time
  from the qualification receipt. Do not send unless
  `elapsed + remaining forecast ≤ cap`. Re-forecast before the step and before
  closeout. If time, storage, integrity, cleanup or admission cannot be met, stop
  with the remaining cells unperformed and record the reason. Run nothing
  automatically in its place.
- **Order and concurrency.** `Q` runs first and alone. Dispatch the soaks only after
  Claude reviews Q's receipt (exact-candidate admission, as in J9a). `S1–S3`
  run as a matrix with fail-fast off, on independent runners, with one
  concurrency group per campaign. There is no cross-job barrier, since there is
  one rate and J2's grid-selection exchange is not needed. A job's verdict
  never depends on another job.
- **Single-use dispatch.** The first measurement run in which any soak job sends a
  request consumes the campaign. A run in which no job sent a request, verified
  from the sender journals, may be redispatched only after review, at a reviewed
  head, with a new campaign ID. List every dispatch in the campaign manifest.
  Replays may repeat from frozen artifacts, and each replay is retained.

### Reused tooling and new work items

Reused, unchanged: the J2 sender (`cmd/j2-sender`, `j2_build_sender`), schedule,
step-rehearsal and drain tools (`j2_schedule`, `j2_step_rehearsal`,
`j2_drain`, `j2_dispatch_journal`), overlay, exporter and telemetry
(`j2_verify_overlay`, `j2_measure_telemetry`), attribution samples
(`j2_integrated_diagnostics`), the independent checker and its lock
(`j2_checker`, `checker.lock.json`), `j2_integrated_evidence.summarize_episode`,
the J2 qualification resource sampler, the J9a stage-histogram projector
(`cmd/j9a-stage-histograms`), the J9a packet pack/unpack (`scripts/j9a_packet.py`)
and the J9a candidate OCI build and node-pull path (`scripts/j9a_hosted.py`,
R446 checks). Do not edit the J9a files.

New work items (design only here; none is built by this registration):

1. `.github/workflows/j9b.yml`: modes `qualification` and `measurement`, the job
   matrix and caps above, the same admission checks as `j9a.yml`, a `tooling` PR job
   (go test, `mypy --strict`, ruff, pytest including positive and mutated
   bundles), and a path filter that does not collide with the J9a filter.
2. `scripts/j9b_hosted.py`: a soak `Job` that reuses or subclasses the J9a job
   bootstrap, relay configuration, candidate image, node verification and
   `workflow()` episode runner, with admission for `j9b-` campaign IDs,
   campaign/job numbers 0 and 1–3, a single `on` arm and J9b forecast kinds.
   It needs a J9b schedule wrapper with run IDs `j9b-<campaign>-<job>-on`, since
   `j9a_workflow.schedule` and `replay_episode` hard-code J9a names, the bridge
   suffix and `ABOUND`.
3. A forecast and bundle verifier for the J9b kinds (the J9a Go `forecast` and
   `replay` know only qualification, pair and bridge), or a wrapper that does
   not change `internal/j9aharness`.
4. A headroom and timeliness verdict module that reads the retained
   `observer-resources.tsv`, `relay-resources.tsv`, `memory.events` files, pod
   restart counts, attribution samples and checker timings and returns the H and
   T gates below, with mutation tests. Confirm the attribution sampler records
   PostgreSQL session counts, and add them if it does not.
5. A soak verdict composer and sentence generator, as a J9b analogue of
   `j2_measure_replay.claim_candidates` and `qualified_summary`, that renders
   exactly the sentence above and the k-of-3 label from frozen packets with
   Docker networking disabled. It must not call the J2 authorization path.
6. `tests/test_j9b_harness.py` and a J9b harness note. The tests include positive and
   mutated bundles for each gate and a frozen-file check.
7. Public evidence release packaging. J2 and J3 release copies were approved
   individually by the owner. Ask before assuming J9b.
8. After review: the public claim-map entry and J9b status and evidence links
   in PLAN.md.

## Qualification gates

Qualification is unmeasured. It produces no performance claim, and its hold,
step and drain verdicts are retained as diagnostics, not admission criteria.
Claude's exact-candidate review reads them, and a registered threshold, rate or
sentence may not change because of them. Any Q gate failing fails qualification.

| Gate | Requirement |
| --- | --- |
| Q1 | Runner and profile record: run, job, attempt, checkout and tool hashes, CPU model, online and available cores, memory, `ImageOS` and `ImageVersion`, kernel, cgroup limits and pressure, dependency digests and rendered objects, before any work. |
| Q2 | Pins and mode: every pin above verified, exact candidate in the node CRI store (`J9B_CANDIDATE_NOT_ON_NODE`), relay mode, timings, absent opt-ins, schema and overlay hashes recorded. |
| Q3 | One full A→C episode on the repaired profile: 120 s warm-up, 1,800 s hold and 300 s step as one schedule. All 21,002 identities planned, sent, admitted and succeeded, a valid sender, and a bracketed drain. |
| Q4 | Observer and checker at the full requested volume: live checker exit 0, `valid: true`, identical live and offline verdicts (J2 `identical_verdict: PASS`) for all 21,002 identities, all four phase joins observed, checker `VmHWM` ≤ 1.4 GiB, offline replay with Docker networking disabled, zero OOM, restart or truncation. |
| Q5 | Headroom gates H1–H5 below hold. |
| Q6 | Timeliness gates T1–T4 below hold. |
| Q7 | Telemetry coverage per J2: one sample and scrape per second, no required-series gap over 5 s including window edges, no empty bin in either window. |
| Q8 | Gate controls: the mutated-bundle controls below produce their specified verdicts, and J2's withheld and duplicated terminal control still fails the drain with the exact ID. |
| Q9 | Reset and cleanup verified (empty state, pod counts, partitions), the freeze index hashes verify, and the compressed archive is within 500 MiB. |
| Q10 | A `qualification.json` receipt binds head, campaign, attempt 1, candidate reference, index SHA-256 and observed stage seconds, and Claude records its SHA-256. |

**Mutated-bundle controls** (offline, on copies of a valid bundle, also run in the
tooling job): an observer memory sample above H1 fails headroom; a checked export
at 131 s fails T1; a withheld acknowledged key fails the drain with that key; a
duplicated key fails identity equality; a 6 s telemetry gap invalidates the
window; a missing step bin fails step validity; flipping one offline verdict field
fails the live/offline match. Record the command, input hash and verdict of each.

## Measurement gates

### Population

Each soak job runs one fresh namespace, database, topic set, consumer state and
witness volume, with the J2 schedule `A→C` as one continuous episode: 120 s
warm-up and 1,800 s hold at A, then 300 s at C, absolute schedule, half-open
windows, and no intervening drain. Planned: 857 warm-up, 12,845 hold and 7,300
step arrivals, 21,002 in all. Step submissions stay out of the soak numerator.
Preserve every plan, journal, admission, timeout, receipt and witness.

### Stable hold

The J2 gate over the whole hold, applied unchanged. Split the 1,800 s into six
300 s half-open bins and count completions by durable terminal time of
hold-scheduled identities.

- **4(a).** Completions of hold-scheduled arrivals whose terminal time falls in
  bins 2–6 combined are at least 0.95 × the arrivals scheduled in those bins.
- **4(b).** Over thirds of hold-scheduled arrivals in schedule order, the last
  third's median and nearest-rank p90 raw terminal-minus-scheduled durations are
  each at most `max(1.25 × first third, first third + 0.5 s)`.
- **4(c).** From the observer's real samples, the last bin's mean outstanding
  accepted workflows exceeds bin 1's by at most 4, and mean unpublished outbox
  rows by at most 20.

J9b adds no pass or fail threshold to the hold beyond these, the gates below and
sender validity. Retain pipeline-fill bin 1 and all three sub-verdicts.

### Sender validity

Precedes every inference. Every planned arrival, warm-up and final slot included,
has a real client-side write within its half-open slot, a complete precommitted
journal, and no unexplained miss, cap refusal (16 in flight) or unresolved
admission. Every sent key resolves to a durable admission. No HTTP 429 may
appear (admission is disabled). A timeout with a matching commit stays a timeout
in the transport report. An invalid sender voids the cell.

### Valid overload step

A step is valid when all of these hold for the 300 s at C, split into six 50 s
bins: sender validity for the step, with the delivered rate equal to the plan;
complete gate inputs with no bin empty and no required-series gap over 5 s;
every sent key reconciled to a durable admission; the J2 gate computed from the
checked cut. A valid step is either:

- **overload confirmed**: the gate fails *and* growth is sustained, meaning the
  mean outstanding accepted workflows rises strictly across bins 4, 5 and 6 and
  bin 6 exceeds bin 4 by more than 4; or
- **overload unconfirmed**: any other valid result, including a passing gate.

A valid step may leave overload unconfirmed, and that does not fail the job. An
invalid or incomplete step does. This matches the `step_verdict` mapping in
`j9a_workflow.replay_episode`.

### Quiet drain

At the scheduled end of the C step, stop sends. The **deadline is 600 s from
that instant, including a final continuous 30 s quiet interval.** Reconcile
planned, sent and acknowledged keys against committed submissions, workflow IDs,
final revisions, attempt result receipts, expected payloads and external
invocation witnesses, including warm-up, step and timeout identities. Require
equality of admitted, uniquely succeeded and checked identity sets, no
unexpected namespace workflows and no missing acknowledged ID. Begin quiet only
when there is no outstanding accepted work, no unpublished rows and no active
claims. Reset quiet on any change to terminal revisions, receipts, outbox state
or witness fingerprint. Retain initial and final snapshots, read brackets and
observed drain seconds through the end of the final read.

- **Pass:** all predicates and 30 s of quiet before the cutoff.
- **Expiry:** a drain failure. Retain the checked residual snapshot inside the
  reserved closeout time. Classify an integrity violation or an uncheckable
  cut ahead of a clean expiry.

### Replay and checker agreement

- The independent J2 checker runs live in the observer and offline from the
  frozen bundle on a clean tree, Docker networking disabled, with the locked
  binary. The verdicts must be identical on `valid`, the identity and phase-join
  counts, the hold and step gate verdicts and sub-verdicts, the drain
  classification and the final fingerprint.
- Replay is complete when a clean replay from the retained packet alone reproduces
  every bin count, gate result, drain verdict, identity set, headroom and
  timeliness verdict, the quantiles and the sentence. The index and every
  frozen file hash must verify. Any mismatch invalidates the job.

### Resource headroom

All of H1–H5 are measured, retained and applied to the whole episode. The
numeric margins below are registration proposals pending review (see Open items).

| Gate | Requirement |
| --- | --- |
| H1 | Zero OOM kills (`memory.events` `oom_kill` and `oom_group_kill` zero for every pod cgroup, no kernel OOM lines), zero container restarts, and no evicted pod. The observer's `memory.peak` is at most 85% of its 2 GiB limit (1,825,361,101 B), and checker `VmHWM` at most 1.4 GiB. |
| H2 | Every other pod's `memory.peak` is at most 85% of its limit, and relay and worker pods have no restarts. |
| H3 | PostgreSQL stays within the registered connection budget: peak sessions at most 82 (74 worst case plus eight reserved or admin of 100), with no connection-refused or `too many clients` error in any log. |
| H4 | Runner disk free at closeout is at least the retained uncompressed evidence size, and the observer and sampler have no write error. |
| H5 | Sender and sampler were not starved: the sender is valid, sampler gaps are within 5 s, and the sampler's own overhead is retained. Runner and per-container CPU, throttled time and PSI are retained beside the verdicts as diagnostics. They are not pass criteria, because the step is a deliberate overload. |

### Export timeliness

| Gate | Requirement |
| --- | --- |
| T1 | The live checked export finishes at most 130 s after the drain's terminal instant (J2's registered expiry-export allowance. Observed maximum in the J2 evidence was 81 s). |
| T2 | The checker's live export, from the scheduled end of the step, finishes within 730 s (600 s drain plus the 130 s allowance). |
| T3 | Offline replay, freeze, teardown and artifact upload finish within the 15-minute closeout reservation, and the uploaded archive hash matches the frozen index. |
| T4 | Exporter and Prometheus scrapes cover both windows: one per second, no gap over 5 s including edges, and no empty bin. |

### Job verdict

A soak job is **qualified** only if all of these pass: sender validity, the hold gate,
a valid step, a passing drain, matched live and offline checker verdicts, H1–H5,
T1–T4, a complete replay, pins identical to the qualification receipt (digests, overlay
and schema hashes), and verified cleanup. Record one primary classification by
precedence: integrity or checker mismatch, uncheckable cut, sender invalid,
headroom, hold gate, step invalid, drain failure, timeliness, stopped by admission
or budget, unperformed. Retain every sub-verdict beside it. A real observed gate
failure is a result, not an invalid run.

## Evidence layout

Publish under `experiments/portfolio/relay-throughput/<j9b-campaign-id>/soak/`,
where `<j9b-campaign-id>` is the distinct J9b campaign (not J9a's). This reads
PLAN.md's `<campaign-id>/soak/` as J9b's own campaign directory.

```text
<j9b-campaign-id>/soak/
  manifest.json            protocol and tooling commits, registered rate, volume, pins, seeds,
                           dispatches, run URLs, artifact hashes
  results.md               claim or limitation, ledger, spreads, claim limits
  qualification/           receipt and its SHA-256, Q-gate verdicts, controls, runner inventory,
                           headroom and timeliness records, resource traces, failed attempts
  job-1/ job-2/ job-3/     each: plan, journal, HTTP outcomes, admissions, checked snapshot,
                           receipts and witness, clocks, raw samples, per-bin calculations,
                           phase rows and workflow.prom, relay scrape cuts, resource traces,
                           headroom, timeliness, drain, step, live and offline checker
                           verdicts, replay verdict, cleanup, status and stop reason
  replay/                  clean-replay report, hash index verification, sentence rendering
  ledger.md                planned, completed, invalid and unperformed IDs, time and storage used
```

For every job retain pins, commands, raw timestamps, denominators, residuals and
artifact hashes. Archive large inputs with a hash index and verify a clean offline
replay from them. Preserve each failed attempt under its own run ID.

## Admission

Dispatch only after every check below is recorded in REVIEW.md.

1. Claude reviews this registration, the sealed candidate, the J9b workflow and
   tooling, and records the head, campaign ID, seeds and the TBD pins above.
2. J9a is merged with `NO_BLOCKING_FINDINGS`, its measurement has closed with a
   published outcome of any kind, and no P0–P2 finding stays open against the repaired
   relay or the reused J2 and J9a tooling. This is an ordering and defect check, not
   a dependency on a gain figure.
3. The `tooling` job and main CI are green on the exact head, with the check runs
   completed, not pending.
4. Frozen-file check: `git diff --name-only <J9b base>..<head>` has an empty
   intersection with J4's `tracked_inputs()` (`deploy/j4/campaign.py`), J7's
   `sealed_files` (`deploy/j7/candidate.json`), `deploy/k8s/tools.lock.json`,
   `deploy/runtime-switches.json`, existing workflows and the J9a files, unless the
   change is a reviewed finding fix recorded in the manifest.
5. Public repository, hosted runner, first attempt, `github.sha == reviewed_head`. For
   measurement, the qualification run ID and receipt SHA-256, with the candidate
   artifact still within its retention period.
6. The budget forecast above, refreshed from the qualification receipt.
7. Pre-dispatch download health: the pinned tool and image downloads succeed.

## Non-goals and limits

- One runner per job: single-node kind, with PostgreSQL, Kafka, workers, observer,
  exporter and the sender colocated and sharing the runner's four vCPUs. Hosts vary
  between jobs. Kafka has one broker and replication factor one.
- One rate, one workload (J2's short synthetic mix), four worker slots, admission
  disabled, no deliberate process, node, storage or dependency failure. No crash,
  partition or failover claim.
- Three jobs give a spread, not a confidence bound. No claim about other runner
  shapes, other rates, other workloads, longer holds or other relay settings.
- No claim of broker exactly-once, multi-host behavior, HA, production
  throughput, capacity or SLO. Stable event IDs and durable obligations govern
  publication, as in the J9a failure model.
- The step is an overload probe. It confirms or leaves unconfirmed one offered
  overload and does not locate saturation. The drain bounds that one episode only.
- No legacy arm or bridge. No gain, no speedup and no regression statement. Instrumentation
  overhead is not isolated.
- Higher rates, a repaired-profile grid, tuning, larger observer volumes and any
  K5/K6 default flip are out of scope.
- Qualification gives no performance estimate. Its numbers are not quoted.

## Open registration items

Each is `TBD-by-Claude-review`.

1. **Campaign ID, reviewed head, candidate runtime digest, sender pin, seeds and
   qualification receipt SHA-256.** They exist only after the J9b tooling is built
   and qualified.
2. **Headroom margins.** The 85% memory margin, the 82-session bound and the
   `VmHWM` reuse are builder proposals. Confirm against the retained observer and relay
   resource traces of J9a's qualification run 46315630926, which the drafter
   could not read. The J2 reference was a 1,258,627,072 B observer peak (58.6% of the
   limit) at 26,678 identities.
3. **Per-job forecast and caps** (120/150 and 100/120). Derived from J2's lane
   arithmetic, J9a's reservations and J9a qualification's 3,744 s total. The J9a
   measurement's observed stage times are not yet known, so refresh from them if
   they exceed the reservations.
4. **PostgreSQL session-count source** for H3. Confirm the attribution sampler
   records it, or add it as a work item.
5. **Relay effective-mode report.** Confirm which tool reports the constructed relay's
   effective mode in a J9b job, as J4 does, or add it as a work item.
6. **Evidence directory reading** (`<j9b-campaign-id>/soak/`) and whether the J2 evidence
   release copies are approved for J9b.
7. **Reuse of `J2_HEAD` `df1bc311…`** for J9b, or a newer reviewed J2 tooling head.
8. **PLAN.md pointer.** After review, J9b status moves from TODO to IN_PROGRESS with
   a link to this file as its slice 0. The builder did not edit PLAN.md.
