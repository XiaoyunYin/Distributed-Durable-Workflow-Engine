# Registered J2 load-envelope results

Campaign `j2-load-envelope-v1` ran once at `ad67262e280893b42243e694d95a401f290134be`, attempt 1. All three measure jobs, receipt verification and independent replay succeeded. The replay is `complete`, authorization is `verified`, and `source_disposition` is `consumed`. It reproduced all 15 grid checkpoints and all three continuous episodes with no integrity stop. [Actions run 46167877628](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628) · [`campaign-replay.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Replay upload receipt](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960441) · [Evidence release index](release-index.md)

## Profile and failure model

The rebuilt registered profile ran the synthetic short workload on single-node kind with PostgreSQL, Kafka and workers colocated on each shared GitHub-hosted runner, admission disabled. Each runner exposed four vCPUs and reported `ubuntu24` image version `20261122.23.1`. The registered arms exercised load, overload and checked drain under shared-host resource contention. They used no deliberate process, node, storage or dependency failures. The results apply to this profile and workload. [Image lock](../images.lock.json) · [Registration and failure rules](../protocol.md) · [`job-1.json` through `job-3.json`, runner inventories](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430)

## Grid and boundary

Each grid cell had 120 s of warm-up and a 600 s measured window. The counts in the window column include only that window's scheduled cohort. Admitted and succeeded at cut include warm-up. Latency and sample counts refer to measured-window arrivals, and include measured-cohort successes observed after the window. Bounded p50 and p95 are shown to three decimal places. The clock bound is shown in milliseconds. [Registered schedule](manifest.json) · [`job-1.json`, `job-2.json` and `job-3.json` in the replay ZIP](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430)

| Job | Rate (offered workflows/s) | Cell outcome | In-window successes / scheduled | Admitted / succeeded at cut | Observed / eligible / missing / censored | Bounded p50 / p95 (s) | Clock bound (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | A (7.136) | `pass` | 4,279 / 4,281 | 5,138 / 5,138 | 4,281 / 4,281 / 0 / 0 | 0.209 / 0.334 | 0.558 |
| 2 | A (7.136) | `pass` | 4,279 / 4,281 | 5,138 / 5,138 | 4,281 / 4,281 / 0 / 0 | 0.220 / 0.359 | 0.623 |
| 3 | A (7.136) | `pass` | 4,278 / 4,281 | 5,138 / 5,138 | 4,281 / 4,281 / 0 / 0 | 0.220 / 0.450 | 0.662 |
| 1 | AB (10.092) | `pass` | 6,049 / 6,055 | 7,267 / 7,267 | 6,055 / 6,055 / 0 / 0 | 0.256 / 0.521 | 0.451 |
| 2 | AB (10.092) | `pass` | 6,049 / 6,055 | 7,267 / 7,267 | 6,055 / 6,055 / 0 / 0 | 0.315 / 0.613 | 0.569 |
| 3 | AB (10.092) | `gate_failure` | 6,023 / 6,055 | 7,267 / 7,267 | 6,055 / 6,055 / 0 / 0 | 0.326 / 1.386 | 0.475 |
| 1 | B (14.272) | `drain_failure` | 7,224 / 8,563 | 10,276 / 10,276 | 8,563 / 8,563 / 0 / 0 | 42.135 / 157.886 | 0.556 |
| 2 | B (14.272) | `drain_failure` | 6,568 / 8,563 | 10,276 / 10,276 | 8,563 / 8,563 / 0 / 0 | 79.711 / 224.758 | 0.562 |
| 3 | B (14.272) | `drain_failure` | 6,813 / 8,563 | 10,276 / 10,276 | 8,563 / 8,563 / 0 / 0 | 69.434 / 230.204 | 0.458 |
| 1 | BC (18.635) | `drain_failure` | 6,119 / 11,181 | 13,418 / 13,280 | 11,043 / 11,181 / 0 / 138 | 232.676 / 563.143 | 0.506 |
| 2 | BC (18.635) | `drain_failure` | 5,671 / 11,181 | 13,418 / 13,417 | 11,180 / 11,181 / 0 / 1 | 262.255 / 601.237 | 0.564 |
| 3 | BC (18.635) | `drain_failure` | 5,889 / 11,181 | 13,418 / 12,811 | 10,574 / 11,181 / 0 / 607 | 281.794 / 621.976 | 0.568 |
| 1 | C (24.331) | `drain_failure` | 5,218 / 14,599 | 17,519 / 13,360 | 10,440 / 14,599 / 0 / 4,159 | 393.473 / 702.329 | 0.818 |
| 2 | C (24.331) | `drain_failure` | 5,137 / 14,599 | 17,519 / 13,761 | 10,841 / 14,599 / 0 / 3,758 | 444.331 / 684.995 | 0.972 |
| 3 | C (24.331) | `drain_failure` | 5,488 / 14,599 | 17,519 / 14,044 | 11,124 / 14,599 / 0 / 3,475 | 419.832 / 764.451 | 0.549 |

Every grid sender was valid. Jobs 1 and 2 had stable rates A and AB and saturated at B. Job 3 had stable rate A and saturated at AB, where the bounded-latency gate failed even though the drain passed. B, BC and C each failed the gate and reached checked drain expiry in every job. The shared boundary is `unresolved` because the per-job saturation rates differ. [`campaign-replay.json` and the three job reports](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430)

Each job independently selected A, the highest common passing rate. The three copies of `decision.json` carry the same ordered grid digests, and the replay reproduced the decision. [Job 1 decision](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15276309570) · [Job 2 decision](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15276673088) · [Job 3 decision](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15277010053) · [`campaign-replay.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430)

## Soak, overload and checked drain

All three jobs ran the continuous A hold and C step. The hold gate passed in every job. Every C step had valid delivery, failed its gate and showed sustained backlog growth. Each episode expired its 600 s drain and retained a checked cut. The replay produced no qualified soak sentence. [`campaign-replay.json` and the three job reports](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Frozen wording](approval.md#frozen-prediction-and-reporting-wording)

> **Limitation — rebuilt registered profile.** In all three J2 jobs, the continuous soak-to-C episode expired its 600 s drain with unpublished outbox rows. Each job used single-node kind with PostgreSQL, Kafka and workers colocated on its GitHub-hosted runner, admission disabled. Zero of three jobs qualified for a soak observation.

Sources for the limitation and diagnostics are the replay's `cells.soak.episode` in each `job-N.json` and the corresponding checkpoint's `schedule.json`, `final.json` and `drain-result.json`. Throughput is the exact count divided by the registered 1,800 s hold and is displayed to three decimal places. Latency is given to nanosecond precision in seconds. [Replay ZIP](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430)

> **Diagnostic only — rebuilt registered profile, job 1.** 12,842 distinct hold-scheduled workflows reached final-revision SUCCEEDED inside the 1,800 s hold (12,842/1,800 = 7.134 workflows/s). Bounded end-to-end p99 was 0.467487887 s for 12,845 observed hold-scheduled successes, including completions in the step or drain (12,845 eligible, 0 missing, 0 censored). The C-step verdict was failed_gate. The episode drain verdict was drain_failure. The verified cut had 11,746 unpublished rows, 1 outstanding workflow, 0 active claims and 1 missing key.

[Replay `job-1.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Job 1 checked soak cut `final.json` and `drain-result.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15278412453)

> **Diagnostic only — rebuilt registered profile, job 2.** 12,842 distinct hold-scheduled workflows reached final-revision SUCCEEDED inside the 1,800 s hold (12,842/1,800 = 7.134 workflows/s). Bounded end-to-end p99 was 0.539732797 s for 12,845 observed hold-scheduled successes, including completions in the step or drain (12,845 eligible, 0 missing, 0 censored). The C-step verdict was failed_gate. The episode drain verdict was drain_failure. The verified cut had 8,680 unpublished rows, 2 outstanding workflows, 0 active claims and 2 missing keys.

[Replay `job-2.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Job 2 checked soak cut `final.json` and `drain-result.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15278263024)

> **Diagnostic only — rebuilt registered profile, job 3.** 12,843 distinct hold-scheduled workflows reached final-revision SUCCEEDED inside the 1,800 s hold (12,843/1,800 = 7.135 workflows/s). Bounded end-to-end p99 was 0.926364021 s for 12,845 observed hold-scheduled successes, including completions in the step or drain (12,845 eligible, 0 missing, 0 censored). The C-step verdict was failed_gate. The episode drain verdict was drain_failure. The verified cut had 10,814 unpublished rows, 0 outstanding workflows, 0 active claims and 0 missing keys.

[Replay `job-3.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Job 3 checked soak cut `final.json` and `drain-result.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15277759442)

## Attribution and reporter provenance

The registered limiting-component verdict is `unresolved` in every job. The paired boundary analysis lists these missing inputs: DB pool waits, transaction and I/O measurements, broker timings, offsets or relay trace, host pressure and per-container CPU or quotas, and worker slot or partition state. The relay-specific drain evidence records publication backlog after arrivals stopped. R411 had already identified the rebuilt profile's relay behavior: each wakeup processes one batch, and coalesced notifications leave periodic polling to feed a quiet backlog. That is the previously identified candidate explanation for the drain expiries. This campaign did not collect the matched-window evidence needed to confirm it, so the registered attribution stays `unresolved`. J9a follows up with an opt-in full-batch loop and a separate measured comparison. [`campaign-replay.json` attribution](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [R411 evidence](../slice-2-harness.md#findings-at-closeout) · [J9a follow-up](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/pull/102)

R434 concerns the retained `reporter-start.json`. Its `status: partial` was written during bootstrap. The resulting `campaign-replay.json` records `complete` and supersedes that marker for the replay verdict. The upload receipt binds the original replay ZIP, which retains both files. The workflow change uses a timestamp-only `reporter-anchor.json` for future runs. [Original reporter and replay files](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960430) · [Replay upload receipt](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46167877628/artifacts/15279960441) · [Workflow at the measured SHA](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/blob/ad67262e280893b42243e694d95a401f290134be/.github/workflows/j2-load-envelope.yml)
