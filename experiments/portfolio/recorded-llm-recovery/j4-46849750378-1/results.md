# J4 recorded-provider recovery and provider-resilience results — run 46849750378

All 33 scheduled measurement cells passed: C0–C4 for worker recovery and B0–B5 for the opt-in provider
retry policy, three repeats each. The fixture is a recorded provider stub on one single-node kind
cluster on one GitHub-hosted runner. It is not a live LLM. Qualification run 46845534710 passed first
and was reviewed in Round 1007. The measurement was reviewed in Round 1013. The registered protocol
is [protocol.md](../protocol.md).

## Run, review and artifacts

| Field | Recorded value |
| --- | --- |
| Measurement run | [GitHub Actions run 46849750378](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46849750378), attempt 1, [job 143351122376](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46849750378/job/143351122376) |
| Campaign | `j4-46849750378-1`, `mode=measurement`, `status=pass`, `cleanup=pass`, cost $0 ([campaign.json](campaign.json)) |
| Source and reviewed head | `14d4fa101ac98cca542f4acb582ac98739726df4` (merge of PR #144), identical in `source_revision` and `reviewed_head` |
| Relay selection | `RUNTIME_RELAY_FULL_BATCH_LOOP=1` |
| Runner | GitHub-hosted `ubuntu24`, runner version `20261129.29.1`, 4 CPUs, 16,464,277,504 bytes RAM, one boot ID for the whole job |
| Elapsed | 3,211.644 s against a 16,740 s (279 min) forecast and the 350 min job cap |
| Measurement artifact | `j4-measurement-46849750378-1`, digest `sha256:6877a98253a456f4530bb10fd0293c3c126a701f4bec5f15be22ea2101a447a7`; 818 files, 11,308,532 bytes as downloaded |
| Bound qualification | [run 46845534710](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46845534710), attempt 1, job 143336735816, artifact ID 15586174895, digest `sha256:2876498a2ee13ff93335cbf170851668606706202ebe3a5e77c80b9ef2e931f6`, review round 1007 |
| Review rounds | Round 1007 accepted the qualification and admitted the measurement. Round 1013 accepted the measurement (independent checker replay over all 33 cells) |
| Sealed images | Runtime `sha256:eadceec81a37a42a1b00cd869e644769d236f409ec0ff37cd2b446f380728867`, worker `sha256:ba10afdcd001aacc28ddf259b5eb69d880ccec6c7b58be0c672f7df8ec81f6e9` |
| Checker | `deploy/j4/checker.py` at the reviewed head, sealed SHA-256 `c06d4661c8fd0faf38500585c716fc407431f6ec7d374d39358e11bfce85b4e2` |

The measurement and qualification `campaign.json` files seal the same 64 tracked inputs, the same two
image IDs and the same image archive hashes, and the same relay selection. The measured population
contains only this job. Qualification is reported separately below.

## Qualification binding

| Check | Recorded value |
| --- | --- |
| Qualification result | 11 of 11 cells passed (C0–C4, B0–B5), with 0 failed, 0 invalid and 0 unperformed. Elapsed 1,270.116 s against a 7,500 s forecast. [Campaign](../j4-46845534710-1/campaign.json), [checksum index](../j4-46845534710-1/sha256.json) |
| Qualification counts | 24 matched arrivals, 1 rejected call, 7 calls after a kill, 20 reservations, 1 unused, 9 success receipts, 11 result consumptions, 1 exhaustion |
| Negative controls | The checker rejected three copies of qualification evidence as `invalid`: a missing call row (`MISSING_CALL`), missing receipt and consumption history (`MISSING_HISTORY`) and a missing attempt reservation (`MISSING_RESERVATION`). [Verdicts](../j4-46845534710-1/checker-controls/verdicts.json) |
| Stub journal reopen | After one stub pod replacement, the journal reopened with its first three records identical to the records before, then three probe records were appended. [reopen.json](../j4-46845534710-1/journal-reopen/reopen.json) |

## What each cell family measured

Each cell submits one workflow through the Go API. The workflow has the provider step
`j4.recorded-llm@v1` and the successor `pure.echo@v1`. The protocol resets the database, topics, consumer
offsets and stub journal segment between cells, and each cell's `reset_seconds` is recorded in
`campaign.json`. Cells ran serially. The counts below are the 3-repeat totals, with the
per-repeat value in parentheses.

### Core cells (B2 policy off)

| ID | Registered purpose and fault | Cells passed | Stub arrivals (per repeat) | After the kill | Success receipts | Result consumptions (successful) | Successor completions |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| C0 | No fault. One matched HTTP 200 through the deployed path. | 3/3 | 3 matched (1) | 0 | 3 | 3 (3) | 3 |
| C1 | SIGKILL the worker while call 1 is in flight: stub receipt persisted, response bytes withheld, offset committed, no result receipt. A replacement worker claims a new attempt and call 2 returns 200. | 3/3 | 6 matched (2) | 3 (1) | 3 | 3 (3) | 3 |
| C2 | SIGKILL after the result receipt and result outbox event are committed, with the successor held behind a scheduler gate. Release the gate, consume the original attempt's result, redeliver the provider event once. | 3/3 | 3 matched (1) | 0 | 3 | 3 (3) | 3 |
| C3 | Control. Wrong canonical input. The stub answers HTTP 422 `RECORDED_REQUEST_MISMATCH`. The workflow ends in durable final failure and no successor starts. | 3/3 | 3 rejected (1) | 0 | 0 | 3 (0) | 0 |
| C4 | Control. Kill an idle worker, with no accepted workflow, claim, open call or receipt at the cut, then run the same baseline workflow. The checker must reject it as a crash-resume demonstration (`IDLE_KILL_NO_OVERLAP`). | 3/3 | 3 matched (1) | 3 (1) | 3 | 3 (3) | 3 |

C3 and C4 pass as controls: the checker returned the registered rejection reason in each repeat. The
C3 consumption is the consumption of the durable failure, so successful consumptions are 0. The C4
arrival is the ordinary workflow that started after the idle kill, so it is not evidence of crash
recovery.

### B2 provider-resilience cells (opt-in policy on)

The policy caps each step at four durable reservations, including the initial send and unused
reservations. Retry timing uses seed 37, exponential backoff with jitter, and a `Retry-After` lower
bound. Scripts are listed by reservation ordinal.

| ID | Registered script and fault | Cells passed | Stub arrivals (per repeat) | After the kill | Reservations (per repeat) | Unused | Success receipts | Result consumptions (successful) | Exhausted steps |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| B0 | 429 (1 s), timeout, 429 (12 s), 200. Transient recovery with no kill. | 3/3 | 12 (4) | 0 | 12 (4) | 0 | 3 | 3 (3) | 0 |
| B1 | Unused, 429 (1 s), 200. Kill after committed reservation 1 and before the caller starts. Reservation 1 is ambiguous at its original deadline. | 3/3 | 6 (2) | 6 (2) | 9 (3) | 3 (1) | 3 | 3 (3) | 0 |
| B2 | Timeout, 429 (1 s), 200. Kill after the stub fsyncs receipt 1 and withholds the response, before the worker records an outcome. | 3/3 | 9 (3) | 6 (2) | 9 (3) | 0 | 3 | 3 (3) | 0 |
| B3 | 429 (20 s), 200. Kill during durable backoff, 500 ms after the observed 429. | 3/3 | 6 (2) | 3 (1) | 6 (2) | 0 | 3 | 3 (3) | 0 |
| B4 | 429 (1 s), timeout, 429 (12 s), timeout. Exhaust all four reservations, then two redeliveries of the original provider event and observation past the latest eligible retry. | 3/3 | 12 (4) | 0 | 12 (4) | 0 | 0 | 3 (0) | 3 (1) |
| B5 | Control. Replace every backoff with a fixed 3,400 ms delay. The original oracle must reject interval 1 as late and interval 2 as early (`FIXED_DELAY_REJECTED`). | 3/3 | 12 (4) | 0 | 12 (4) | 0 | 3 | 3 (3) | 0 |

Here "B2" is the D037 provider-resilience arm. In every family the counts are identical across the three
repeats.

## Headline outcomes

| Population | Scheduled | Accepted | Pass | Fail | Invalid | Unperformed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cells (11 families × 3 repeats) | 33 | 33 | 33 | 0 | 0 | 0 |
| Workflows (one per cell) | 33 | 33 | 33 | 0 | 0 | 0 |
| Provider steps (one per accepted workflow) | 33 | 33 | 33 | 0 | 0 | 0 |

The denominator keeps the rejected and exhausted workflows (C3 and B4). They are counted as accepted
and passed because the registered expected outcome is the rejection or exhaustion.

## Provider calls and durable results kept separate

The two sets of counts answer different questions and are not summed. Provider calls are HTTP
arrivals in the stub's own fsynced journal. Durable results are rows in PostgreSQL: a success receipt on
the provider step and a consumption of that result by the engine.

| Count over 33 cells | Value | Source |
| --- | ---: | --- |
| HTTP arrivals in the stub journal | 75 | `campaign.json` `counts.matched_arrivals` (72) plus `counts.rejected_calls` (3) |
| Matched arrivals | 72 | 15 (C) + 57 (B): C0 3, C1 6, C2 3, C4 3, B0 12, B1 6, B2 9, B3 6, B4 12, B5 12 |
| Arrivals after a worker kill | 21 | C1 3, C4 3, B1 6, B2 6, B3 3 |
| Reservations in PostgreSQL (B arms only) | 60 | 20 per repeat; `counts.reservations` |
| Reservations with a witnessed unused disposition | 3 | B1 ordinal 1 in each repeat |
| Success receipts accepted | 27 | `counts.success_receipts` |
| Result consumptions | 33 | 27 successful and 6 durable failures (3 C3, 3 B4) |
| Successor completions | 27 | `counts.completions` |
| Exhausted steps | 3 | B4, one per repeat |

Where the provider was called more than once for a step, the extra calls are the at-least-once part.
In C1 the first call reached the stub and its response was withheld, then the replacement worker made
call 2. That step has 2 arrivals and 1 durable success receipt and 1 consumption. The first call never
produced a result receipt. In C2 the single arrival's result was already committed when the worker was
killed, and no arrival followed the kill in any repeat.

In every successful cell (C0–C2, C4, B0–B3, B5) there is one success receipt, one source-result
consumption and one `pure.echo` successor consuming the same payload. In C3 and B4 there is no
success receipt and no successor node. All 33 workflows ended in a terminal state (27 `SUCCEEDED`,
6 `FAILED`), and `unexpected_results` is 0 in every cell.

## Worker kills

There were 18 witnessed kills: three repeats of each of C1, C2, C4, B1, B2 and B3.

| Witness | Observed (all 18 kills) |
| --- | --- |
| Exit and process | Exit code 137, `old_process_gone` true, and a different worker container ID after the kill |
| Request time | Kill requested within 0.01 ms of the cut boundary in the 15 immediate-kill cells and 500.075–500.084 ms after the boundary in the 3 B3 cells (the registered 500 ms after the observed 429) |
| Death after the boundary | 31.0–48.7 ms in the 15 immediate-kill cells and 536.1–552.2 ms in the B3 cells |
| Replacement readiness | 4.44–5.36 s after death |
| Open provider call at the cut | 1 in each C1 and B2 repeat (6 kills) and 0 in the other 12 kills |
| C2 scheduler gate | `held` then `released` events recorded in all three repeats |
| C4 idle cut | Pre-kill database snapshot empty (no attempts, workflows, reservations or outbox rows) in all three repeats |
| C2 and B4 redeliveries | 3 redeliveries in C2 (1 per repeat) and 6 in B4 (2 per repeat), each recorded in the cell evidence |

Worker attempts per workflow match the registered path: C1 had 3 (the killed provider attempt, the
replacement and echo) and C2 had 2 (no replacement claim for the provider node).

## B2 timing

Every retry row was judged against the window `[E_i, E_i + 750 ms + A]`. `E_i` is the eligible time
`O_i + max(B_i, Retry-After)`. `A` is the planned-restart allowance, 0 without a restart. There are 33
rows in B0–B4 and all 33 are `inside`. The slack column in the per-cell file is the time between the stub
receipt and the upper bound of the window.

| Rows | Count | Reservation issued after `E_i` | Slack to window upper bound |
| --- | ---: | --- | --- |
| No restart allowance (B0, B3, B4, and the post-restart ordinal 2 rows of B1 and B2) | 27 | 1.162–2.453 ms | 744.583–746.701 ms |
| Restart allowance (B1 and B2, ordinal 1) | 6 | 7,810.345–8,715.583 ms, equal to the allowance plus about 1.4 ms | 720.440–747.099 ms |

The restart allowances (7,808.945–8,714.045 ms) are below the 18,000 ms cap. The B5 control rows were
judged by the same oracle and returned `late` (ordinal 1, 1,099.403–1,099.607 ms after `E_i`), `early`
(ordinal 2, 1,082.308–1,082.468 ms before `E_i`) and `inside` (ordinal 3) in all three repeats, which is
the registered rejection of a fixed delay.

## Registered claim

The protocol permits the following two sentences once the evidence is reviewed and the claim map is
updated. They apply to the measured population only.

> **Core:** On one GitHub-hosted kind node using a recorded provider, the engine demonstrated at-least-once provider calls with exactly one durable result consumed by the successor. In all three witnessed pre-receipt worker kills it re-invoked the provider once, and in all three post-receipt worker kills it made zero further calls.

> **B2:** On that single-host fixture, the opt-in policy bounded provider work to four durable reservations per step across the scripted worker restarts, including unused reservations, and met the seeded retry windows and `Retry-After` minima. Each transient/restart cell produced one consumed result in every repeat. After each of three exhausted steps, no additional calls were observed during redelivery and the registered observation window.

Here "exactly one durable result" means the registered per-cell join: one accepted success receipt, one
source-result consumption and one successor consuming that payload. It does not mean the provider was
invoked once.

## Scope and limits

- **Fixture.** One single-node kind cluster with Calico on one standard GitHub-hosted `ubuntu24`
  runner. One Go runtime (API, scheduler and relay), one PostgreSQL, one Kafka broker with one task
  partition and replication factor 1, one Python worker slot, one stub and one controller. Cells ran
  serially, and the runner and fixture are shared by every cell.
- **Recorded provider, not a live LLM.** The stub returns scripted responses for the fixed request
  `recorded-llm-v1` with the prompt "Return fixture alpha." There is no API key and no real model.
  Nothing here speaks to real-provider behavior, model quality or latency.
- **Fault model.** Only a worker process SIGKILL at the six registered boundaries (18 kills). The Go
  runtime, PostgreSQL, Kafka and the stub stayed up. There was no node loss, dependency failure,
  network partition, storage loss or multi-host failure.
- **At-least-once, not exactly-once.** The provider call can repeat. C1 and B2 deliberately leave an
  ambiguous call, whose response was lost, and the replacement worker calls again. The
  record shows one durable result per step. It does not show that the provider was invoked once or that
  any external side effect happened once, and no cooperating or non-cooperating external sink was
  exercised.
- **B2 retry policy only.** The result applies to the opt-in policy as registered: a cap of four
  reservations per step, a 2,000 ms HTTP deadline, seed 37, the listed jitter and `Retry-After` floors,
  the six scripts above and the registered observation window for B4. It does not cover other scripts,
  larger budgets, other seeds or behavior after the window.
- **Three repeats.** Each family ran three times. All three repeats returned identical counts. The
  timing figures are single-host observations from three repeats. They are not latency, capacity, RTO or
  SLO figures, and the 4.44–5.36 s replacement readiness is a fixture observation.
- **Controls.** C3, C4 and B5 are controls whose registered rejection is the passing outcome. They are
  not recovery demonstrations. The B5 mutant is a harness-only variant used to test the checker.
- **Not covered by the protocol.** Exactly-once provider invocation or side effects, real-provider
  behavior, general egress security, effects against a kind target, independent-host or dependency
  failure recovery, high availability, capacity, production readiness, and behavior beyond the tested
  budget, scripts, fault cuts and observation windows.
- **Evidence retention.** The 33 measured `cell.json` files, which hold the stub journals, broker
  events, database snapshots and process cut records that the checker replays, are committed in this
  repository. The remaining raw files (per-cell journals, probes and image archives) exist only in the
  digest-pinned GitHub Actions artifacts, which expire under the repository's retention setting. A
  public release copy has not been made.

## Evidence committed and left out

| Path | Content | Size (bytes) |
| --- | --- | ---: |
| [campaign.json](campaign.json) | Measurement campaign: run, head, sealed inputs, images, ordered cell ledger with verdicts and counts | 76,137 |
| [sha256.json](sha256.json) | SHA-256 of every other file in the artifact, including all 33 `cell.json` | 91,769 |
| [cell-summary.json](cell-summary.json) | Derived per-cell summary: verdict, counts re-derived from each `cell.json`, arrivals, reservations, node states, timing rows, `cell.json` hash | 56,250 |
| [derive_cell_summary.py](derive_cell_summary.py) | Script that produces `cell-summary.json` and the family table from this directory | 6,876 |
| 15 core `cell.json` files, `j4-c{0..4}-{1,2,3}/cell.json`, for example [j4-c1-1](j4-c1-1/cell.json) | Per-cell evidence the checker replays: submission identity, stub journal, broker events and offsets, worker trace, cut and redelivery records, database snapshots | 2,499,041 |
| 18 B2 `cell.json` files, `provider-resilience/j4-b{0..5}-{1,2,3}/cell.json`, for example [j4-b2-1](provider-resilience/j4-b2-1/cell.json) | The same evidence for the provider-resilience cells, in the layout the protocol names | 3,047,345 |
| [Qualification campaign](../j4-46845534710-1/campaign.json), [checksum index](../j4-46845534710-1/sha256.json), [control verdicts](../j4-46845534710-1/checker-controls/verdicts.json), [journal reopen](../j4-46845534710-1/journal-reopen/reopen.json) | Qualification binding and checker-control evidence | 31,756 + 32,091 + 260 + 4,376 |
| Altered control copies [missing-call](../j4-46845534710-1/checker-controls/missing-call.json), [missing-history](../j4-46845534710-1/checker-controls/missing-history.json), [missing-reservation](../j4-46845534710-1/checker-controls/missing-reservation.json) | Copies of qualification evidence that the checker rejected as `invalid` | 144,179 + 144,355 + 144,230 |

All 33 measured `cell.json` files and `campaign.json` were copied byte for byte, and each SHA-256
matches its entry in [sha256.json](sha256.json). The qualification campaign, journal reopen and the three
control copies match the qualification artifact's checksum index.

Left out of the repository, with the artifact that holds each item:

| Item | Artifact and digest |
| --- | --- |
| Per-cell `broker.jsonl`, stub and worker journals, decoy logs, forward logs, probes, overlay, migrations, parity, relay, routes and running policies, plus `infrastructure.json` (371,864 bytes), `bootstrap.json` and `disk-reclaim.json` | `j4-measurement-46849750378-1`, `sha256:6877a98253a456f4530bb10fd0293c3c126a701f4bec5f15be22ea2101a447a7`. [sha256.json](sha256.json) lists each file's hash |
| Runtime and worker image archives (`images/runtime.tar.gz`, 28,395,573 bytes, and `images/worker.tar.gz`, 66,856,537 bytes), the 11 qualification cell directories, journal-reopen raw files, overlay and forward logs, and `infrastructure.json` | `j4-qualification-46845534710-1`, `sha256:2876498a2ee13ff93335cbf170851668606706202ebe3a5e77c80b9ef2e931f6` (288 files, 99,734,332 bytes as downloaded). The campaign file's image archive hashes match the archive entries in its checksum index |

## How the counts were computed

Run from the repository root on the committed files (the measurement directory has the same layout as the
artifact for `campaign.json`, `sha256.json` and the cells):

```bash
python -I experiments/portfolio/recorded-llm-recovery/j4-46849750378-1/derive_cell_summary.py \
  experiments/portfolio/recorded-llm-recovery/j4-46849750378-1 cell-summary.json
```

The output file is byte-identical to the committed [cell-summary.json](cell-summary.json). The same
command also accepts a downloaded `j4-measurement-46849750378-1` directory.

The script reads `campaign.json`, `sha256.json` and all 33 `cell.json` files. It counts arrivals from the
stub journal, reservations from the terminal database snapshot and rejected and after-kill arrivals from
the journal and the cut record. It exits non-zero if these differ from the verdict counts in
`campaign.json`, or if the family totals differ from `counts`. It did not. It printed:

```text
family cells pass arrivals matched rejected after_kill reservations unused success_receipts result_consumptions successful_consumptions exhaustions completions
C0 3 3 3 3 0 0 0 0 3 3 3 0 3
C1 3 3 6 6 0 3 0 0 3 3 3 0 3
C2 3 3 3 3 0 0 0 0 3 3 3 0 3
C3 3 3 3 0 3 0 0 0 0 3 0 0 0
C4 3 3 3 3 0 3 0 0 3 3 3 0 3
B0 3 3 12 12 0 0 12 0 3 3 3 0 3
B1 3 3 6 6 0 6 9 3 3 3 3 0 3
B2 3 3 9 9 0 6 9 0 3 3 3 0 3
B3 3 3 6 6 0 3 6 0 3 3 3 0 3
B4 3 3 12 12 0 0 12 0 0 3 0 3 0
B5 3 3 12 12 0 0 12 0 3 3 3 0 3
TOTAL 33 33 75 72 3 21 60 3 27 33 27 3 27
```

The checker was also replayed from a checkout whose `deploy/j4` tree is identical to `14d4fa1`, on the committed files. Running
`deploy.j4.checker.check` over every `cell.json` returned 33 `pass`.

The kill, redelivery and scheduler-gate figures come from the `cut`, `redelivery` and `scheduler` fields of
each committed `cell.json`. They are not copied into `cell-summary.json` (apart from the exit code). The timing figures come from `cells[].verdict.timing` in
`campaign.json` and are copied into `cell-summary.json`.
