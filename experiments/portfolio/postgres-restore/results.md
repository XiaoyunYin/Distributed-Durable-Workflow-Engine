# J7 PostgreSQL restore results

Measurement `j7-m2-9f4dd639` passed all three registered drills. On one GitHub-hosted `ubuntu-24.04` runner with one kind node, the controller witnessed three source PostgreSQL volume deletions and restored each database from a base backup and archived WAL. PostgreSQL for the engine and sink, and Kafka, ran beside kind on that runner. q15 qualified the measured revision. The earlier m1 campaign reached a final INVALID disposition and remains in the record. [run 46503634784](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46503634784/attempts/1) · [Measurement manifest](j7-m2-9f4dd639/manifest.json) · [Qualification manifest](j7-q15-9f4dd639/manifest.json) · [Final invalid manifest](j7-m1-58e56dc3/manifest.json)

## Per-drill outcomes

RTO runs from confirmed outage through restore, fresh broker startup, reconciliation, terminal work, the quiet observation and the independent checker. Acknowledged loss is the client response-completion gap between the last acknowledged marker and the last recovered marker. The q15 q1 row is qualification evidence outside the three measured drills. [Registered gates and reporting rules](protocol.md#clocks-cutoffs-and-independent-verdict)

| Drill and verdict | Status | RTO (s) | Acknowledged / recovered prefix | Missing IDs | Acknowledged loss (s) | Max send jitter (ms) | WAL bytes past the archive | Retained / fresh | Incomplete / unresolved / ambiguous |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Registered passing expectation | `passed` | ≤600 | 15 / contiguous M01–M12 | exactly M13–M15 | ≤16.2 | ≤100 | positive, confined to the next open segment | 17 / 4 | 0 / 0 / 0 |
| [q15 q1](j7-q15-9f4dd639/q1/evidence/verdict.json) | `passed` | 70.523 | 15 / 12 | M13, M14, M15 | 15.000 | 0.997 | 221,184 | 17 / 4 | 0 / 0 / 0 |
| [m2 r1](j7-m2-9f4dd639/r1/evidence/verdict.json) | `passed` | 71.426 | 15 / 12 | M13, M14, M15 | 15.001 | 1.047 | 198,456 | 17 / 4 | 0 / 0 / 0 |
| [m2 r2](j7-m2-9f4dd639/r2/evidence/verdict.json) | `passed` | 71.059 | 15 / 12 | M13, M14, M15 | 15.001 | 1.093 | 358,920 | 17 / 4 | 0 / 0 / 0 |
| [m2 r3](j7-m2-9f4dd639/r3/evidence/verdict.json) | `passed` | 71.506 | 15 / 12 | M13, M14, M15 | 14.956 | 1.039 | 256,128 | 17 / 4 | 0 / 0 / 0 |
| [m1 r1](j7-m1-58e56dc3/r1/evidence/verdict.json) | `invalid` at M11 | — | 10 source acks / — | — | — | — | — | — | — |
| [m1 r2](j7-m1-58e56dc3/r2/disposition.json) and [m1 r3](j7-m1-58e56dc3/r3/disposition.json) | `unperformed` | — | — | — | — | — | — | — | — |

For m1 r1, the ten source acks come from the partial ledger. The checker stopped before computing RPO or a recovered population. A dash marks an unmeasured value. [Partial ledger](j7-m1-58e56dc3/r1/evidence/ack.jsonl)

### Exact missing IDs

For each row, append `-m13`, `-m14` and `-m15` to the listed prefix. The unabridged IDs and full retained and fresh populations are in each linked verdict.

| Drill | Workflow ID prefix |
| --- | --- |
| [q15 q1](j7-q15-9f4dd639/q1/evidence/verdict.json) | `j7-9fa979ead37a2a0ada8dcb1e963e99be4201227fe2388301a6aec83ffd3ab205` |
| [m2 r1](j7-m2-9f4dd639/r1/evidence/verdict.json) | `j7-b1b86c93e0c9b91bb1e78b18bc282a73337fb1b092a1ed96bb5547bf47cf7c08` |
| [m2 r2](j7-m2-9f4dd639/r2/evidence/verdict.json) | `j7-2e44ffd2a5408d7792619bb06203b57c7eb2b2c62f18cb1fb71b05b37a0a7d46` |
| [m2 r3](j7-m2-9f4dd639/r3/evidence/verdict.json) | `j7-db5ecb569db906237c073196f842532922d96fbc650b90aa6c57d03e4c8c53e2` |

### Clock brackets and WAL boundary

Markers used the registered 5 s cadence. The 1 s response deadline and 250 ms acknowledgment-to-fsync bound apply per marker. The cadence bounds adjacent marker commit separation to 6.2 s under the registered timing limits. The bracket below bounds the time between the last recovered and last acknowledged commits. Its registered width is at most 2 s. LSNs refer to the source timeline. [RPO and clock rules](protocol.md#clocks-cutoffs-and-independent-verdict)

| Drill | Commit-time difference (s) | Max response (ms) | Max acknowledgment-to-fsync (ms) | Archive-end LSN / source flush LSN |
| --- | --- | ---: | ---: | --- |
| [q15 q1](j7-q15-9f4dd639/q1/evidence/ack.jsonl) | 14.995–15.004 | 12.588 | 0.579 | `0/7000000` / `0/7036000` |
| [m2 r1](j7-m2-9f4dd639/r1/evidence/ack.jsonl) | 14.996–15.006 | 29.120 | 27.026 | `0/7000000` / `0/7030738` |
| [m2 r2](j7-m2-9f4dd639/r2/evidence/ack.jsonl) | 14.994–15.006 | 65.110 | 3.037 | `0/7000000` / `0/7057A08` |
| [m2 r3](j7-m2-9f4dd639/r3/evidence/ack.jsonl) | 14.952–15.005 | 134.554 | 0.870 | `0/7000000` / `0/703E880` |

### Recovery phases

Times are seconds after confirmed outage. The full clock record includes first replay, verified replay end, broker readiness, both redispatch notices, and the quiet observation.

| Drill | Source volume absent | Database ready | Pre-write snapshot verified | Endpoint open | First fresh write and both redispatch notices | All terminal upper bound | Checker pass |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Registered deadline | 30 | reported separately | 180 | 300 | 360 | 480 | 600 |
| [q15 q1](j7-q15-9f4dd639/q1/evidence/verdict.json) | 0.116 | 4.339 | 4.598 | 15.262 | 33.420 | 40.135 | 70.523 |
| [m2 r1](j7-m2-9f4dd639/r1/evidence/verdict.json) | 0.337 | 5.898 | 6.241 | 20.630 | 34.187 | 40.126 | 71.426 |
| [m2 r2](j7-m2-9f4dd639/r2/evidence/verdict.json) | 0.324 | 5.790 | 6.130 | 20.721 | 35.739 | 40.330 | 71.059 |
| [m2 r3](j7-m2-9f4dd639/r3/evidence/verdict.json) | 0.406 | 6.531 | 6.867 | 19.775 | 34.106 | 39.898 | 71.506 |

### Database and media sizes

Sizes are bytes. DB order is backup, before kill, initial target, final target. Cluster and WAL order is before kill, initial target, final target. The registered caps are 128 MiB for the engine database and 512 MiB each for the plain backup and archived WAL. [Runner and media caps](protocol.md#profiles-hosted-admission-and-budget)

| Drill | Engine DB | Cluster | WAL | Backup | Archive | Final sink DB |
| --- | --- | --- | --- | ---: | ---: | ---: |
| [q15 q1](j7-q15-9f4dd639/q1/evidence/verdict.json) | 9,868,991 / 10,614,463 / 10,655,423 / 10,778,303 | 34,063,948 / 33,783,020 / 33,905,900 | 83,886,418 / 83,886,121 / 83,886,121 | 33,798,599 | 100,663,634 | 8,304,319 |
| [m2 r1](j7-m2-9f4dd639/r1/evidence/verdict.json) | 9,868,991 / 10,598,079 / 10,655,423 / 10,745,535 | 34,047,564 / 33,783,020 / 33,873,132 | 83,886,418 / 83,886,121 / 83,886,121 | 33,798,599 | 100,663,634 | 8,304,319 |
| [m2 r2](j7-m2-9f4dd639/r2/evidence/verdict.json) | 9,868,991 / 10,688,191 / 10,655,423 / 10,761,919 | 34,137,676 / 33,783,020 / 33,889,516 | 83,886,418 / 83,886,121 / 83,886,121 | 33,798,599 | 100,663,634 | 8,304,319 |
| [m2 r3](j7-m2-9f4dd639/r3/evidence/verdict.json) | 9,868,991 / 10,606,271 / 10,630,847 / 10,770,111 | 34,055,756 / 33,758,444 / 33,897,708 | 83,886,418 / 83,886,121 / 83,886,121 | 33,798,599 | 100,663,634 | 8,304,319 |

### Reconciled population

Each passing drill recovered M01–M12, D1, D2, F1, L1-1 and E1, then completed fresh workflows N1–N4. D1 and D2 completed via `attempt.redispatch` on fresh Kafka. The stale owner and worker challenges returned `LEASE_NOT_OWNED` and `STALE_ATTEMPT`. Each E1 receipt records one sink mutation at resource revision 1, a signed lookup and zero replacement apply calls. The three witnessed losses were the acknowledged marker suffix.

| Drill | Fresh-broker redispatch | Stale owner and worker | Retained effect receipt |
| --- | --- | --- | --- |
| q15 q1 | [D1 and D2](j7-q15-9f4dd639/q1/evidence/redispatch.json) | [Owner and worker outcomes](j7-q15-9f4dd639/q1/evidence/ack.jsonl) · [worker denial](j7-q15-9f4dd639/q1/evidence/worker.json) | [`2477a9ef-2756-40aa-a767-2157b3c582a2`](j7-q15-9f4dd639/q1/evidence/orphan.json) |
| m2 r1 | [D1 and D2](j7-m2-9f4dd639/r1/evidence/redispatch.json) | [Owner and worker outcomes](j7-m2-9f4dd639/r1/evidence/ack.jsonl) · [worker denial](j7-m2-9f4dd639/r1/evidence/worker.json) | [`14f7606f-2f5f-4cda-a613-af2b32d5ca5e`](j7-m2-9f4dd639/r1/evidence/orphan.json) |
| m2 r2 | [D1 and D2](j7-m2-9f4dd639/r2/evidence/redispatch.json) | [Owner and worker outcomes](j7-m2-9f4dd639/r2/evidence/ack.jsonl) · [worker denial](j7-m2-9f4dd639/r2/evidence/worker.json) | [`139afa6b-4a1e-420f-be57-65dd25b66720`](j7-m2-9f4dd639/r2/evidence/orphan.json) |
| m2 r3 | [D1 and D2](j7-m2-9f4dd639/r3/evidence/redispatch.json) | [Owner and worker outcomes](j7-m2-9f4dd639/r3/evidence/ack.jsonl) · [worker denial](j7-m2-9f4dd639/r3/evidence/worker.json) | [`80d3dcee-71db-4c9d-b3ac-04cdfe6a6247`](j7-m2-9f4dd639/r3/evidence/orphan.json) |

## Qualification history

| Attempt | Revision | Disposition | Hosted evidence |
| --- | --- | --- | --- |
| q1 | `2649e5a` | Invalid. The controller stopped before retaining required evidence. | [run 46267588298](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46267588298/attempts/1) |
| q2 | `fa8595b` | Invalid. Stopped at first marker submit. | [run 46284960451](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46284960451/attempts/1) |
| q3 | `606f137` | Invalid. E1 source sink identity or state check. | [run 46297816258](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46297816258/attempts/1) |
| q4 | `a8fa2e1` | Invalid. Source writer freeze timed out. | [run 46310866277](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46310866277/attempts/1) |
| q5 | `72d7a80` | Invalid. Isolated target exited awaiting archive recovery. | [run 46342825880](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46342825880/attempts/1) |
| q6 | `b2f5ee2` | Invalid. Target observer could not read the data directory setting. | [run 46358696805](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46358696805/attempts/1) |
| q7 | `ef2be74` | Invalid. M04 missed the send window after an intent fsync stall. | [run 46370390499](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46370390499/attempts/1) |
| q8 | `ef2be74` | Invalid. Missing cgroup accounting overlapped writer freeze. | [run 46373435108](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46373435108/attempts/1) |
| q9 | `37fdc56` | Invalid. Source Kafka retirement rejected extra CLI stdout. | [run 46386711451](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46386711451/attempts/1) |
| q10 | `2c4fe1b` | Invalid. Source E1 witness lacked the flush LSN. | [run 46398872537](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46398872537/attempts/1) |
| q11 | `dbc2e96` | Invalid. Missing cgroup accounting cancelled source API retirement. | [run 46409832151](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46409832151/attempts/1) |
| q12 | `799fcaa` | Invalid. E1 rebind identity check failed before the failing term could be retained. | [run 46461240740](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46461240740/attempts/1) |
| q13 | `9224d95` | Invalid. Equal E1 grant instants compared unequal by timezone location. | [run 46474968023](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46474968023/attempts/1) |
| q14 | `58e56dc` | Passed. R472 superseded this candidate. | [run 46487771938](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46487771938/attempts/1) |
| q15 | `9f4dd63` | Passed. Exact revision and seal used to admit m2. | [run 46501602844](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46501602844/attempts/1) |

q15 reproduced its passing verdict on the projected bundle and verified cleanup. The healthy sibling and all four controls met their checks. The four intentional rejections were `PRE_CUT_MARKER_MISSING`, `POST_CUT_MARKER_PRESENT`, `WAL_ARCHIVE_GAP` and `CONSUMER_GENERATION_MISMATCH`. The qualification record is identical in the full artifact and its seal. [Qualification](j7-q15-9f4dd639/qualification.json) · [Controls](j7-q15-9f4dd639/qualification-controls.json) · [Seal](j7-q15-9f4dd639/qualification-seal/qualification.json)

## Final invalid measurement

`j7-m1-58e56dc3` is final INVALID under the registered zero-retry rule. In r1 the M11 intent row was recorded on the 5 s schedule. The intent fsync took 133.4 ms inside the old send path, which exceeded the 100 ms send bound. The ledger records M11 as `not_sent` with `MISSED_SEND_WINDOW`. The stop rule left r2 and r3 unperformed. R472 moved token preparation and the durable intent before the scheduled send, with the original schedule and thresholds. After fresh qualification, m2 ran as a separate campaign and all 45 measured marker offers stayed within the send window. [run 46490036476](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46490036476/attempts/1) · [Campaign](j7-m1-58e56dc3/campaign.json) · [M01–M11 ledger](j7-m1-58e56dc3/r1/evidence/ack.jsonl) · [Failure](j7-m1-58e56dc3/r1/evidence/stage-failure.json) · [R472 implementation](../../../internal/j7markers/sender.go)

## Retention and independent replay

Each campaign manifest records its Actions run, attempt, revision, candidate seal, artifact IDs and service-reported ZIP digests. The six projected indices bind the extracted evidence bytes. The campaign manifests hash the retained summaries. The repository's K6 `CREDENTIAL_PATTERN` and explicit DSN and bearer checks scanned all 261 retained files. A temporary Go test overlay ran J7's `safeEvidenceValue`, `openBundle` and `publicEvidence` checks and used `diagnosticLineSafe` for the numeric capacity records. The hosted drills witnessed physical recovery. Offline replay reproduces the logical verdict from the projection. [q15 manifest](j7-q15-9f4dd639/manifest.json) · [m2 manifest](j7-m2-9f4dd639/manifest.json) · [m1 manifest](j7-m1-58e56dc3/manifest.json)

Run from the repository root. For each row, set `$drill` to its listed directory under `experiments/portfolio/postgres-restore/`.

```powershell
$env:GOMAXPROCS = '2'
$drill = 'experiments/portfolio/postgres-restore/j7-q15-9f4dd639/q1'
$dir = (Resolve-Path (Join-Path $drill 'evidence')).Path
$digest = (Get-Content -LiteralPath (Join-Path $drill 'index.sha256') -Raw).Trim()
go run -p 1 ./cmd/j7-media verify-drill -dir $dir -index-sha256 $digest -replay
```

| Drill directory under this experiment | Bound index SHA-256 | Exit and verdict | Exact stdout |
| --- | --- | --- | --- |
| `j7-q15-9f4dd639/q1` | [dd923483978623800b1de20afb2679aa7053dd54d24160ef9eab9e4a06664778](j7-q15-9f4dd639/q1/index.sha256) | 0, `passed` | [Byte-identical verdict](j7-q15-9f4dd639/q1/replay.json) |
| `j7-m2-9f4dd639/r1` | [e854451391fe366f449fdcb4f5b45609bfa7eef36c42e636b9db06312ed858bb](j7-m2-9f4dd639/r1/index.sha256) | 0, `passed` | [Byte-identical verdict](j7-m2-9f4dd639/r1/replay.json) |
| `j7-m2-9f4dd639/r2` | [656d09baddd76e8f11e7410f8ff07d9c0d84e3ae664d21a5ae0af18ea7e90c9f](j7-m2-9f4dd639/r2/index.sha256) | 0, `passed` | [Byte-identical verdict](j7-m2-9f4dd639/r2/replay.json) |
| `j7-m2-9f4dd639/r3` | [ae2f0e4bc6bae74fdb8128531179b9fbe8ad1c6b300bafa6b53398473cbbea8f](j7-m2-9f4dd639/r3/index.sha256) | 0, `passed` | [Byte-identical verdict](j7-m2-9f4dd639/r3/replay.json) |
| `j7-m1-58e56dc3/r1` | [6326b95dedc71521f2e9020e5db97d69020e4404d03316aa4d449449efe88412](j7-m1-58e56dc3/r1/index.sha256) | 1, `invalid` | [Byte-identical verdict](j7-m1-58e56dc3/r1/evidence/verdict.json) |

## Limits

The evidence covers one runner type, one colocated single-node kind CI fixture, and the registered PostgreSQL process kill and named-volume deletion with the host, archive and sink surviving. It supports the reported RTO, witnessed marker losses and reconciliation for these database sizes and cohorts. Host and site loss, independent failure domains, HA, zero data loss, production readiness, recovery SLOs, capacity, throughput and general exactly-once effects are outside this evidence. [Measured workflow](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/blob/9f4dd639fcfb78db672b4a5ea80a0e4c91ab4834/.github/workflows/j7.yml) · [Registered claim boundary](protocol.md#evidence-and-public-claims)
