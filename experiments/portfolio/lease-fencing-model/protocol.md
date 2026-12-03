# J17 slice 0 — a lost lease and a lost claim

## Frozen protocol

Base `56fbc6284566bb97b50dbdf466fcf74d708f53c0`. These bounds, checks, expected outcomes and closure criteria were written before reading any TLC run. The question is whether work carrying the *lost issuance* can change state after promotion, even if the bits on the wire are valid again. The test client retains its original request identity across the cut. Staleness comes from that history, independently of the store's predicate.

### Population and fault

- One partition (2), one runnable probe workflow, one node (`pure.echo`), iteration 0, revision initially 1. One attempt number (1) can be allocated on each branch, with two distinct claim tokens and two logical worker request holders. Processes A, B and C each have a stable owner UUID. B survives and can use both its saved reference and its new acquisition. C represents the different process in the control. Each path uses two or three owners.
- One replayed baseline A/epoch 1, one expired-lease takeover B/2 on timeline 1, one isolated promotion to timeline 2, exactly one lost suffix. The committed suffix comprises acquire, schedule, create attempt and claim for this scope. Truncation restores the published baseline rows atomically. Time, callers, acknowledged replies and the independent sink survive. There is no writable old primary after promotion. Other replay prefixes, split brain, multiple partitions, repeated promotions and clock regressions are outside the experiment.
- Reissue scenarios are `same` (B/2), `different` (C/2), and `later` (B/2 expires on the promoted writer, B acquires again at epoch 3 before the challenge). The last is a synthetic epoch discriminator. Expiry abstracts the database clock crossing the persisted deadline. Live renewal and live same-owner acquisition extend that deadline with the same identity and project to stuttering. A different owner cannot take a live lease. Once the final lease is issued it remains live through the probes. The single-partition locked transactions are atomic.
- The Fixed nonce is minted once per *new lease lifetime*. Four distinct mint labels suffice (baseline, lost, reissued, later). These labels abstract collision-free independent random draws, including after rollback. They grant no access to the timeline. Current and Weakened carry only partition, owner and numeric epoch. All variants use independent fresh worker UUIDs. Possession, redelivery and delay are possible, guessing and tampering are excluded.
- One independent cooperating sink key, shared by an original pre-promotion application and up to two subsequent deliveries of the same logical effect. One durable sink receipt survives engine WAL loss. Deliveries can interleave with the fence probes. Count actual first applications separately from receipt presence. This projects just the sink admission decision, with the other grant, scope, resource, revision and fence conditions satisfied. J10's effect trial is a separate workflow from the pure worker probe.
- Progress assumes eventual scheduling of enabled drill steps, one stable promoted writer, valid inputs, current expected revision and eventual delivery. No elapsed time bound. Terminal stuttering is allowed. A missing guard on a stale call must be visible even if fresh work subsequently succeeds.

### Rule ledger

Source locations refer to the base above.

| Rule | Implementation or witness |
| --- | --- |
| Acquire, compare TTL and owner under the partition row lock, choose old epoch or old epoch + 1, update row, ACK after commit | `internal/state/store.go:608–649,669–672`. The optional acquisition audit ID at 655–662 is absent from the reference in `internal/state/types.go:272–283`. |
| Releasing nulls owner and expiry. Renewal checks the supplied ref then extends the deadline. The fence compares partition, owner, epoch and DB time under lock | `internal/state/store.go:689–701,718–739,747–766`. Explicit release is outside the frozen fault path. |
| Lease-bearing API requests pass their fields to the store. A denied owner store call maps to a conflict over HTTP | `internal/api/server.go:178–184,444–445,466–472,568,625,1066–1067`. J10 calls the store directly and types its denial as `LEASE_NOT_OWNED` in `internal/j7fences/promotion.go:131–166`. |
| Owner challenge uses the observed current revision. Lock lease, lock workflow, verify partition/revision, advance by one | `internal/j7fences/promotion.go:140–164`, `internal/state/store.go:787–805,886–896`. Both challenges are runnable-to-runnable. |
| Schedule and create a dispatchable attempt, increasing revision twice. First number is max surviving number + 1 | `cmd/j7-media/promotion_probe.go:27–62`, `internal/state/store.go:1191–1214,1276–1315`. Other workflow transitions and outbox delivery project away. |
| Claim current dispatchable attempt by workflow/node/iteration/number, mint and persist token before ACK. A matching retry of a still-current request returns its existing token (stuttering) | `internal/state/store.go:1349–1359,1370–1397,1403–1427,1432–1454,145–152`, `internal/api/server.go:305–312`. |
| The pure worker result locks the workflow/node and looks up the attempt by identity **and token**. Current claimed state is required to commit a new result and revision. An identical terminal retry returns the receipt | `internal/state/store.go:1574–1626,1646–1651,1664–1694`. The HTTP input and 409 mapping are in `internal/api/server.go:379–405,1056–1059`. Heartbeat uses the same current token at `internal/state/store.go:1496–1518`. Evidence-only late reports, timeouts and K6 staging have other semantics and are excluded from this result path. |
| The separate effect key is reused on retry. Matching receipt returns duplicate/found, first apply inserts receipt and mutates resource together | `internal/state/store.go:1241–1255`, `internal/effects/k6sink/store.go:198–215,226–232,288–309`, `sink-migrations/000001_k6_sink.up.sql:88–89`. J10 reconciles admissions and replacement lookup in `internal/j10promotion/effects.go:70–85`. |
| Same/different scheduler reissue, typed before/after challenge and replay of both worker tokens | `cmd/j7-media/promotion_cutover.go:268–322`, `internal/j10promotion/fences.go:132–208`. WAL truncation, mint freshness, fair scheduling and the Fixed field are model assumptions or proposed changes. |

### Registered verdicts

`NoStaleLeaseEffect` checks the revision delta of a write carrying the saved lost lease. `NoStaleWorkerEffect` checks whether the lost worker result changed the attempt or revision. Neither oracle decides whether a credential matches. `NoDuplicateAdmission` checks the independent admission count per logical key. `FreshProgress` requires eventual successful fresh owner write and fresh worker result from the initial state on every fair path. A bounded number of protocol steps and weak fairness of the next step exclude infinite idle prefixes. Deadlock checking stays on.

| Configuration | Reissue paths | Required exhaustive verdict |
| --- | --- | --- |
| Current | same | Invariant violation, exactly `NoStaleLeaseEffect`, at epoch 2 |
| CurrentControls | different, later | All safety and progress checks pass |
| CurrentReplay | same | Continue past the registered owner violation. Check that the stale write actually advanced, both fresh calls progress, the stale worker has no effect and the sink has one admission. |
| Fixed | same, different, later | All safety and progress checks pass with a fresh acquisition nonce added to the reference and equality check |
| Weakened | later | Remove only numeric epoch equality from Current. Require `NoStaleLeaseEffect` violation on B/2 against live B/3. CurrentControls checks this same input with epoch equality enabled. |

### Counterexample correspondence to J10

Run `47040430154`, attempt 1, campaign `j10-m1-56fbc628`, async `lost-same/bundle`. The expected minimal failing prefix and the remainder of the measured trace are distinguished below.

| Model action | Witness |
| --- | --- |
| Init, Expire, Acquire | `fences.json` source/replayed baseline is A (`cb56dd02…`), partition 2, epoch 1, revision 1. After expiry B (`32bc81e2…`) takes epoch 2. `ack.jsonl` records the `lost-acquire` ACK. |
| Schedule, CreateAttempt, Claim | Source revision 3, attempt 1, token digest `b14cd2bd…`, `lost-claim` HTTP 200. The source before/after flush positions are 0/3162FE0 and 0/3164658. |
| Promote | `wal.json` cut standby flush/replay 0/3162FE0, primary flush 0/3165B68. `phases.json` records exit 137, isolation, timeline 1 → 2, old writer denied before endpoint switch. Promoted baseline A/1 has expired, revision is 1 and there is no claim. |
| Reissue, StaleOwner | Process `115316-d488dd49-5f73-4619-a54b-e9918dee3d4c` reacquires B/2. `fences.json` and the ACK ledger bracket the lost-reference write at revisions 1 → 2. This is the Current counterexample endpoint. |
| FreshOwner, Schedule, CreateAttempt, Claim, StaleWorker, FreshWorker | Beyond the failing prefix, fresh owner advances 2 → 3. Attempt 1 is claimed anew, digest `1132b18b…`. Stale worker gets 409 `STALE_ATTEMPT`, revision stays 5 with no result recorded. Fresh worker gets 200, revision 6 with result recorded. CurrentReplay checks this continuation. The whole-scope hash changed across the rejection (R512). The worker observation here concerns the result row and revision, and leaves concurrent churn unattributed. |
| Different reissuer | The sibling `lost-different` bundle records a different process/owner at epoch 2. Both lost calls are rejected, fresh calls succeed. |

### Reproduction and acceptance

The workflow runs the five configs on public GitHub-hosted ubuntu-24.04, CPU only, Docker-free, on pull request or manual dispatch of the reviewed ref. Temurin 21, resolved by setup-java at run time, with the exact `java -version` retained in each artifact. setup-java v4.7.1 commit `c5195efecf7bdfc987ee8bae7a71cb8b11521c00`. Download `tla2tools.jar` from the stable [TLA+ v1.7.4 release](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4) and verify SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88` before use. Version v1.8.0 is a rolling pre-release whose jar is rebuilt, so it cannot be hash-pinned; all five configurations were re-checked under v1.7.4 with identical verdicts and state counts. For each config run `tla2sany.SANY LeaseFencing.tla` then `tlc2.TLC -workers 1 -config CONFIG.cfg LeaseFencing.tla` from the model directory with the verified jar on the classpath. Require TLC exit 12 plus the named invariant and trace for a negative, exit 0 with completed search and temporal checking for a pass. Preserve stdout/stderr even on unexpected verdicts. A local smoke uses one post-promotion sink delivery and one reissue scenario at a time, Java heap at most 1 GiB and one TLC worker. Hosted runs use two deliveries. No Monte Carlo or depth cutoff.

For the hosted record retain the tested head, run/attempt, configs, tool pins, logs, counts, named counterexamples and artifact identity under `experiments/portfolio/lease-fencing-model/<run-id>/` when the run exists. A green workflow means the registered outcomes were reproduced, including the unsafe Current outcome. J17 stays open for R511 and reviewed, qualified lost-same **and** lost-different reruns. D15 records the original unsafe case, the bounded verdicts and safe reissue only if both corrected drills reject the saved references and tokens, admit fresh progress, reconcile surviving/new work and show no invariant break or duplicate effect. Report any failed qualification, attribution ambiguity or unperformed drill as open, with the tested owner, WAL, topology and effect limits.
