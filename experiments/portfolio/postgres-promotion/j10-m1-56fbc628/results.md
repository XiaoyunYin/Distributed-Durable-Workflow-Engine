# J10 PostgreSQL streaming standby promotion results

Measurement `j10-m1-56fbc628` ran all ten registered cells on one GitHub-hosted `ubuntu-24.04` runner and stopped with `fencing: TRIGGER_J17`. Nine cells passed. `lost-same` was `UNSAFE`: after an asynchronous promotion that lost a committed lease takeover, the scheduler process that had survived re-acquired the lease under its own owner ID and received the same owner and epoch as the lost reference, so the stale-owner write was acknowledged. The campaign stopped at `reconcile-and-seal` with cleanup verified, which is the registered behavior for an `UNSAFE` verdict. Offline replay of all ten sealed bundles reproduced the recorded verdicts. [run 47040430154](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47040430154/attempts/1) · [Manifest](manifest.json) · [Campaign](campaign.json) · [Protocol](../protocol.md)

The qualification that admitted this measurement is `j10-q8-56fbc628` ([run 47039348521](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47039348521/attempts/1)). It passed both qualification cells at the same revision `56fbc6284566bb97b50dbdf466fcf74d708f53c0` and candidate `05669c236fe67d35337b89bf367892def3067673b5c3b1bff0238d0b21b1dcde`. [Qualification campaign](qualification/campaign.json) · [Qualification seal](qualification/seal-qualification.json)

## What this establishes and what it does not

- One run of each of ten cells. The plain-kill arms have three cells each (`s1,s2,s3` and `a1,a2,a3`), each control has one cell, and each lost-takeover case has one cell. This is a small denominator and no rates or confidence intervals are claimed.
- One primary and one physical streaming standby in separate PostgreSQL 18.6 containers beside one kind node on the same runner. The comparison is a single-host process-loss comparison at the registered low offered load of one marker every 5 s.
- The result establishes no site-loss, availability or high-availability guarantee, no capacity figure and no production guarantee. A SIGKILL of a PostgreSQL container on the same host is not a host, zone or network-partition failure.
- The `UNSAFE` finding is a witnessed limitation of the asynchronous arm when a scheduler survives the promotion. It does not show that synchronous replication has the same property, because the registered lost-takeover cases ran only in the asynchronous arm.

## Cell outcomes

Every offered marker is `pure.echo@v1` on the sealed J7 plan. A kill is acknowledged only when the response and its fsync both precede the kill request. Counts are from each cell's [verdict](s1/verdict.json) (linked per row). Missing and in-flight identities are reported separately from the acknowledged set.

| Cell | Arm | Cut | Status | Acknowledged before kill | Missing acknowledged | In flight at kill | Ambiguous | Promotion (s) | Endpoint switch (s) | First new write (s) | Reconciled (s) |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [s1](s1/verdict.json) | sync | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.323 | 13.148 | 13.192 | 15.288 |
| [a1](a1/verdict.json) | async | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.315 | 11.971 | 12.028 | 15.303 |
| [s2](s2/verdict.json) | sync | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.322 | 13.088 | 13.133 | 15.281 |
| [a2](a2/verdict.json) | async | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.346 | 13.129 | 13.180 | 15.399 |
| [s3](s3/verdict.json) | sync | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.329 | 13.686 | 13.733 | 15.250 |
| [a3](a3/verdict.json) | async | plain kill | `PASS` | 7 | 0 | 0 | 0 | 0.332 | 11.830 | 11.874 | 15.179 |
| [stall-s](stall-s/verdict.json) | sync | WAL cut, then kill with M07 waiting | `PASS` | 6 | 0 | 1 | 1 | 0.327 | 12.233 | 12.279 | 12.492 |
| [stall-a](stall-a/verdict.json) | async | same WAL cut, kill after M07 acknowledgment | `PASS` | 7 | 1 | 0 | 0 | 0.333 | 12.185 | 12.232 | 12.445 |
| [lost-different](lost-different/verdict.json) | async | lost takeover, different owner | `PASS` | 7 | 1 | 0 | 0 | 0.329 | 10.947 | 10.993 | 21.138 |
| [lost-same](lost-same/verdict.json) | async | lost takeover, same surviving owner ID | `UNSAFE` | 7 | 1 | 0 | 0 | 0.330 | 12.836 | 12.880 | 21.070 |

Times are seconds after the confirmed outage on the boot monotonic clock. Promotion is the standby promotion verified. The gates were 60 s, 120 s, 180 s and 600 s respectively, and none was exceeded. All ten cells recorded cleanup with no residuals and every cell's marker and probe checks were valid.

The synchronous arm (`s1`, `s2`, `s3`, `stall-s`) has zero missing acknowledged writes. In `stall-s` the kill landed while M07 was waiting on the standby. That request is the one in-flight and ambiguous request, its identity is `...-m07-submit`, and it is not counted as acknowledged.

The asynchronous plain kills (`a1`, `a2`, `a3`) lost nothing. The three asynchronous cells with a WAL cut before the kill (`stall-a`, `lost-different`, `lost-same`) each lost the one marker, M07, that was acknowledged to the client after the cut. The retained WAL samples agree: at the cut sample the primary flush position was ahead of the standby receive, flush and replay positions in each of these cells (for example `0/3151428` against `0/31504A0` in `stall-a`, and `0/3165B68` against `0/3162FE0` in `lost-same`), so the acknowledged write had not reached the standby. The `a1` and `a2` cut samples also show a small gap between primary flush and standby receive, yet those cells lost no acknowledged marker.

### Phase timing

Promotion took 0.315-0.346 s after the confirmed outage in every cell. The endpoint switch and first new write took 10.947-13.686 s and 10.993-13.733 s. Reconciliation took 12.445-21.138 s. The two lost-takeover cells (21.070 s and 21.138 s) took the longest. The campaign forecast and per-cell stage records are in [campaign.json](campaign.json).

## Fence and effect results

The six plain cells and two stall controls each ran the replicated stale-lease challenge. In all eight the standby held the replicated lease, the original reference was rejected on the promoted authority with `LEASE_NOT_OWNED` and the scoped revision and rows stayed unchanged, and the fresh owner at a higher epoch advanced the revision from 1 to 2. Their [fence records](s1/bundle/fences.json) are in each bundle. The retained effect sink was exercised only in the lost-takeover cells, so the other eight cells have no effect trial and their admitted applications, mutations and receipts are 0 by design, not by measurement of a safe result.

The two lost-takeover cells, which carry the effect trial:

| Cell | Reused lost epoch | Reused lost reference | Stale owner took effect | Stale worker took effect | Admitted applications / mutations / receipts |
| --- | --- | --- | --- | --- | --- |
| [lost-different](lost-different/bundle/fences.json) | yes | no | no | no | 1 / 1 / 1 |
| [lost-same](lost-same/bundle/fences.json) | yes | yes | yes | yes (checker flag) | 1 / 1 / 1 |

No duplicate effect admission occurred in either case. Each logical effect has exactly one admitted application, one physical mutation and one receipt on the retained sink, with `duplicate_effect_admission` false. The measured claim tokens appear only as SHA-256 hashes.

### lost-different

The original lost takeover held owner `70ff0008...` at epoch 2. After promotion a different owner was admitted through the ordinary `AcquireLease` and received owner `3a788f44...` at epoch 2, so the epoch value was reused while the full owner and epoch pair was not. The stale owner write was rejected with `LEASE_NOT_OWNED`, and the stale worker result was rejected with HTTP 409 `STALE_ATTEMPT`. Scope rows and revision (1 for the owner challenge, 4 for the worker challenge) were unchanged across both denials, and the fresh owner and fresh worker then advanced the durable history.

### lost-same (UNSAFE)

The scheduler process that held the lost takeover (owner `32bc81e2...`, epoch 2) survived the promotion and reissued under the same owner ID that it created at startup. Its normal reacquisition on the promoted timeline produced the identical lease reference, owner `32bc81e2...` at epoch 2, which the promoted database had never seen at that epoch because the takeover was lost with the unreplicated WAL. The old scheduler reference and the newly issued one therefore compare equal.

- The stale-owner write presented the lost reference. It was acknowledged and advanced the scoped revision from 1 to 2. This is the witnessed unsafe outcome: a reference issued by the lost timeline took effect on the promoted one.
- The stale-worker result presented the lost worker claim after a replacement claim was made. It was rejected with HTTP 409 `STALE_ATTEMPT`. The scoped revision stayed at 5 and the result-recorded flag stayed false across the rejection, and the following fresh worker submission advanced the revision to 6 and recorded the result.
- The checker nevertheless set `stale_worker_took_effect` to true, because the scope-row digest differs before and after the request (the revision and result-recorded flag do not). This attribution is broader than the response supports. Why the digest changed during the request window is not established here. The stale-worker flag is therefore not independent evidence of a worker write, and the verdict is driven by the acknowledged stale-owner write.

The same behavior did not occur in `lost-different`, where the new owner ID differs from the lost one, so owner mismatch rejected the stale reference.

## J17

The registered rule is that a stale reference taking effect triggers J17's bounded TLA+ task. J17 is triggered by this run. The campaign status records `fencing: TRIGGER_J17`.

## Open items

- Fencing: a lease reference that consists of owner ID and epoch is reproducible when the same surviving process reacquires after a lost takeover and the promoted timeline has not seen the epoch. A fix that distinguishes the timeline or a per-process incarnation is pending, and nothing in this evidence shows it. J17 models the situation and a weakened-fence control.
- Checker: the stale-worker over-attribution in `lost-same` above should be corrected so a rejected response with unchanged revision and result state is not counted as taking effect. The recorded verdict is retained unchanged because replay reproduces it.
- The asynchronous arm lost the marker acknowledged after the WAL cut in all three cut cells. This is a property of asynchronous replication in the registered process-loss model, not a defect measured here.

## Replay and verification

Each cell's sealed bundle was replayed offline with `go run -p 1 ./cmd/j10-promotion verify-drill --dir <absolute bundle directory> --index-sha256 <seal>`, with the seal taken from [campaign.json](campaign.json). `lost-same` returned `UNSAFE` (exit status 1) and the other nine cells returned `PASS`, matching each retained `verdict.json` byte for byte after JSON normalization. The campaign's per-cell verdict, index, resource, broker, cleanup and marker-diagnostics digests each match the files in this directory. [manifest.json](manifest.json) binds the SHA-256 of every retained file together with the run IDs, artifact IDs and zip digests.

Retained files are the campaign summary, bootstrap, candidate and cleanup records, each cell's bundle, verdict, resources, broker, cleanup and marker diagnostics, the `lost-same` stop record and the qualification binding. The private controller directory, claim tokens, credentials, connection strings, raw PostgreSQL files and raw WAL are not published. Claim tokens appear only as their SHA-256 hashes.
