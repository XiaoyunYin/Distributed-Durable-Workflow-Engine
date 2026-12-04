# J10 lost-takeover rerun after the lease-nonce fix

Campaign `j10-lt1-2c5e0e17` reran only the two lost-takeover drills, `lost-different` and `lost-same`, against revision `2c5e0e17cc4bf240d92cc608d6b2e0a926a0f43b`, which contains the R511 lease-nonce fix. Both cells passed and the campaign stopped with `fencing: D15_REVIEW`, cleanup verified. The stale-owner write that was acknowledged in the original `lost-same` measurement was rejected, and the stale worker result was rejected, while the fresh owner and fresh worker made progress. [run 47266567441](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47266567441/attempts/1) · [Manifest](manifest.json) · [Campaign](campaign.json) · [Protocol](../protocol.md)

The rerun was admitted by qualification `j10-q9-2c5e0e17` ([run 47264681754](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47264681754/attempts/1)), which passed both qualification cells at the same revision and candidate `8602de4d278f3a46987c6a8b893b002fadcfc7a09a0153182da8a1b7d0fd6476`. [Qualification campaign](qualification/campaign.json) · [Qualification seal](qualification/seal-qualification.json)

## What was found before and what changed

The original measurement, [`j10-m1-56fbc628`](../j10-m1-56fbc628/results.md), ran all ten registered cells and found `lost-same` `UNSAFE`. After an asynchronous promotion that lost a committed lease takeover, the scheduler process that survived re-acquired the lease under its own owner ID and received the same owner and epoch as the lost reference. A lease reference made only of owner ID and epoch then compared equal across the two timelines, so the stale-owner write was acknowledged and advanced the revision from 1 to 2. That record is kept unchanged. [Original results](../j10-m1-56fbc628/results.md)

R511 changed the lease reference. A server-minted nonce is now stored with the partition lease (migration `000027_lease_nonce`) and is carried in the lease reference next to owner and epoch. A new nonce is minted when a new lease lifetime starts (the lease is expired or empty and the epoch increases), and renewal or same-owner reacquisition of a still-live lease keeps it. Lease-bearing writes compare partition, owner, epoch and nonce, together with the database-clock expiry, under the partition row lock (`internal/state/store.go`, `leaseAuthorizes`). A same-owner, same-epoch reissue after a lost takeover therefore carries a different nonce from the lost one, so a reference issued on the lost timeline no longer matches.

## Cell outcomes

Counts are from each cell's [verdict](lost-same/verdict.json) (linked per row). Times are seconds after the confirmed outage on the boot monotonic clock.

| Cell | Arm | Owner case | Status | Acknowledged before kill | Missing acknowledged | Promotion (s) | Endpoint switch (s) | First new write (s) | Reconciled (s) |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [lost-different](lost-different/verdict.json) | async | different process and owner | `PASS` | 7 | 1 | 0.458 | 13.460 | 13.510 | 51.284 |
| [lost-same](lost-same/verdict.json) | async | same surviving process and owner ID | `PASS` | 7 | 1 | 0.447 | 13.458 | 13.509 | 51.271 |

In both cells the one missing acknowledged marker is M07, acknowledged to the client after the WAL cut. That is the expected loss of an asynchronous promotion and is not a defect found here. The retained WAL samples at the cut agree: in `lost-same` the primary flush position was `0/3168408` against standby receive, flush and replay of `0/3164178`. The marker and probe checks are valid in both cells, and both cells recorded cleanup with no residuals.

## Fence and effect results

| Cell | Reused lost epoch | Reused lost reference | Stale owner took effect | Stale worker took effect | Admitted applications / mutations / receipts |
| --- | --- | --- | --- | --- | --- |
| [lost-different](lost-different/bundle/fences.json) | yes | no | no | no | 1 / 1 / 1 |
| [lost-same](lost-same/bundle/fences.json) | yes | no | no | no | 1 / 1 / 1 |

`duplicate_effect_admission` is false in both cells: each logical effect has one admitted application, one physical mutation and one receipt on the retained sink. Claim tokens appear only as SHA-256 hashes.

### lost-same

- The lost takeover held owner `2b4a1a12...` at epoch 2 with nonce `a27da1da...`, and a claim on attempt 1. Its WAL was not on the standby, so the promoted timeline's baseline was the older, expired lease (owner `3d8840fd...`, epoch 1, revision 1, no claim).
- The same scheduler process (the retained process identity is identical before and after promotion) reacquired the lease. It received the same owner `2b4a1a12...` and the same epoch 2, with a different nonce `9d7926a1...`. The retained `fences.json` therefore shows `reused_lost_epoch` true and `reused_lost_reference` false. This is the exact case that was `UNSAFE` in `j10-m1-56fbc628`.
- The stale-owner write presented the lost reference. It was rejected with `LEASE_NOT_OWNED`, and the scoped revision (1) and rows stayed unchanged. The fresh owner then wrote with the new reference and advanced the revision from 1 to 2.
- After a replacement claim, the stale-worker result presented the lost worker claim. It was rejected with HTTP 409 `STALE_ATTEMPT`. The scoped revision stayed at 4, the result-recorded flag stayed false and the scope-row digest was unchanged across the rejection. The fresh worker result then returned 200, moved the revision from 4 to 5 and recorded the result.

### lost-different

- The lost takeover held owner `46a495ff...` at epoch 2 (nonce `9d3c3d82...`). A different scheduler process was admitted after promotion through the ordinary acquisition path and received owner `8c19e050...` at epoch 2 with nonce `b0732ede...`. The epoch value was reused and the full reference was not.
- The stale-owner write was rejected with `LEASE_NOT_OWNED` and the stale-worker result with HTTP 409 `STALE_ATTEMPT`. Scope rows and revisions (1 for the owner challenge, 4 for the worker challenge) were unchanged across both rejections. The fresh owner advanced the revision from 1 to 2 and the fresh worker from 4 to 5 with the result recorded.

In the original measurement the checker marked `stale_worker_took_effect` in `lost-same` because the scope-row digest differed across a rejected request, which is the over-attribution recorded in the original results. In this rerun the digest did not change across either rejected request. This record does not establish why the original digest changed. The checker's stale-worker rule changed with R512 (merged in `2c5e0e1`, `internal/j10promotion/fences.go`). For v2 evidence such as this rerun, a typed 409 rejection counts as a stale-worker effect only if the rejected claim's own attempt or result rows change. Scope churn that cannot be attributed to the claim is reported as ambiguous (replay returns an error instead of a verdict) and withholds closure. v1 bundles such as `j10-m1-56fbc628` keep their original rule, so they still replay as `UNSAFE`.

## Campaign status and D15

The campaign's `fencing` field is `D15_REVIEW`: both corrected drills rejected the saved references and tokens, admitted fresh progress, reconciled surviving and new work and showed no invariant break or duplicate effect. Whether that satisfies the D15 disposition is a review decision, so this record does not close D15 by itself. The bounded model of the same fencing logic, with its hosted TLC record, is in [`lease-fencing-model/47268283150`](../../lease-fencing-model/47268283150/results.md): the unfixed scheme has a reachable stale-owner counterexample in the same-owner case and the nonce scheme passes all reissue paths.

## What this establishes and what it does not

- Two cells, one run each, on one GitHub-hosted `ubuntu-24.04` runner, in the asynchronous arm only. No rate or confidence interval is claimed.
- One PostgreSQL 18.6 primary and one physical streaming standby in separate containers beside one kind node on the same runner. One isolated promotion per cell with one lost suffix (an acknowledged lease takeover and claim).
- Two owner cases (a same surviving owner ID and a different process), one cooperating effect sink key and one retained sink. The drill covers the lease-bearing owner write and the worker result path. It does not show that other lease-bearing paths, other partitions, repeated promotions, split brain, clock regressions or a writable old primary are safe.
- The nonce prevents a reference from the lost lifetime from being accepted. It does not stop the asynchronous arm from losing the acknowledged M07 write.
- The result establishes no site-loss, availability or high-availability guarantee, no capacity figure and no production guarantee. A SIGKILL of a PostgreSQL container on the same host is not a host, zone or network-partition failure.
- It does not show that a sink that does not cooperate with the effect key cannot see a duplicate effect.

## Replay and verification

Each cell's sealed bundle was replayed offline on the published copy with `go run -p 1 ./cmd/j10-promotion verify-drill --dir <absolute bundle directory> --index-sha256 <seal>`, with the seal taken from [campaign.json](campaign.json) (`lost-different` `7560a38171b3ef67b3d7c79ec953dbc2d5ed50b0fc1396e2fc92654f732ef6e9`, `lost-same` `ba2738f846a164580753b49daa1bb5efeaa986887dcde56546600d483655b472`). Both returned `PASS` (exit status 0) on the v2 evidence, equal to each retained `verdict.json` after JSON normalization. The original `j10-m1-56fbc628/lost-same` bundle, replayed with its own seal (`b3545cfe5fd74b0395a9e85f2b52383cf80f950569bcad4a79d03b95b8a78f31`) under the same current code, still returns `UNSAFE` (exit status 1) with all four fence flags true, equal to its retained verdict. The historical verdict is preserved.

The campaign's per-cell verdict, index, resource, broker, cleanup and marker-diagnostics digests each match the files in this directory. [manifest.json](manifest.json) binds the SHA-256 of every retained file together with the run IDs, artifact IDs and zip digests, and the upstream qualification artifact digests.

Retained files are the campaign summary, bootstrap, candidate and cleanup records, each cell's bundle, verdict, resources, broker, cleanup and marker diagnostics, and the qualification binding. The qualification cell bundles stay in the upstream artifact. The private controller directory, claim tokens, credentials, connection strings, raw PostgreSQL files and raw WAL are not published. Claim tokens appear only as SHA-256 hashes. The lease nonces in the sealed `fences.json` and `ack.jsonl` records belong to throwaway fixture databases that no longer exist and are retained because offline replay needs them.
