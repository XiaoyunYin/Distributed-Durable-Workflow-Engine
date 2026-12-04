# J17 lease-fencing model: hosted TLC record

The bounded TLA+ model of lease fencing across an asynchronous promotion was checked on GitHub-hosted Actions with all five registered configurations. Every configuration reproduced its registered outcome. The two negative configurations (`Current` and `Weakened`) produced the registered `NoStaleLeaseEffect` counterexample, and the three positive configurations (`CurrentControls`, `CurrentReplay` and `Fixed`) completed with no safety or progress violation. The `Fixed` model adds a per-lease-lifetime nonce to the lease reference, which is the change [R511](../../postgres-promotion/j10-lt1-2c5e0e17/results.md) made in the engine. [Protocol](../protocol.md) · [Manifest](manifest.json) · [run 47268283150](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47268283150/attempts/1)

## Hosted record

| Item | Value |
| --- | --- |
| Tested head | `be29b30efcaded967f042f18449695fec5cbb45e` (main), recorded in each configuration's `revision.txt` |
| Workflow | `J17 lease fencing model`, trigger `workflow_dispatch`, [run 47268283150](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47268283150/attempts/1), attempt 1, conclusion `success` |
| Runner | public GitHub-hosted `ubuntu-24.04`, CPU only, no Docker |
| Java | Temurin 21.0.13.1+2 (`java-version.txt` in each directory), heap limit 1 GiB, one TLC worker |
| Model checker | `tla2tools.jar` from the TLA+ [v1.7.4 release](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4), SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`, verified before use (`sha256.txt`). TLC reports `TLC2 Version 2.19 of 08 August 2024 (rev: 5a47802)` |
| Model | `LeaseFencing.tla`, SHA-256 `ca53e55cd1f24eee5cc4f6c02bd63db6f1e2be81fb151681de12f493aef0d4a6`, identical to `models/lease-fencing/LeaseFencing.tla` at the tested head |
| Other pins | `actions/setup-java` `c5195efecf7bdfc987ee8bae7a71cb8b11521c00`, `actions/checkout` `11bd71901bbe5b1630ceea73d27597364c9af683`, `actions/upload-artifact` `ea165f8d65b6e75b540449e92b4886f43607fa02` |
| Commands | `tla2sany.SANY LeaseFencing.tla`, then `tlc2.TLC -workers 1 -config <CONFIG>.cfg LeaseFencing.tla` |

Each directory holds the model, its configuration, `sany.log`, `tlc.log`, `tlc.exit`, `sha256.txt`, `java-version.txt` and `revision.txt`. [manifest.json](manifest.json) binds the SHA-256 of every retained file and the identity and digest of each of the five hosted artifacts.

## Verdicts

Every configuration ran to the registered outcome. The state counts are TLC's own, from each `tlc.log`. A negative run stops at the first violation, so its counts describe the partial search up to the counterexample, not the whole bounded space.

| Configuration | Reissue paths | TLC exit | Verdict | States generated | Distinct states | Depth |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| [Current](Current/tlc.log) | same | 12 | `NoStaleLeaseEffect` violated, counterexample ends at `StaleOwner` (state 10) | 21 | 16 | 10 |
| [CurrentControls](CurrentControls/tlc.log) | different, later | 0 | all safety and progress checks pass, search complete | 112 | 69 | 20 |
| [CurrentReplay](CurrentReplay/tlc.log) | same | 0 | continues past the registered owner violation and passes the measured-continuation check, search complete | 61 | 39 | 18 |
| [Fixed](Fixed/tlc.log) | same, different, later | 0 | all safety and progress checks pass, search complete | 153 | 93 | 20 |
| [Weakened](Weakened/tlc.log) | later | 12 | `NoStaleLeaseEffect` violated, counterexample ends at `StaleOwner` (state 12) | 34 | 22 | 12 |

`CurrentReplay` prints 78 total distinct states when it checks its two temporal branches, against 39 distinct states in the search itself.

What each outcome says:

- `Current` models the engine as measured in J10's `lost-same` cell. The surviving process reacquires after the lost takeover and receives the lost owner and epoch, so the lease reference carries nothing that distinguishes the lost lifetime. The stale-owner write advances the revision, which is the counterexample.
- `CurrentControls` shows that the different-owner and later-epoch reissues are not reachable violations in the unfixed scheme, so within the model the hole is the same-owner, same-epoch case only.
- `Weakened` removes only the numeric epoch equality from `Current` and is a negative control: a stale epoch 2 reference against a live epoch 3 lease takes effect. It shows the checker would detect a missing guard and that the epoch check does work.
- `Fixed` adds a per-lifetime nonce to the lease reference and its equality check. Under it all three reissue paths pass `NoStaleLeaseEffect`, `NoStaleWorkerEffect`, `NoDuplicateAdmission` and `FreshProgress`.

## Scope and limits

These are the limits stated in the [protocol](../protocol.md); they bound everything above.

- A scripted model of one partition, one probe workflow and one node, with one replayed baseline, one expired-lease takeover on timeline 1, one isolated promotion to timeline 2 and exactly one lost suffix. There is no writable old primary after promotion. Other replay prefixes, split brain, multiple partitions, repeated promotions and clock regressions are outside it.
- Three owner processes, one attempt number on each branch and two worker request holders. Reissue scenarios are `same`, `different` and `later`, where `later` is a synthetic epoch discriminator.
- The `Fixed` nonce is minted once per new lease lifetime from four distinct labels that abstract collision-free independent random draws. Possession, redelivery and delay are modelled. Guessing and tampering are not.
- One independent cooperating sink key with at most two deliveries after promotion in the hosted configurations. The model projects only the sink's admission decision. It says nothing about non-cooperating external systems.
- Progress assumes eventual scheduling of enabled steps, one stable promoted writer, valid inputs and eventual delivery. There is no time bound.
- The verdicts are exhaustive over this bounded model. They are not a proof about the engine, the PostgreSQL implementation or any larger system. The link to the engine is the measured behaviour in J10: the `lost-same` counterexample in [`j10-m1-56fbc628`](../../postgres-promotion/j10-m1-56fbc628/results.md) and the safe reissue in [`j10-lt1-2c5e0e17`](../../postgres-promotion/j10-lt1-2c5e0e17/results.md).
- One hosted run of each configuration. The protocol records that all five were also re-checked earlier under the same tool version (v1.7.4) with identical verdicts and state counts, but that earlier check is not part of this hosted record.

## Artifacts

| Configuration | Artifact | ID | Digest |
| --- | --- | ---: | --- |
| Current | `j17-Current-47268283150-1` | 15809952159 | `sha256:c5db1103d158edd9009f6c489993e8e79bbde90b8dd9860a03f4ad771781af98` |
| CurrentControls | `j17-CurrentControls-47268283150-1` | 15810072021 | `sha256:5d1601f1ba14050d8644e8b15bfb0b7adcd3a7a7fb1db3d91aef4cde9176ec80` |
| CurrentReplay | `j17-CurrentReplay-47268283150-1` | 15809178919 | `sha256:fd2142e8d833f8acad295836c627dab4fae2858582d5ef217878678204e6f0f9` |
| Fixed | `j17-Fixed-47268283150-1` | 15810195775 | `sha256:182816343c2b8be9cae054c8ca04e352a6f965c12fc2651021bac4f01e4bfc4b` |
| Weakened | `j17-Weakened-47268283150-1` | 15809363673 | `sha256:6537ba240cc0336018f1ae6ca702b26be4f71def9055ba3544a98b91d7747ede` |

Digests are the values GitHub reports for each artifact zip. The files in each directory are the extracted contents.
