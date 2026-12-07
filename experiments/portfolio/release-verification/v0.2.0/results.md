# Release verification for v0.2.0

The public tag `v0.2.0` points to commit [`7e8bf49`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/commit/7e8bf49).
The release contains the stock Linux/amd64 runtime and worker images.
The release profile enables tenant authentication, bounded timeout replacement
and the repaired outbox relay.
[Release notes](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/v0.2.0) ·
[Release evidence](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).

| Image | Published reference |
| --- | --- |
| Runtime | `ghcr.io/xiaoyunyin/distributed-durable-workflow-engine-runtime@sha256:24e8c09254a1e5fcb538d9b7cc1e167de2b0dc8964ec21cafa83cfab9d7d0821` |
| Worker | `ghcr.io/xiaoyunyin/distributed-durable-workflow-engine-worker@sha256:572ecb847d1b8d062e482e32fe98b703c78a12b63b0b4bab3967ea2814f2635c` |

The release has 13 uploaded attachments. GitHub also lists its generated
source archives. [Release attachments](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/expanded_assets/v0.2.0).

| Purpose | Attachments |
| --- | --- |
| Compose quickstart | [`j8-release-linux-amd64.tar.gz`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/j8-release-linux-amd64.tar.gz) |
| Historical replay and checksum | [`j8-offline-replay-linux-amd64.tar.gz`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/j8-offline-replay-linux-amd64.tar.gz) · [`j8-offline-replay-linux-amd64.tar.gz.sha256`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/j8-offline-replay-linux-amd64.tar.gz.sha256) |
| Release and mutation evidence | [`release-evidence.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json) · [`mutation-index.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/mutation-index.json) |
| Runtime SBOMs, scan and signed bundle | [`runtime.spdx.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/runtime.spdx.json) · [`runtime.syft.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/runtime.syft.json) · [`runtime.grype.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/runtime.grype.json) · [`runtime.provenance.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/runtime.provenance.json) |
| Worker SBOMs, scan and signed bundle | [`worker.spdx.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/worker.spdx.json) · [`worker.syft.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/worker.syft.json) · [`worker.grype.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/worker.grype.json) · [`worker.provenance.json`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/worker.provenance.json) |

## Cold quickstarts and API contract

Each of the three cold quickstarts used its own GitHub-hosted Ubuntu 24.04
runner, an isolated Docker Compose stack and a Compose-only TokenReview
fixture. Each ran one pure workflow to independently checked terminal success.
Start-to-check includes migration, definition setup, execution and the terminal
check. Spread is the maximum minus the minimum across the same three runs.
[`release-evidence.json` (`cold`, `pull_ms`, `start_to_check_ms`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json) ·
[Release run](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47715277842) ·
[Quickstart instructions](../../../../deploy/j8/README.md#release-compose-quickstart-on-linuxamd64).

| Repeat | Pull (ms) | Start to check (ms) |
| --- | ---: | ---: |
| 1 | 12,305 | 13,668 |
| 2 | 4,924 | 15,391 |
| 3 | 11,386 | 13,955 |
| Spread | 7,381 | 1,723 |

The release's API-contract job passed on a GitHub-hosted Ubuntu 24.04 runner.
OpenAPI matched the shipped route inventory. The frozen HTTP client detected
three seeded breaks affecting the submission status code, workflow revision
field and unauthenticated request handling. It accepted the additive response
field. The release evidence records the client and specification hashes.
[API-contract job](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47715277842/job/146291292186) ·
[Contract controls](../../../../internal/j8contract/j8_contract_test.go#L221-L269) ·
[Release notes](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/v0.2.0) ·
[`release-evidence.json` (`http`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).

## Scan and approval

The released digests passed the reviewed Grype policy against the database
built at 2026-12-06 06:20:04 UTC. These totals count scan matches at that
database cut. [Release notes](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/v0.2.0) ·
[`release-evidence.json` (`scan_dispositions.DB` and `totals`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).

| Image | Severity totals | Fix-state totals |
| --- | --- | --- |
| Runtime | 0 matches | 0 matches |
| Worker | 201 matches (55 High, 77 Medium, 14 Low, 55 Negligible) | 23 fixed, 50 not fixed, 128 won't fix |

The owner accepted seven High exception groups for the worker image, all
expiring at 11:00 UTC on 2026-12-19. They cover GCC runtime libraries, terminal
libraries and ncurses, Perl base, SQLite, glibc, util-linux, and libacl.
The evidence records each group's exposure, control and follow-up.
[`release-evidence.json` (`scan_dispositions.accepted_exposures`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).

The build and scans were sealed before the release run. The owner grant bound
approval to the candidate commit, sealed build and detached scan review. The
release used those sealed bytes and checked the grant before the protected
publication stages. [Release protocol](../protocol.md#sealed-build-attestation) ·
[Grant implementation](../../../../internal/j8release/grant.go) ·
[Seal run](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47708643339) ·
[Release evaluation and publication](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47715277842).

## Offline replay

The hosted readback fetched the public replay archive and checksum and ran the
bundled Linux/amd64 checker with networking disabled. The historical F01
response-loss fixture returned `valid=true`. Its failing control removed
the durable submission and returned `valid=false` with two violations.
An outbox event referenced an unknown workflow and a submission boundary had
no durable submission.
[Readback run](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47729826340) ·
[`release-evidence.json` (`offline_replay`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json) ·
[Replay protocol](../protocol.md#offline-replay-and-public-repository-controls).

## Signed attestations

Both image subjects verified against the release workflow (`.github/workflows/j8.yml`) using
Sigstore-signed in-toto attestations with the custom predicate type
`https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/attestations/j8/sealed-build/v1`.
The predicate binds the producing seal run to the separate release run that
signed and promoted the images. Verification rejected the negative control
that substituted the worker digest for the runtime digest.
[Sealed-build attestation protocol](../protocol.md#sealed-build-attestation) ·
[`release-evidence.json` (`sealed_build`, `substituted_digest`)](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json) ·
[Readback run](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47729826340) ·
[Verification commands](../../../../README.md#verify-this-release).

## Post-publication readback

Publication succeeded in run [47715277842](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47715277842).
The built-in readback failed. Actions suppressed the expected asset manifest
job output because it matched secret masking, and the anonymous GitHub
metadata request returned HTTP 403, consistent with a rate limit.

[PR #198](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/pull/198), merged as
[`1d12a63`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/commit/1d12a63), moved the manifest to an artifact,
authenticated metadata reads and kept attachment downloads anonymous. The
new read-only mode ran only the public readback job in run
[47729826340](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47729826340). It verified the published
tag target, attachment hashes, mutation-index binding and image attestations,
and reproduced both offline verdicts.

## Does not show

- API-contract checks cover this release and seeded cases on its fixture.
  Cross-release compatibility remains untested. [Release protocol](../protocol.md).
- Scans describe the released digests at the recorded database cut.
  [Scan evidence](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).
- Quickstart timing covers one workflow per single-runner Compose job.
  [Cold quickstart evidence](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/v0.2.0/release-evidence.json).
