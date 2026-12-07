# J8 release verification

J8 uses the stock Linux/amd64 runtime and worker Dockerfile targets. The
[J8 protocol](../../experiments/portfolio/release-verification/protocol.md)
defines the accepted tier, claims, scan policy and check boundaries.
The [worker Dockerfile](../local/Dockerfile.worker) pins the Python slim-trixie
index and installs the Debian OpenSSL security packages at
`3.5.10-1~deb13u1`. Verify the installed versions in the next worker seal's SBOM.

## Tooling and hosted qualification

Pull requests run the image builds, Syft SBOM and Grype scans, HTTP contract
and PostgreSQL controls, route inventory and offline replay. These jobs use
read-only repository permissions. For release qualification, follow the
[R504/R505 amendment](../../experiments/portfolio/release-verification/protocol.md#2026-12-02-amendment-r504r505).
The seal run builds both images, uploads the complete scan seal, and ends.
Claude reviews every raw match, records the review in `REVIEW.md`, and supplies
the detached record through `J8_SCAN_REVIEW` in the existing `j8-admission`
environment. The one owner release grant accepts the reviewed High exceptions
and authorizes the four outward writes. Dispatch release after both records
are available. It evaluates the original sealed artifacts. A scanner failure
is invalid.

The seal run summary gives the run ID, attempt, artifact ID and
`build.json` SHA-256. Download that exact `j8-seal-<attempt>` artifact.
Use the seal's `runtime.matches.json` and `worker.matches.json` to enumerate
occurrences. Sort each decision's `Members` by `Role`, then by zero-based
`Index`, retaining the `Hash` from each occurrence. The J8 helper's
`scan-members -in members.json` command computes `Count`, `Multiplicity`
and `MembershipSHA256` from that list. Duplicate rows retain distinct
indices. Their multiplicity key is `Role:Hash`.

Use `j8.scan-review.v1` and policy `j8.scan-policy.r504-r505.v1` for the
detached record. The [Go schema](../../internal/j8release/review.go) defines
the JSON field names, including the UTC `valid_from` and `expires_at` values.
Put the member-to-decision mapping in `Decisions` and
individual Unknown or disputed determinations in `Classifications`. Use
`advisory` with an advisory ID or `source` with a `Type:Source` key for a
High exception. Use `family` with a `Type:Source` key for triage. The
owner's acceptance goes in the release grant.

From the repository root, draft the review and a Markdown worklist using the
artifact ID from the seal run summary.

```sh
python scripts/j8_scan_review_draft.py /path/to/j8-seal-1 \
  --artifact-id "$ARTIFACT_ID" --out-dir /path/to/draft
```

The Go helper checks the local seal and membership against the raw Grype
reports, then reports the evaluator's first policy error. The worklist keeps
the individual classification placeholders, fixable High and Critical
blockers, proposed High exception groups and family triage groups visible
after that first error. The draft leaves the reviewer and review record empty.
Claude fills them after review and updates the draft dates and evidence.

Set `J8_SCAN_REVIEW` to the exact review JSON bytes for a record that fits
in a single environment secret. For a larger record, gzip those bytes,
base64-encode the compressed stream and split the encoding into at most
16 consecutive parts of no more than 48 KiB each. Store the parts without
line breaks in `J8_SCAN_REVIEW_01` through `J8_SCAN_REVIEW_16` as needed.
Set `J8_SCAN_REVIEW` to a manifest with `Encoding` set to `gzip+base64`,
`Chunks` set to the number of parts, and `SHA256` set to the hash of the
original uncompressed JSON bytes, up to 8 MiB. Use that same hash for the grant's
`ScanReviewSHA256`.

The release selects the registered J12 authentication and migration profile,
plus the J19 timeout policy and J9a repaired relay permitted for J8. Before
qualification, confirm the candidate contains these implementations and that
the exact-candidate DUR-046 CI, J12 hosted qualification, J19 evidence and the
private vulnerability reporting route meet the protocol. Check dependency
upkeep for pinned image references in
[the tools lock](../k8s/tools.lock.json), Kustomize descriptors and
[release Compose](compose.yaml) when reviewing Docker updates.

### Release-time owner checklist

1. Enable GitHub private vulnerability reporting for this repository. `SECURITY.md`
   directs reporters there.
2. Create `j8-admission`, `j8-ghcr`, `j8-provenance`, `j8-tag`,
   `j8-release-draft`, `j8-release-assets` and `j8-release-publish`.
   Restrict each environment to `main` and leave required reviewers unset.
   Claude's protected grant check supplies publication approval.
3. Make both GHCR packages public after their first push so the cold
   quickstarts can pull the granted digests anonymously.

Claude supplies the admission environment secret
`J8_REVIEW_RECEIPT` with the candidate and workflow SHAs (`candidate`,
`workflow`), `tier` (`Full v1`), main REVIEW entry (`review`), `j19_review`,
`ci_run` and `j12_run`, the `j12_evidence_sha256`, and true values for
`private_reporting_verified` and `dur046_reviewed`. The workflow checks the
record and looks up the registered hosted CI and J12 qualification runs.

### Exact-release mutation evidence

Supply a completed, successful first-attempt `ci.yml` run on the exact
protected `main` candidate as `ci_run`. Start the seal while all ten
mutation reports are still available (CI retains them for 14 days).
The seal's `build_scan` job reads the run, attempt-specific jobs and
artifact metadata with the job's Actions read token. It requires each
Linux/Bash and PowerShell shard's mutation and upload steps to succeed,
checks the original artifact ZIP SHA-256, and requires each report's
`git_commit` to match the candidate and `source_basis` to be
`working-tree overlay` as emitted by hosted CI. It reconciles case IDs,
kinds and counts against the committed candidate manifest and shard
selection. Each case's `source_sha256` must match the SHA-256 of its
committed source blob with line endings normalized to LF, as in the
mutation runner. An invalid, missing or expired report blocks the seal.

The seal contains the original ZIPs under `mutation-reports/` and
`mutation-index.json`. To review the index, compare its candidate, tag
and manifest hash, then use each shard's CI job and artifact links,
`seal_archive`, `archive_sha256`, `report_file` and `report_sha256` to
compare the captured bytes. Recount each shell's case IDs against the
candidate's `mutations/manifest.json`. Count behavioral detections and
configuration tripwires separately. The public index includes the case
IDs and kinds so the totals can be recounted after Actions retention.
Retain the captured ZIPs with the internal review evidence if raw report
verification is needed after the seal's three-day retention.

The three cold quickstarts pull public GHCR release digests. They therefore run
after the grant-backed registry stage and before the tag or release publication.
Request one owner grant for the exact repository, candidate SHA, workflow SHA,
version tag, the two GHCR image digests or `sealed-j8-linux-amd64-oci-v1`
derivation, the asset inventory, the original seal and detached review
hashes, and the exact accepted High exception group IDs and expiries.
Claude records that grant in `REVIEW.md`. If a grant predates the scan
review, use the existing one-revised-grant path.
The grant covers four writes: GHCR push, provenance attestation, annotated tag
push and release publication with assets. Public-repository attestations go
to Sigstore's immutable public transparency log. After owner approval, Claude
can use `gh` to set the same `J8_RELEASE_GRANT` secret in `j8-admission`,
`j8-ghcr`, `j8-provenance`, `j8-tag` and `j8-release-publish`. Use the
amended grant model in [grant.go](../../internal/j8release/grant.go) with
schema `j8.release-grant.v2`. `HighAcceptances` contains each accepted
`GroupID` and its exact `ExpiresAt`, or an empty array when there are none.
Each `Assets` row has `Name`, `Producer` and an optional known `SHA256`.
The inventory and producer names are defined by `RequiredAssets`.
Include exactly one `mutation-index.json` row with `Producer` set to
`build_scan` and the exact `SHA256` from the seal's `build.json` and job
summary. The release evaluator verifies this hash against the sealed bytes
and checks the candidate and tag. The tag and publication gates verify the
attachment against the grant. Anonymous readback verifies its hash and
binding on the public release.
The dispatch input `authorization_record` selects that grant's `ID`.
Without a matching protected grant the four outward-write jobs are ineligible.

Use the same reviewed, protected `main` SHA for both dispatches. First
seal the candidate.

```sh
gh workflow run j8.yml --ref main \
  -f mode=seal -f candidate_sha="$REVIEWED_SHA" -f tag="$REVIEWED_TAG"
```

After the seal run ends, record its run, attempt, artifact ID and manifest
hash in the detached review. After Claude installs the review and grant,
dispatch release before the seal expires and with time to publish at a
database age of at most 72 hours.

```sh
gh workflow run j8.yml --ref main \
  -f mode=release \
  -f candidate_sha="$REVIEWED_SHA" -f tag="$REVIEWED_TAG" \
  -f authorization_record="$GRANT_ID"
```

Use the workflow artifact verdicts for failed or invalid checks. The build
and release runs have distinct identities in the sealed-build attestation.
Release acceptance also requires the three cold runner results and public
readback. The release notes link the full table of accepted exposures and
deadlines in `release-evidence.json`.

### Repeat public readback for a published tag

Use the published tag's full commit SHA and the original J8 publication run
ID. Dispatch from protected `main`, which can be ahead of the candidate.

```sh
gh workflow run j8.yml --ref main \
  -f mode=readback \
  -f candidate_sha="$RELEASED_SHA" -f tag="$PUBLISHED_TAG" \
  -f release_run_id="$RELEASE_RUN_ID"
```

For `v0.2.0`, the original publication run is `47715277842`. The readback
job needs the retained release-stage and draft artifacts from the publishing
attempt (three-day retention). It authenticates to GitHub to read those
receipts and release metadata. All release attachments are downloaded
anonymously and checked against the original inventory. The job also checks
the tag target, the mutation index and the original run's signed provenance,
then runs both replay verdict cases with networking disabled. It uses a
read-only job token and requires no publication grant.

## Release Compose quickstart on Linux/amd64

Download `j8-release-linux-amd64.tar.gz` and `release-evidence.json` from the
reviewed release. Verify that the archive SHA-256 matches the filename entry
under `candidate.Files` in the evidence. The archive contains the release
Compose file, the selected image digests, the J8 migration inventory, and
the checked Linux helpers. Prerequisites are Bash, Docker Engine with Compose,
`sudo`, `jq`, `curl`, OpenSSL and ordinary GNU core utilities. The timing
harness owns an isolated Docker image store, project and volumes. Use a
dedicated Linux machine if its default Docker daemon is already active.

```sh
mkdir j8-release
tar -xzf j8-release-linux-amd64.tar.gz -C j8-release
bash j8-release/quickstart.sh qualify "$PWD/j8-check"
```

The quickstart applies migrations 1 through 23, the J12 requester migration
26, and the runtime lease-nonce migration 27 in ascending order. It verifies
the sorted `engine.schema_migrations` ledger before seeding the definition
and starting the runtime listeners.

The start-to-check clock includes generating local fixture JWT material,
migrating and seeding the definition, running the workflow and independently
checking the terminal state and result. The **Compose-only TokenReview
fixture** is a private TLS worker identity fixture. It is labelled in the
quickstart output. The real Kubernetes TokenReview proof is the separate J12
hosted qualification. The quickstart publishes only loopback fixture endpoints
and deletes its credentials and project volumes at teardown.

The public replay archive has a separate SHA-256 sidecar, pinned verifier and
commands in its `README`. Fetch both release assets before disconnecting,
verify the checksums, then run the registered positive and failing cases with
networking disabled.
