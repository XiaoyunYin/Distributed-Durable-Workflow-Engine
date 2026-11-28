# J8 release verification

J8 uses the stock Linux/amd64 runtime and worker Dockerfile targets. The
[J8 protocol](../../experiments/portfolio/release-verification/protocol.md)
defines the accepted tier, claims, scan policy and check boundaries.

## Tooling and hosted qualification

Pull requests run the image builds, Syft SBOM and Grype scans, HTTP contract
and PostgreSQL controls, route inventory and offline replay. These jobs use
read-only repository permissions. Treat a blocked scan as evidence to
disposition. Add reviewed, digest-bound disposition rows to
[dispositions.json](dispositions.json) and review the exact candidate again
after a remediation or dependency change. A scanner failure is invalid.

Before qualification, merge the J12 implementation and J9a reader and
registry into the candidate. Confirm J19 and the green exact-candidate DUR-046
CI, accepted J12 hosted qualification, and the private vulnerability reporting
route. Check the dependency upkeep for pinned image references in
[the tools lock](../k8s/tools.lock.json), Kustomize descriptors and
[release Compose](compose.yaml) when reviewing Docker updates.

Configure the protected environments in the workflow to admit only the reviewed
default branch. Claude supplies the admission environment secret
`J8_REVIEW_RECEIPT` with the candidate and workflow SHAs (`candidate`,
`workflow`), `tier` (`Full v1`), main REVIEW entry (`review`), `j19_review`,
`ci_run` and `j12_run`, the `j12_evidence_sha256`, and true values for
`private_reporting_verified` and `dur046_reviewed`. The workflow checks the
record and looks up the registered hosted CI and J12 qualification runs.

The three cold quickstarts pull public GHCR release digests. They therefore run
after the grant-backed registry stage and before the tag or release publication.
Confirm the two GHCR package destinations can be read anonymously. The
qualification job verifies this with the granted digest references.
Request one owner grant for the exact repository, candidate SHA, workflow SHA,
version tag, the two GHCR image digests or `sealed-j8-linux-amd64-oci-v1`
derivation, and the asset inventory. Claude records that grant in `REVIEW.md`.
Provide the same `J8_RELEASE_GRANT` secret to `j8-admission`, `j8-ghcr`,
`j8-tag` and `j8-release-publish`. Use the grant model in
[grant.go](../../internal/j8release/grant.go), schema `j8.release-grant.v1`.
Each `Assets` row has `Name`, `Producer` and an optional known `SHA256`.
The inventory and producer names are defined by `RequiredAssets`.
The dispatch input `authorization_record` selects that grant's `ID`.
Without a matching protected grant the three outward-write jobs are ineligible.

Use a reviewed SHA that is the selected protected main tip. This is the
qualification command once the relevant records are in place.

```sh
gh workflow run j8.yml --ref main \
  -f candidate_sha="$REVIEWED_SHA" -f tag="$REVIEWED_TAG" \
  -f authorization_record="$GRANT_ID"
```

Omit `authorization_record` to run only the protected staging and CI checks.
Use the workflow artifact verdicts for failed or invalid checks. A successful
PR run is tooling evidence. Release acceptance also requires the three cold
runner results and public readback.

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
