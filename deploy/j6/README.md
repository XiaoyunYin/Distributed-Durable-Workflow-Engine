# J6 hosted harness

The J6 overlay is rendered with the existing runtime, worker, relay and witness
interfaces. It uses two single-replica consumer Deployments so slot pairs stay
fixed when Kubernetes replaces both pods. The job mounts one worker ledger
directory per slot pair and a shared one-shot marker directory. Each arm's
witness uses one dedicated read-only PostgreSQL connection, a broker observer
principal, a namespace-scoped Kubernetes token and an HTTPS CRI observation
endpoint. The harness verifies the witness container identity through closeout.

The tooling workflow uses synthetic image references and exercises both
overlays and the full dry-run matrix. Qualification and measurement require
the GitHub-hosted public runner, attempt 1, and a matching workflow, event,
checkout and reviewed commit on a J6 branch.

The `registration` workflow input is a JSON object with the full `head`,
a reviewed J6 `campaign` prefix, the Claude `review` reference, and `pins`
from `python scripts/j6_plan.py pins` at that head. The `j9a_rates` array
contains three reviewed repaired seeded records with `pair`, `valid`,
`completed`, `mode`, `distinct_published`, `active_duration_ns` and an
`evidence` reference. The harness compares the registered numerator and
denominator at full precision. The
`images` object supplies publicly pullable `runtime` and `worker`
`name@sha256:...` references to linux/amd64 platform manifests. Build the
two targets in `deploy/j6/Dockerfile` from that commit with `REVISION` set
to the full commit. The harness checks the image revision and observed
manifest digests. Archive the source J9a evidence references with the review.

After reviewing the first-attempt qualification artifact, the measurement
admission command reads `qualification.json` and its sibling `j6.zip`.

```text
python scripts/j6_plan.py measurement-admission --registration registration.json \
  --qualification qualification.json --qualification-sha <reviewed-sha256> \
  --qualification-run <first-attempt-run-id>
```

Pass the same receipt SHA-256 and run ID in the workflow's measurement
inputs. Each repeat gets its own campaign directory. The qualification
artifact and the four measurement artifacts can be assembled offline.

```text
python scripts/j6_results.py qualification/j6.zip outage-1/j6.zip outage-2/j6.zip \
  outage-3/j6.zip controls/j6.zip --output results.md
```

The assembler verifies packet membership, digests, qualification identity
and campaign identities. Supplying an incomplete packet set yields a
disposition with the missing jobs listed.
