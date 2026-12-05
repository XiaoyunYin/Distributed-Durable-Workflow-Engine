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

The `registration` workflow input is a JSON object with exactly the keys
`head` (the full reviewed commit), `campaign` (a reviewed J6 prefix), `review`
(the Claude reference), `build`, `pins` and `j9a_rates`. `pins` comes from
`python scripts/j6_plan.py pins` at that head. `build` is the registered image
build recipe with the SHA-256 of every committed build input (Git-blob bytes,
independent of line-ending conversion in the checkout), from
`python scripts/j6_plan.py build` at that head. The `j9a_rates`
array contains three reviewed repaired seeded records with `pair`, `valid`,
`completed`, `mode`, `distinct_published`, `active_duration_ns` and an
`evidence` reference. The harness compares the registered numerator and
denominator at full precision. Archive the source J9a evidence references with
the review.

A registration carries no application image reference. Each job builds the
`runtime` and `worker` targets of `deploy/j6/Dockerfile` for `linux/amd64` from
the checked-out reviewed head, with `REVISION` set to the full commit, pushes
them to a job-local registry and pins the resulting manifest digests for every
role in both arms. The job retains `image-build.json` (recipe, input hashes,
tree, digests and Docker version) and rejects a registration that names images.
The job builds from a context it stages from the same committed bytes it hashed,
and requires each pushed reference to be one `linux/amd64` image manifest, not an
index. The registry container is removed at teardown and nothing is published.
The `build-smoke` job in the workflow (pull requests and tooling mode, outside the
campaign) exercises that route on a hosted runner before any dispatch. After the
build it runs the shared `Cluster.setup()` that a hosted job runs (checker build,
kind node, Calico apply and `calico-node` rollout, node Ready, the digest pulls,
the PostgreSQL and Kafka image pulls and PostgreSQL readiness) and records every
step's time in `smoke.json`. Its work stops at 26 minutes, inside the 35-minute
job cap (the run is estimated at under 10 minutes and not yet measured), and it handles SIGINT and SIGTERM, so
teardown and `smoke.json` are written however it ends.

A command that fails, in the smoke or a hosted job, is reported with its full
argument list (secret values and credential-named `NAME=value` arguments
redacted), its return code and the last 2,000 bytes of stderr and stdout; a
timeout is reported the same way. That text is the job's stop reason, so it is
in the job log, `campaign.json` and `results.md` (bounded to 8,000 characters). A
failure in `setup()` after the node exists also keeps bounded diagnostics (pods,
nodes, the `calico-node` daemonset and pod descriptions and logs, recent events,
container and kubelet state, the PostgreSQL log), each probe under a 15-second
timeout and a 90-second total, in `setup-diagnostics.json` of the packet (and
`smoke.json`). The offline reader accepts that file only on a FAIL packet.

Before any build or offer the job writes `identity-precommit.json` and its
SHA-256. It holds the concrete campaign, workload and execution IDs, seeds and
the planned byte digests, all derived from the registered prefix, the run ID and
the reviewed head. The offline assembler recomputes them and rejects a mismatch.
The two seal files are written under `.partial` names and renamed together; a job
that stops before it finished sealing removes every seal member, so its packet
takes the failed-before-seal form.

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
