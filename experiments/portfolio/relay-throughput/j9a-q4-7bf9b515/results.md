# J9a campaign `j9a-q4-7bf9b515` results record

**The registered three-pair gain claim is WITHHELD.** Pair 3 was the only
valid completed pair. It met the 3.00× floor with an unrounded on/off ratio of
8.732378711247543. Pair 2 was invalid after a runner I/O crossing, and pair 1
and the bridge stopped in bootstrap. The valid observation represents one
GitHub-hosted runner, one candidate runtime and one 3,600-row seeded fixture.
The campaign criteria and comparison scope are recorded in the [protocol](../protocol.md).

## Basis

| Item | Value |
| --- | --- |
| Campaign | `j9a-q4-7bf9b515` |
| Reviewed head | `7bf9b51506757f1683b8be59cbfa371c146d2e90` |
| Qualification | Run `46662963702`, attempt 1, PASS. Receipt SHA-256 `47528759feb9b15dbfa370f1004c8be839840ae2ef661d9faec2edc93aa37d42`. |
| Measurement | Run `46676829309`, attempt 1 |
| Candidate runtime / worker | `sha256:32aa4fc8349d0d204f97ef7ab9bb6a665da58ca8a944f44411123b548168dc05` / `sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20` |
| Registered seeds | Pair 1 `348693735` (also reserved for the bridge), pair 2 `1527394454`, pair 3 `2109305409` |
| Tool | `scripts/j9a_report.py`, output in [report.json](report.json) |

The tool streams the SHA-256 of each retained `j9a.zip`. The GitHub artifact
IDs and digests identify the outer archives that originally wrapped those
packets. The packets are retained outside the repository.

| Job | Artifact name | Artifact ID | Inner packet bytes | Inner packet SHA-256 |
| --- | --- | ---: | ---: | --- |
| Pair 1 | `j9a-pair-46676829309-1` | `15503311818` | 3,217,819 | `b3490b26f974fb08e006ed7bdcda86362a024f7aff9c01e0290a09ce2548105b` |
| Pair 2 | `j9a-pair-46676829309-2` | `15504918438` | 10,486,620 | `3fd8d854cc28246367a479e7a2c7cf737bd49ece6feef476f59a455abb301634` |
| Pair 3 | `j9a-pair-46676829309-3` | `15517527464` | 343,389,325 | `d44e135782f79ef04db3e3d1a4018861fee5b457be19ccd66cd5230e20ea5a09` |
| Bridge 0 | `j9a-bridge-46676829309-0` | `15503416787` | 3,217,805 | `9f00204324719c3a4847dd8c487f353eef37419da56d4011c8a314b8d8579b72` |

| Artifact ID | GitHub artifact digest |
| --- | --- |
| `15503311818` | `sha256:87a0f7b1a392c0fa551e1a5009df1238ae8ca0b4a67f76d36ec8ff72d9284a16` |
| `15504918438` | `sha256:7557453df665b3ad5a1e588aaa44f9658ccd609a25df02134fd0f5a55446233f` |
| `15517527464` | `sha256:93c39e619b29f523471bf54b5a039cc377acb16683bda7b9e6fb8640fb0fcf3f` |
| `15503416787` | `sha256:47b4fa544e9805f1c7d6ce0f03b1f46cf691296297c85db0a8583113b6ba5a04` |

With `PACKETS` set to the directory containing the four artifact folders, run
from the repository root:

```sh
python -I scripts/j9a_report.py --campaign j9a-q4-7bf9b515 \
  --packet "$PACKETS/j9a-pair-46676829309-1/j9a.zip" \
  --packet "$PACKETS/j9a-pair-46676829309-2/j9a.zip" \
  --packet "$PACKETS/j9a-pair-46676829309-3/j9a.zip" \
  --packet "$PACKETS/j9a-bridge-46676829309-0/j9a.zip" \
  --out experiments/portfolio/relay-throughput/j9a-q4-7bf9b515/report.json
```

## Seeded service rate

For each arm of pair 3, the tool joined distinct seeded IDs in `PUBLISHED`
state to the broker witness and counted publications between the DB-clock
activation marker and the 600 s cutoff, inclusive. The denominator is the time
from activation to the last counted publication. The counts and integer
durations agreed exactly with the sealed verdict, and the rates and ratio
agreed within the tool's 1e-9 relative tolerance. The floor uses the unrounded
ratio. The observed ratio has a single value because there was one valid pair.

| Pair | Order | Arm | Distinct published | Active seconds | Rate unrounded (rows/s) | Rate displayed | Poll wakeups |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3 | 1st | off | 3,600 of 3,600 | 359.256592 | 10.020692953631315 | 10.02 | 359 |
| 3 | 2nd | on | 3,600 of 3,600 | 41.140748 | 87.50448582023836 | 87.50 | 0 |

Both arms recorded 3,600 broker copies, zero duplicates, zero residuals and
zero final active claims. The first-to-last-publication rates were
10.021496694998078 rows/s for `off` and 87.545729876775 rows/s for `on`.

## Matched workflow drain

The pair 3 rows come from the sealed verdict and are cross-checked against
the retained workflow rows. Both used the same seed and normalized slot digest.

| Pair | Arm | Admitted | Succeeded | Drain | Seconds | Quiet seconds | Unpublished | Active claims | J2 step verdict |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| 3 | off | 21,002 | 21,002 | Checked expiry | 600 | 0 | 14,980 | 0 | `failed_gate` |
| 3 | on | 21,002 | 21,002 | Pass | 464.510506976 | 31.945182296 | 0 | 0 | `failed_gate` |

`failed_gate` records the J2 overload-step evaluation. At least one step gate
failed and sustained growth was observed. Both arms returned this step verdict,
including the `on` arm with a passing drain. The report used the retained step
verdicts as recorded.

## Invalid and unperformed jobs

**Pair 1 and bridge 0.** Both `stop.json` files record `bash exited 1` during
bootstrap, with every arm unperformed. The packets contain no sealed verdict.
The tool identifies the jobs from the artifact names. The original packets
record `cleanup_verified: false` and carry no ownership proof or command
streams, so the failed subcommand and owned resource state remain unverified.
The bridge produced no workflow-drain outcome.

**Pair 2.** The active `on` workflow episode stopped on `runner-io-fault` at
21.08% I/O PSI `some avg10` and 16.35% interval iowait. Both exceeded the
registered 10.00% thresholds in the same sample. Kafka offset bracketing and
relay CPU coverage errors followed the stop. `status.json` records verified
cleanup and both pair arms as unperformed at the pair-verdict level. The
packet has partial `on` evidence, and the `off` seeded and workflow episodes
were unperformed.

The partial sender journal contains 21,002 intents and 2,759 outcomes, all
recorded as accepted. The stop-time database snapshot records 2,765 succeeded
workflows, zero unpublished rows and zero active claims. The sampler recorded
scheduler `WALWrite` and `WalSync` waits at the reading before the crossing
and a relay `WalSync` wait at the crossing. These extracts describe the
stopped episode. Delivery reconciliation, integrity and checked drain remain
unscored. The I/O rule measures runner-wide pressure and wait, so the cause of
the pressure remains unresolved.

## Campaign disposition

| Item | State |
| --- | --- |
| Pair 1 | UNPERFORMED, `bash exited 1` during bootstrap |
| Pair 2 | INVALID, `runner-io-fault` during `workflow-on` |
| Pair 3 | Valid, completed, 8.732379×, floor met |
| Bridge 0 | UNPERFORMED, `bash exited 1` during bootstrap |
| **Registered three-pair gain claim** | **WITHHELD** |

The four jobs used their first attempts. Any repeat requires a new reviewed
campaign and a qualification at its exact reviewed head.

## Runner-minute budget

Charges for q4 use hosted job start and finish times in UTC, including setup
and closeout. Charges for q1 and q3 use the published ledger durations.

| q4 job | Job ID | Hosted clock (UTC) | Charged |
| --- | --- | --- | ---: |
| Qualification 0 | Run `46662963702` | 14:03:54–15:11:47 | 67 min 53 s |
| Pair 1 | `142746939673` | 15:18:13–15:20:11 | 1 min 58 s |
| Pair 2 | `142746939699` | 15:20:14–15:34:45 | 14 min 31 s |
| Pair 3 | `142746938958` | 15:15:54–17:22:17 | 126 min 23 s |
| Bridge 0 | `142746939412` | 15:16:46–15:18:41 | 1 min 55 s |
| q4 measurement subtotal | | | 144 min 47 s |
| **q4 total** | | | **212 min 40 s** |

| Budget item | Runner time |
| --- | ---: |
| q1 charged | 6 min 46 s |
| q3 charged | 404 min 11 s |
| q4 charged | 212 min 40 s |
| **Total charged** | **623 min 37 s** |

One full q5 repair campaign is registered in
[protocol.md](../protocol.md#2026-12-01-q5-hosted-budget-amendment).
Its 820-minute forecast would bring cumulative usage to 1,443 min 37 s.
Its 900-minute hard reservation brings the cumulative reservation to
1,523 min 37 s, within the amended 1,524-minute cap for initial and repair
campaigns. Conditional tuning remains subject to separate review.

## Limits of this tool-derived record

- Campaign provenance for the three unsealed packets comes from the supplied
  measurement artifact record. The report flags those packets `campaign_verified: false`.
- The tool recomputes the seeded service rates and checks agreement with the
  sealed verdict. It uses the J2 sender, checker and drain verdict fields and
  leaves the release bracket, batch order, wakeup replay and qualification
  controls to the independent replay and review.
