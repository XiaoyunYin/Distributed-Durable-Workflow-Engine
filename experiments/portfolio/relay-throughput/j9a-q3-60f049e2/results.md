# J9a campaign `j9a-q3-60f049e2` results record

This record reports the measurement run for the paired relay comparison under
[protocol.md](../protocol.md). **The registered three-pair gain claim is
withheld for this campaign.** Pair 1 is INVALID / UNPERFORMED, so the planned
three-pair claim is incomplete (protocol: "An invalid or unperformed pair leaves
the planned three-pair claim incomplete"). Do not read this record as a
three-pair result or as a campaign pass.

What the record does contain are two independently valid, completed pairs
(jobs 2 and 3), measured once each on separate GitHub-hosted runners, plus one
completed bridge job. Their scope is exactly that: two hosted-runner pairs, one
runner per pair, one candidate image, one fixture of 3,600 outbox rows. They are
not a campaign claim, not production or capacity throughput, and not evidence of
multi-host, HA or broker exactly-once behavior.

## Basis

| Item | Value |
| --- | --- |
| Campaign | `j9a-q3-60f049e2` |
| Reviewed head | `60f049e276bd2a3d0f226ac54055ae9ef68e9596` |
| Measurement run | `46598462265`, attempt 1 (first attempt, no repeats) |
| Candidate runtime / worker (pairs) | `sha256:3c21e9e3d7b3797329edc1f3374236cb516e896d409b295189bf4700c5a819cb` / `sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20` |
| Bridge runtime (J2 rebuilt profile) | `sha256:96d4965f839475190bffcf2c812f19c726b41347bcbb0433eed33970a6a1ef7c` |
| Registered pair seeds | job 1 `1753899534` (reserved for the bridge), job 2 `1777972877`, job 3 `1015116335` |
| Tool | `scripts/j9a_report.py`, output in [report.json](report.json) |

Packets (each one `j9a.zip`, retained outside the repository; hashes are the
full SHA-256 of the zip streamed by the tool):

| Job | Packet | Bytes | SHA-256 |
| --- | --- | ---: | --- |
| Pair 1 | `j9a-pair-46598462265-1` | 12,979,744 | `19a96b26f50aa0178fa1f8884fd6f5b10fe634729f59dd5c2077e08e6ec2c0bf` |
| Pair 2 | `j9a-pair-46598462265-2` | 324,875,741 | `536ad2d0744e1ffadacba031472454d455847d10a8908a0981039126b6144c42` |
| Pair 3 | `j9a-pair-46598462265-3` | 343,940,499 | `3e5d236c4246a85983224ba6bb5795fd2365a26953f8ff46fe2bb9da72a7579c` |
| Bridge 0 | `j9a-bridge-46598462265-0` | 171,623,017 | `3844c66ea700c018d674a86c44b98eca24a378d3bafca45c81feeee906f4558e` |

Command (the four packets were passed in one invocation, streamed and read one
member at a time, with no member above 64 MiB read):

```
python scripts/j9a_report.py --campaign j9a-q3-60f049e2 \
  --packet <pair-1>/j9a.zip --packet <pair-2>/j9a.zip \
  --packet <pair-3>/j9a.zip --packet <bridge-0>/j9a.zip \
  --out experiments/portfolio/relay-throughput/j9a-q3-60f049e2/report.json
```

## Seeded service rate (pairs 2 and 3 only)

The tool recomputed every arm from the packet's `seeded-N.json` (3,600-row
final outbox and broker witness), the sealed `manifest.json` and the
`activation-N.json` DB-clock marker, following protocol step 3: distinct seeded
IDs with `PUBLISHED` state and `published_at` in the closed interval from
activation to activation plus 600 s, joined to the broker witness by stable ID,
over active seconds equal to the last such `published_at` minus the DB-clock
activation marker. Distinct counts, active nanoseconds, residuals, broker copy
counts and the first-to-last span agreed **exactly** with the harness
`verdict.json`; every rate and ratio agreed within the 1e-9 relative tolerance.
No mismatch was found.

"Unrounded" is the full-precision value from the recomputation; "displayed" is
rounded to two decimals for reading only. The 3.00 floor is applied to the
unrounded value (the tool applies it with exact integer arithmetic).

| Pair | Order | Arm | Distinct published | Active seconds | Rate unrounded (rows/s) | Rate displayed | Poll wakeups |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | 1st | on | 3,600 of 3,600 | 43.827377 | 82.14043929665242 | 82.14 | 0 |
| 2 | 2nd | off | 3,600 of 3,600 | 359.255015 | 10.020736940860797 | 10.02 | 359 |
| 3 | 1st | off | 3,600 of 3,600 | 359.251311 | 10.020840257977515 | 10.02 | 359 |
| 3 | 2nd | on | 3,600 of 3,600 | 40.316817 | 89.29276336472694 | 89.29 | 0 |

Every arm completed its backlog with no residual, no duplicate broker copy
(3,600 broker copies for 3,600 distinct IDs) and no final active claims. The
`on` arms finished on their initial wakeup (zero poll wakeups); the `off` arms
needed 359 poll wakeups, which is consistent with the poll-limited legacy rate
of about 10 rows/s that the protocol cites.

First-to-last-publication sensitivity (rows/s, from the same evidence): pair 2
on 82.21497558112456, off 10.021342843572846; pair 3 off 10.02162245774996,
on 89.33859954598124.

| Pair | on/off rate ratio (unrounded) | Displayed | Per-pair floor 3.00 |
| --- | ---: | ---: | --- |
| 2 | 8.197045764340405 | 8.20 | met |
| 3 | 8.910706194886366 | 8.91 | met |

Min-max spread over the **two valid pairs**: 8.197 to 8.911 (spread 0.714).
This is not the registered three-pair spread. The harness verdict records
8.197045764340404 and 8.910706194886368; the one-ulp difference arises because
the harness divides durations and the tool divides rates, and is far inside the
tolerance. The harness `registered_pair_gain` is `true` for both pairs and the
recomputed floor test agrees.

What this does not establish: the tool did not re-run the Go replay of the
seeded release bracket, the same-batch publication-start order within the pair,
or the wakeup-source replay. Those remain the harness `replay` verdict values.

## Matched workflow drain and bridge

These values are taken from `verdict.json` `workflow_drain` and from the small
`workflow-N.json` members, which the tool cross-checked against each other. The
tool did **not** recompute the J2 sender, checker or drain from the large
`live-checker`, `recomputed-checker` and `snapshot` members (about 470 MB each,
deliberately not loaded). They are the harness's claims, structurally checked
(sender valid, checked, coverage and replay flags true, 21,002 admitted and
checked identities, drain bounds and a 30 s quiet window on passing drains).

| Job | Arm | Drain outcome | Drain seconds | Quiet seconds | Unpublished at end | J2 step verdict |
| --- | --- | --- | ---: | ---: | ---: | --- |
| Pair 2 | on (1st) | pass | 564.824 | 32.270 | 0 | `failed_gate` |
| Pair 2 | off (2nd) | drain_failure (600 s checked expiry) | 600.000 | 0 | 7,725 | `failed_gate` |
| Pair 3 | off (1st) | drain_failure (600 s checked expiry) | 600.000 | 0 | 14,808 | `failed_gate` |
| Pair 3 | on (2nd) | pass | 484.656 | 31.795 | 0 | `failed_gate` |
| Bridge 0 | off, J2 rebuilt profile | drain_failure (600 s checked expiry) | 600.000 | 0 | 13,054 | `failed_gate` |

In every row, all 21,002 admitted workflows had succeeded, no claim was active,
and the sender, checker, coverage and replay flags were true. A
`drain_failure` here is a **valid checked expiry** (the protocol says to keep
such expiries as results): the 600 s deadline, including 30 s of quiet, passed
while outbox rows were still unpublished. Both `on` arms drained inside the
cutoff and both `off` arms did not, but that is two observations per mode on
hosted runners and carries no more weight than that.

### What `step_verdict: "failed_gate"` means

The value is set in `scripts/j9a_workflow.py` from J2's overload step (the 300 s
step at C = 24.33102566649034/s that follows the A hold). The code reads the
step cohort gate computed by `bins_gate` in `scripts/j2_offline.py`:

- `bins_gate` returns `pass` only if all three checks hold over the pooled
  step bins: 4a completions are at least 95% of arrivals; 4b first-third versus
  last-third latency has not degraded beyond the allowed factor; 4c outstanding
  work and unpublished rows end near where they started. It returns
  `failed_gate` if any of the three is false while the inputs are complete and
  the sender valid.
- `j9a_workflow.py` accepts only `pass` or `failed_gate` for that gate (other
  statuses such as `sender_invalid`, `invalid_gate_inputs` and
  `unevaluable_gate` are rejected), and then reports `overload_unconfirmed`
  instead of the gate status when the sustained-growth test is false. So
  `failed_gate` means: the step gate was evaluated on valid, complete inputs,
  at least one of the three checks failed, and outstanding work grew across the
  last three bins.

What it implies: at the registered C step the system did not keep up in that
arm, and J2's overload was observed. The retained `cohorts.json` members are
consistent with that (in the step cohort of 7,300 offers, only 3,101 / 3,618 /
4,420 / 4,457 / 4,541 workflows had succeeded inside the window in the five
arms above, in table order); these counts are the whole-step cohort and not the
gate's binned arithmetic, so they are indicative only.

What it does not imply: it is **not a pass**, and it is not a statement about
the relay mode, because it appears identically in all five arms, `on` and `off`
and the bridge alike. It is not an integrity or sender failure (those are
rejected before this value is reached), and it is independent of the drain
outcome (both `on` arms show `failed_gate` and still passed their drain). The
tool did not recompute which of 4a, 4b or 4c failed. Per the protocol the J2
step verdict is reported alongside the other outcomes and is not part of the
3.00 seeded-rate criterion.

### Bridge

Bridge 0 is a single legacy `off` arm on the J2 rebuilt registered profile
(runtime digest above, `timings` off), using the first pair's seed
`1753899534`. It completed with a valid checked expiry: `drain_failure` at
600 s with 13,054 unpublished outbox rows, 21,002 of 21,002 workflows
succeeded, `failed_gate` step verdict. It is a valid bridge outcome. As the
protocol defines, it gives context for legacy workflow drain and sits outside
the same-runner gain criterion. It does not by itself rescue the withheld
claim.

## Pair 1: INVALID / UNPERFORMED

Pair 1 has no `verdict.json`. Its `status.json` reads `STOPPED` at stage
`workflow-off`, with `unperformed: ["off", "on"]` and cleanup verified; its
`stop.json` records `command-119-docker-timeout` (`TimeoutError`). The protocol
ledger records the same stop together with the hosted I/O stall and invalid
sender delivery evidence, and the R480 amendment records the runner crossing
statistics; those are taken from the ledger and not recomputed here. The
workflow-off episode did not produce a verdict, and neither the `on` seeded arm
nor any `on` workflow episode ran.

The packet retains a seeded `off` arm file and the pair 1 evidence, but with no
sealed verdict the tool reports no rates for it and nothing from it is counted.
Under the protocol's "no selective repeats" rule, pair 1's first attempt is
used up and it is not re-run in this campaign. A repeat requires a newly
registered campaign after a qualification repair under review.

## Campaign disposition

| Item | State |
| --- | --- |
| Pair 1 | INVALID / UNPERFORMED (`command-119-docker-timeout`) |
| Pair 2 | Valid, completed, ratio 8.197 (floor met) |
| Pair 3 | Valid, completed, ratio 8.911 (floor met) |
| Bridge 0 | Valid, completed, checked expiry |
| **Registered three-pair gain claim** | **WITHHELD** |

`report.json` records `gain_claim: "WITHHELD"` with the reason
`pair 1 is invalid: command-119-docker-timeout`. Two valid passing pairs are
reported only as two valid passing pairs.

## Limits of this tool-derived record

- The tool recomputes the seeded rates; it does not replay the release bracket,
  batch order or wakeup-source evidence, and it does not recompute the J2
  checker, sender or drain results.
- The campaign ID cannot be verified from pair 1's packet, which carries no
  campaign field. Its job number comes from the retained arm identity's runner
  string (`.../hosted/1`).
- A future campaign passes only with three valid passing pairs, the behavioral
  controls, independent checks and a valid bridge, per the protocol. This tool
  can mark a campaign `ELIGIBLE` but does not itself verify the controls or the
  qualification receipt.
- No runner-minute or storage figure here is new: the ledger rows in
  `protocol.md` carry the packet-clock times (pair 2 116 min 5 s, pair 3
  112 min 10 s, bridge 55 min 39 s).
