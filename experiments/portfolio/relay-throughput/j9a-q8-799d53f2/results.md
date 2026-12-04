# J9a campaign `j9a-q8-799d53f2` results record

**The registered three-pair gain claim is WITHHELD, and the J9a technical
campaign is closed.** The campaign stopped before any measurement. Its regular
qualification, run `47102485084`, was classified `runner-io-fault` (INVALID) at
`workflow-on`, 27.7 s into the workflow episode: two consecutive 15 s intervals
crossed both registered I/O floors. The observer qualification, pairs 1 to 3
and bridge 0 were never dispatched. The campaign publishes no on/off ratio, no
seeded service rate and no gain claim. The criteria are recorded in the
[protocol](../protocol.md).

The qualification is not a measured packet and stays outside the measured
packet list. This record reports it as the stop evidence and the charged job.
It was assembled by hand from the retained packet and the GitHub run records,
because `scripts/j9a_report.py` reports measured packets only, as for the
[q7 record](../j9a-q7-57baff07/results.md).

## Basis

| Item | Value |
| --- | --- |
| Campaign | `j9a-q8-799d53f2` |
| Reviewed head | `799d53f26fec45c369ae4af1b4e5b6d2d9248154` (`main`) |
| Stage | Regular qualification, job 0, run `47102485084`, attempt 1, dispatched with `--ref main` at 12:07:15Z on 2026-12-03 |
| Result | `INVALID` (`runner-io-fault`) at `workflow-on`, `unperformed: ["on"]`, `cleanup_verified: true` |
| Candidate runtime / worker | `sha256:18f0af94916c95b96e7debbddee4fad181ab52692c4fff241b77712c1b1ce028` / `sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20` |
| Candidate observer | `localhost:5001/j9a-observer@sha256:55691b13356d94f9874f43910b8e748167d0cfa717a630107752b129f6bf2385`; SQL SHA-256 `e952d1facfe662497d87d52cfd099b9851b4adb80714a19b3ad0fc5ed79bdb58` |
| Registered seeds | 1 `927451936`, 2 `137192330`, 3 `1978059957`; the qualification episode used seed `927451936` |
| Workflow episode | 21,002-offer A to C schedule (13,702 at 7.136100570066256 per s for 1,920 s and 7,300 at 24.33102566649034 per s for 300 s), origin 12:24:18Z |

| Artifact | Value |
| --- | --- |
| Artifact name | `j9a-qualification-47102485084-0` |
| Artifact ID | `15716608907` |
| Outer archive size | 57,455,747 bytes |
| GitHub artifact digest | `sha256:42c949c1d6bb2a690c5860913f40096c0dd60fc1bbbdb3e1b637c1bfc5f352af` |
| Inner packet `j9a.zip` size | 57,455,619 bytes, 302 members, 120,333,068 bytes uncompressed |
| Inner packet SHA-256 | `8b41e1b8926e86887d73a374d687ac9659a2ceac5e513176821462a599092111` |
| Retention | Expires 2027-03-03 |

The packet is retained outside the repository. As for q7, it is not committed.
The figures below were read from its members without executing anything in it.
The packet carries no `j9a.qualification.json` receipt, because the job did not
pass.

## The stop

`evidence/stop.json` and `evidence/status.json` record classification
`runner-io-fault`, stage `workflow-on`, detail `runner-io-fault: I/O some
avg10=22.48%, iowait=16.92%`. The sender had been running for 27.7 s of the
workflow episode (12:24:18Z origin, stop at 12:24:45.76Z). The sender journal
holds 21,002 scheduled intents and 192 outcomes, all `accepted`, and the
database held 198 workflows, all `SUCCEEDED`, when the harness stopped the
episode and the sender exited with status 1.

The registered rule is the R480 floor of 10.00% for both I/O PSI `some avg10`
and interval iowait, with the q6 confirmation on two consecutive crossings. It
was carried into q8 unchanged. Both intervals below are eligible and crossed
both floors.

| Confirming interval | Length | I/O PSI `some avg10` | Interval iowait | Floors |
| --- | ---: | ---: | ---: | --- |
| First (to monotonic 1056.10 s) | 15.000010 s | 11.92% | 11.87% | 10.00% / 10.00% |
| Second (to monotonic 1071.10 s) | 15.000025 s | 22.48% | 16.92% | 10.00% / 10.00% |

The earlier workflow readings were 3.18%, 3.59% and 4.07% PSI at monotonic
1011.10 s, 1026.10 s and 1041.10 s, with iowait of 3.45% and 1.96% at the
second and third. Iowait was recomputed from the retained CPU counters, and the
recomputation reproduces the 11.87% and 16.92% in `stop.json`.

Cleanup passed: no clusters, databases, owned containers or owned nodes
remained, and `cleanup_verified` is true. After the stop the harness recorded
two secondary errors, `Kafka offset snapshots do not bracket the drain
closeout` and `relay CPU samples do not cover the drain`. Both follow from
stopping mid-episode. The stop is the first error and the only cause of the
classification.

## Other retained observations (no verdict)

| Stream | Readings | Max I/O PSI `some avg10` | Max interval iowait |
| --- | ---: | ---: | ---: |
| Bootstrap runner screen (5 readings, 0 to 60 s) | 5 | 51.85% at the first reading, then 27.32% | 9.50% |
| Seeded arm 1, off (`seed-1`) | 25 | 8.53% | 4.69% |
| Seeded arm 2, on (`seed-2`) | 5 | 11.26% | 8.61% |
| Workflow episode (`attribution-samples.jsonl`) | 5 | 22.48% | 16.92% |

The bootstrap screen passed with complete coverage and no confirmed crossing:
its elevated PSI readings were never paired with iowait at or above 10%. Seeded
arm 2 reached 11.26% PSI with 8.61% iowait, again no joint crossing. The runner
therefore started under I/O pressure that decayed, and then crossed the floors
during the workflow episode.

The qualification's two seeded arms and its six control files are retained in
the packet. The qualification issued no verdict, so no seeded service rate, drain
time, delivered-load figure or independent-checker result from this job is
published. No workflow-episode drain or checker verdict exists. The cause of
the I/O pressure was not determined.

## Campaign disposition

| Item | State |
| --- | --- |
| Regular qualification 0 | INVALID at `workflow-on`, `runner-io-fault` (two confirming intervals) |
| Observer qualification 0 | UNPERFORMED |
| Pair 1 | UNPERFORMED |
| Pair 2 | UNPERFORMED |
| Pair 3 | UNPERFORMED |
| Bridge 0 | UNPERFORMED |
| **Registered three-pair gain claim** | **WITHHELD** |

## Closure

The q8 registration states that if q8 is incomplete or WITHHELD for any reason,
the J9a technical campaign closes and no further J9a campaign, amendment or
tuning job is registered (see the [Closure rule](../protocol.md#closure)). That
condition holds. No second q8, q9 or replacement job is run.

The owner decided on 2026-12-03 to drop J9c and close J9a, so J9c, which was to
go to the owner for a D039 decision under that rule, is not run. J9a's
individually valid pairs are reported only at their own scope, and no
campaign-level gain claim is made.

The seeded on/off ratios from earlier campaigns keep only their individual
scope. Each is one pair on one GitHub-hosted runner, one candidate runtime and
one seeded fixture, with the campaign it belongs to otherwise incomplete:

| Campaign | Pair | Seeded on/off ratio | Record |
| --- | --- | ---: | --- |
| `j9a-q3-60f049e2` | 2 | 8.20× | [results](../j9a-q3-60f049e2/results.md) |
| `j9a-q3-60f049e2` | 3 | 8.91× | [results](../j9a-q3-60f049e2/results.md) |
| `j9a-q4-7bf9b515` | 3 | 8.73× (8.732378711247543) | [results](../j9a-q4-7bf9b515/results.md) |
| `j9a-q6-824ad01f` | 1 | 8.759946× | See note below |
| `j9a-q6-824ad01f` | 3 | 8.713670× | See note below |

The q6 ratios come from the root `verdict.json` of the retained q6 packets as
read in the q6 diagnosis. This repository holds no q6 results record, and they
were not re-derived for this record.

What the evidence supports is narrow: in the pairs above that were individually
valid, the repaired relay reached 8.20× to 8.91× the seeded throughput of the
legacy mode. No complete valid campaign exists, because q3 lost sender validity
in one pair, q4 and q6 each had stopped or invalid pairs, q5 and q8 stopped in
qualification on a runner I/O fault and q7 stopped on a sender timing miss.
Therefore no campaign-level gain claim, no stable-rate claim and no soak claim
follows from J9a.

## Runner-minute budget

Charges use hosted job start and finish times in UTC, including setup and
closeout (`gh run view` job times for run `47102485084`, job `144239554471`).

| q8 job | Run | Hosted clock (UTC) | Charged |
| --- | --- | --- | ---: |
| Regular qualification 0 (this record) | `47102485084` | 12:07:20 to 12:26:02 | 18 min 42 s |
| **q8 total** | | | **18 min 42 s** |

| Budget item | Runner time |
| --- | ---: |
| Ledger after q7 | 1,260 min 28 s |
| q8 charged | 18 min 42 s |
| **Total charged** | **1,279 min 10 s** |

The q8 hard reservation was 1,050 minutes and the forecast was 945 minutes. The
unused remainder, 1,031 min 18 s of the reservation, is released, and the q8-only
cumulative ceiling of 2,311 runner minutes closes with q8. No further J9a
reservation is requested. Public GitHub-hosted runner minutes cost $0. The
`harness_elapsed_seconds` value of 1,112 in `status.json` is harness time and
is not the hosted job charge. The ledger basis is the carried-forward published
ledger, not an independently reconciled lifetime total over every J9a dispatch.

## Limits of this record

- It was assembled from the retained packet and GitHub run metadata, not from
  `scripts/j9a_report.py`. No `report.json` exists for q8.
- The packet is the only source for the I/O, stop and sender figures. It is
  retained outside the repository under the artifact above.
- The cause of the runner I/O pressure was not determined, and nothing here
  shows that a different runner or a rerun would pass or fail the I/O rule.
- The q6 ratios are carried from the q6 packets' verdict files as read in a
  prior diagnosis, not re-derived here.
