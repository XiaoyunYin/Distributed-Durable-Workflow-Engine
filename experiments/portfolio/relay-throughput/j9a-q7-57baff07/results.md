# J9a campaign `j9a-q7-57baff07` results record

**The registered three-pair gain claim is WITHHELD.** The campaign stopped
before any measurement. Its regular qualification, run `46931056997`, stopped at
`workflow-on` with `invalid J2 sender`: one of 21,002 scheduled offers was
refused before transport, 42.735331 ms behind its slot. The observer
qualification, pairs 1 to 3 and bridge 0 were never dispatched. The campaign
publishes no on/off ratio, no seeded service rate and no gain claim. The
criteria are recorded in the [protocol](../protocol.md).

The qualification is not a measured packet and stays outside the measured
packet list. This record reports it as the stop evidence and the charged job.
It was assembled by hand from the retained packet and the GitHub run records,
because `scripts/j9a_report.py` reports measured packets only.

## Basis

| Item | Value |
| --- | --- |
| Campaign | `j9a-q7-57baff07` |
| Reviewed head | `57baff07380f85585106d31ec5c4a5ccbd29431f` (`main`) |
| Stage | Regular qualification, job 0, run `46931056997`, attempt 1, dispatched 17:03:16Z on 2026-12-02 |
| Result | `STOPPED` at `workflow-on`, `unperformed: ["on"]`, `cleanup_verified: true` |
| Candidate runtime / worker | `sha256:ab13b41fdbcf3c4b30fc0c039783fea9b1180a35d9ef5282f88f9d4d3af62ab0` / `sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20` |
| Candidate observer | `localhost:5001/j9a-observer@sha256:60405615f24b0e8b0d878e895d73b72d037c515ba9d20196b34b1c8cbf2b3183`; SQL SHA-256 `e952d1facfe662497d87d52cfd099b9851b4adb80714a19b3ad0fc5ed79bdb58` |
| Workflow episode | Seed `578708519`, 21,002-offer A to C schedule (13,702 at the A rate and 7,300 at the C rate) |

| Artifact | Value |
| --- | --- |
| Artifact name | `j9a-qualification-46931056997-0` |
| Artifact ID | `15638955745` |
| Outer archive size | 277,734,921 bytes |
| GitHub artifact digest | `sha256:854f03878a7d04d2f2b422601f5c33ab445655a4a117661b90c38690c211185e` |
| Inner packet `j9a.zip` size | 277,734,793 bytes, 338 members, 2,375,245,697 bytes uncompressed |
| Inner packet SHA-256 | `a458581018a02a4eb5935a05bf6fd4cc959072f38afda0a0024c09b5a702e8f4` |
| Retention | Expires 2027-03-02 |

The packet is retained outside the repository. The figures below were read
from its members without extracting it (Python `zipfile`). The packet carries
no `j9a.qualification.json` receipt, because the job did not pass.

## The stop

`evidence/stop.json` records a `ValueError`, `invalid J2 sender`, raised in
`scripts/j9a_workflow.py` at the check that requires J2's `sender_valid` to be
true. J2's rule makes `sender_valid` false for any entry in the sender's
`timing_exceptions` (`scripts/j2_integrated_evidence.py`).

| Sender report field (`workflow-arm-1/sender-report.json`) | Value |
| --- | --- |
| Offered / sent / acknowledged / durably admitted | 21,002 / 21,001 / 21,001 / 21,001 |
| `closed` / `torn_suffix` | true / false |
| `outside_slot`, `remaining_intents`, `missing_acknowledged`, `unresolved` | all empty |
| `all_accepted_verdict` | `FAIL` (the one unsent offer) |
| `timing_exceptions` | One row |

The one exception is key `dur053-j9a-j9a-q7-57baff07-1-on-qualification-578708519-017542`
(sequence 17,542, batch 2079). It has outcome `unsent` and error
`missed-deadline`, with zero requests in flight, zero write callbacks and no
transport entry, write, acknowledgement or durable admission.

| Timing | Value |
| --- | --- |
| Dispatch intent behind its scheduled slot | 42.735331 ms |
| Dispatch intent past the slot cutoff | 1.635543 ms |
| Slot window (cutoff minus slot) | 41.099788 ms, one nominal interval at the registered C rate of 24.33102566649034 arrivals/s |

The sender checked the cutoff before acquiring capacity or entering transport
and refused the offer. The sender report records sequence 17,542 as the only
timing exception in the episode.

## Valid observations on the delivered population

These describe the 21,001 admitted identities. They do not repair the sender
verdict, which covers the 21,002 offered.

| Item | Value |
| --- | --- |
| Independent checker | `PASS`, 21,001 identities |
| Drain | `PASS`, 21,001 admitted and 21,001 succeeded in 465.403014332 s |
| Missing / pending / unpublished / claimed | 0 / 0 / 0 / 0 |
| Checked export | 430.085422406 s |
| Cleanup | `PASS`, no clusters, databases or owned containers or nodes remaining |

## Runner I/O pressure

The registered I/O rule is the R480 floor of 10.00% for both I/O PSI
`some avg10` and interval iowait, with the q6 confirmation on two consecutive
crossings. None of the retained streams crossed either floor in any sample.

| Stream | Readings | Max I/O PSI `some avg10` | Max interval iowait |
| --- | ---: | ---: | ---: |
| Bootstrap runner screen (5 readings, 0 to 60 s) | 5 | 20.16% at the first reading, 11.70% at 30 s | 4.69% |
| Seeded arm 1 (`seed-1`) | 25 | 0.02% | 0.02% |
| Seeded arm 2 (`seed-2`) | 4 | 0.00% | 0.12% |
| Workflow episode (`attribution-samples.jsonl`) | 183 | 0.97% | 0.80% |

The bootstrap screen passed with complete coverage and no confirmed crossing:
its elevated first readings were not paired with iowait at or above 10%. The
workflow stream had no joint crossing. No `runner-io-fault` was registered.
The cause of the 42.7 ms delay is **unresolved**. CPU PSI `some avg10` was
26.71% and 28.88% at the two readings that bracket the event (9.9 s before and 5.1 s after). The observer cgroup's cumulative CPU
throttling stayed at three periods across the refusal. The sender fsyncs
bracketing the miss took 0.27 to 1.49 ms and did not overlap it. A scheduler
delay or runtime pause is possible but not evidenced. The packet holds no
per-miss garbage-collector record.

## Campaign disposition

| Item | State |
| --- | --- |
| Regular qualification 0 | STOPPED at `workflow-on`, `invalid J2 sender` (one `missed-deadline` among 21,002 offers) |
| Observer qualification 0 | UNPERFORMED |
| Pair 1 | UNPERFORMED |
| Pair 2 | UNPERFORMED |
| Pair 3 | UNPERFORMED |
| Bridge 0 | UNPERFORMED |
| **Registered three-pair gain claim** | **WITHHELD** |

The qualification used its first attempt and is not repeated under this
campaign. A fresh campaign needs its own reviewed amendment and a qualification
at its exact reviewed head. One is registered in the
[q8 amendment](../protocol.md#2026-12-02-q8-amendment).

## Runner-minute budget

Charges use hosted job start and finish times in UTC, including setup and
closeout. Both runs belong to the q7 registration. The abandoned run was
dispatched at an earlier head, before `main` moved off it, so it could never
dispatch the observer or measurement stages. It was cancelled during its
qualification job and produced no verdict.

| q7 job | Run | Hosted clock (UTC) | Charged |
| --- | --- | --- | ---: |
| Regular qualification 0 (this record) | `46931056997`, job `143639484893` | 17:09:09 to 18:18:10 | 69 min 01 s |
| Abandoned qualification, head `30d30e9bdee216e51502d7f3a165374fc581591e`, campaign `j9a-q7-30d30e9b`, cancelled | `46925603293`, job `143619338815` | 16:26:54 to 17:01:52 | 34 min 58 s |
| **q7 total** | | | **103 min 59 s** |

| Budget item | Runner time |
| --- | ---: |
| Charged before q7 (q1, q3, q4, q5, q6) | 1,156 min 29 s |
| q7 charged | 103 min 59 s |
| **Total charged** | **1,260 min 28 s** |

The q7 hard reservation was 1,050 minutes. The unused remainder is released.
The `harness_elapsed_seconds` value of 3,691 in `status.json` is harness time
and is not the hosted job charge. One further campaign, q8, is registered in
the [q8 amendment](../protocol.md#2026-12-02-q8-amendment), which states the
resulting cumulative figures.

## Limits of this record

- It was assembled from the retained packet and GitHub run metadata, not from
  `scripts/j9a_report.py`. No `report.json` exists for q7.
- The packet is the only source for the sender, drain, I/O and checker figures.
  It is retained outside the repository under the artifact above.
- The cause of the delay was not determined. Nothing here shows that a
  different runner or rerun would pass or fail the sender gate.
