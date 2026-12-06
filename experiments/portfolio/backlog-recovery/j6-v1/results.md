# J6 backlog recovery

Campaign disposition **VALID**.


## Arm evidence

| Cell | Arm | Status | M1 (ns) | M2 (ns) | Unpublished task rows | Unread notices (definite to possible) | Backlog identities |
| --- | --- | --- | --- | --- | ---: | --- | ---: |
| qualification/qualification | kafka | PASS | [2937754000, 3109844000] | [19931599000, 20998988000] | 1 | 853–855 | 291 |
| qualification/qualification | pg | PASS | [2045669000, 2193139000] | [53881036000, 54998705000] | 852 | 0–0 | 291 |
| outage-1/outage | kafka | PASS | [1893028000, 2027327000] | [26876284000, 27997641000] | 0 | 840–840 | 288 |
| outage-1/outage | pg | PASS | [2861264000, 2947474000] | [55923857000, 56998731000] | 835 | 0–0 | 286 |
| outage-2/outage | kafka | PASS | [1966887000, 2085689000] | [23925989000, 24929716000] | 0 | 843–843 | 290 |
| outage-2/outage | pg | PASS | [2784663000, 2887329000] | [70902491000, 71996480000] | 846 | 0–0 | 289 |
| outage-3/outage | kafka | PASS | [2672473000, 2746374000] | [29983565000, 30645481000] | 0 | 840–842 | 290 |
| outage-3/outage | pg | PASS | [2663785000, 2874568000] | [59811263000, 60995136000] | 846 | 0–0 | 289 |
| controls/no-outage | kafka | PASS | — | — | 0 | 0–0 | 0 |
| controls/no-outage | pg | PASS | — | — | 0 | 0–0 | 0 |
| controls/kill-at-ack | kafka | PASS | — | — | 0 | 103–103 | 81 |
| controls/kill-at-ack | pg | PASS | — | — | 103 | 0–0 | 81 |

## Timing bounds, paired differences and residuals

    {
      "censored": [],
      "timing": {
        "m1_ns": {
          "class": "TIE_OR_NULL",
          "kafka": [
            1893028000,
            2746374000
          ],
          "paired_k_minus_p": [
            [
              -1054446000,
              -833937000
            ],
            [
              -920442000,
              -698974000
            ],
            [
              -202095000,
              82589000
            ]
          ],
          "pg": [
            2663785000,
            2947474000
          ]
        },
        "m2_ns": {
          "class": "KAFKA_FASTER",
          "kafka": [
            23925989000,
            30645481000
          ],
          "paired_k_minus_p": [
            [
              -30122447000,
              -27926216000
            ],
            [
              -48070491000,
              -45972775000
            ],
            [
              -31011571000,
              -29165782000
            ]
          ],
          "pg": [
            55923857000,
            71996480000
          ]
        }
      }
    }

The registered fixture specifies 2.00 pure workflows/s and a 150 s outage on single-node kind. Both paths use fixed consumer slots and acknowledge after a durable claim or durable duplicate disposition. Kafka remains the event transport in both arms. The comparison covers these two task paths with their registered relay coupling and static lane assignment.

---

## J6 closeout record (`j6-v1`)

The text above this heading is the verbatim output of `scripts/j6_results.py` at tooling head `d7e25745bb380c49016a2bd70a34b52b2545cef1`. Its SHA-256 and the command are in [manifest.json](manifest.json). Everything below was added at closeout and is derived from the committed per-cell records (see [Evidence](#evidence)). Nanosecond bounds in the verifier output are authoritative; seconds below are rounded to the nearest 0.01 s.

**Disposition: VALID.** All 12 arms in the verifier table (qualification, three outage cells and two control cells, two arms each) passed, no arm was censored, and the verifier reported no integrity finding. The M2 class is `KAFKA_FASTER`. The M1 class is `TIE_OR_NULL`.

### Configuration and acknowledgment boundary

On one GitHub-hosted runner with single-node kind, J6 compared the Kafka task path with the PostgreSQL-only task transport after a 150 s consumer outage at 2.00 pure workflows/s. Both used fixed slots, acknowledged after a durable claim or durable duplicate disposition, and kept Kafka healthy for events.

### Permitted public sentences

- **M2, reconciled drain (`KAFKA_FASTER`).** The Kafka task path reached reconciled drain in 23.93–30.65 s versus 55.92–72.00 s for the PostgreSQL-only task transport, across three paired repeats.
- **M1, first durable progress (`TIE_OR_NULL`).** There was no resolved difference in first durable progress in these three pairs. The ranges were 1.89–2.75 s for the Kafka task path and 2.66–2.95 s for the PostgreSQL-only task transport.

The classes follow the protocol's envelope rule. For M2 the upper end of the Kafka envelope (30.65 s) is below the lower end of the PostgreSQL envelope (55.92 s), and every paired difference has the same sign. For M1 the envelopes overlap (1.89–2.75 s and 2.66–2.95 s). In the first two M1 pairs the Kafka interval lies below the PostgreSQL interval and in the third it crosses zero. The registered class for M1 is therefore a tie, and no M1 difference is claimed. The rule is descriptive of the observed ranges.

### Timing by repeat (seconds, from the restart command)

Bounds are `[E_lo - R_hi, E_hi - R_lo]` on the database clock. `u` is the J2 bracket uncertainty.

| Repeat | Arm | M1 first durable progress | First accepted result receipt | M2 reconciled drain | R_cmd to R_ready (secondary) | u (ms) |
| --- | --- | --- | --- | --- | --- | ---: |
| 1 | Kafka | 1.89–2.03 | 1.90–3.01 | 26.88–28.00 | 3.43–3.56 | 28.13 |
| 1 | PostgreSQL | 2.86–2.95 | 1.92–3.02 | 55.92–57.00 | 2.23–2.30 | 16.74 |
| 2 | Kafka | 1.97–2.09 | 1.94–2.95 | 23.93–24.93 | 3.36–3.37 | 26.75 |
| 2 | PostgreSQL | 2.78–2.89 | 1.94–3.03 | 70.90–72.00 | 2.60–2.69 | 78.32 |
| 3 | Kafka | 2.67–2.75 | 2.00–3.03 | 29.98–30.65 | 3.86–3.88 | 21.06 |
| 3 | PostgreSQL | 2.66–2.87 | 1.83–3.03 | 59.81–61.00 | 3.23–3.41 | 9.74 |

Envelopes across the three repeats:

| Metric | Kafka task path | PostgreSQL-only task transport | Class |
| --- | --- | --- | --- |
| M1 | 1.89–2.75 s | 2.66–2.95 s | `TIE_OR_NULL` |
| M2 | 23.93–30.65 s | 55.92–72.00 s | `KAFKA_FASTER` |

### Paired differences (Kafka minus PostgreSQL, seconds)

Bounds are `[K_lo - P_hi, K_hi - P_lo]`.

| Repeat | M1 | M2 |
| --- | --- | --- |
| 1 | [-1.05, -0.83] | [-30.12, -27.93] |
| 2 | [-0.92, -0.70] | [-48.07, -45.97] |
| 3 | [-0.20, +0.08] | [-31.01, -29.17] |

### Witnessed dead interval and kill-command interval

Reported separately, as the protocol requires. The kill-command interval runs from the kill command to the restart command. The witnessed dead interval runs from the confirmed death of the consumers to the restart command. Both are bracketed on the database clock.

| Repeat | Arm | Kill command to restart command (s) | Confirmed death to restart command (s) |
| --- | --- | --- | --- |
| 1 | Kafka | 149.97–150.12 | 149.30–149.42 |
| 1 | PostgreSQL | 149.96–150.08 | 149.36–149.44 |
| 2 | Kafka | 150.02–150.05 | 149.46–149.47 |
| 2 | PostgreSQL | 149.96–150.09 | 149.35–149.44 |
| 3 | Kafka | 149.96–150.03 | 149.27–149.29 |
| 3 | PostgreSQL | 149.96–150.19 | 149.27–149.45 |

### Structural restart sentences

One sentence per reconciled cut, in the protocol's template. Counts are rows or notices, and the attempt counts are distinct attempt identities. A notice count can exceed the attempt count because an attempt can have several dispatch and redispatch notices.

- **Repeat 1.** At restart the Kafka task path showed 0 unpublished task outbox rows and 840 unread Kafka task notices, covering 288 distinct unclaimed attempts. The PostgreSQL-only task transport showed 835 unpublished task outbox rows and 0 unread notices, covering 286 distinct unclaimed attempts.
  Kafka offset bracket over 8 lanes: next offsets identical before and after the cut (sum 121), log ends sum 961 before and 961 after; crossing notices 0, overlap attempts 0, boundary-only attempts 0, stranded attempts 0; PostgreSQL arm crossings 0, overlap attempts 0, stranded attempts 0.
- **Repeat 2.** At restart the Kafka task path showed 0 unpublished task outbox rows and 843 unread Kafka task notices, covering 290 distinct unclaimed attempts. The PostgreSQL-only task transport showed 846 unpublished task outbox rows and 0 unread notices, covering 289 distinct unclaimed attempts.
  Kafka offset bracket over 8 lanes: next offsets identical before and after the cut (sum 121), log ends sum 964 before and 964 after; crossing notices 0, overlap attempts 0, boundary-only attempts 0, stranded attempts 0; PostgreSQL arm crossings 0, overlap attempts 0, stranded attempts 0.
- **Repeat 3.** At restart the Kafka task path showed 0 unpublished task outbox rows and 840-842 (definite to possible) unread Kafka task notices, covering 290 distinct unclaimed attempts. The PostgreSQL-only task transport showed 846 unpublished task outbox rows and 0 unread notices, covering 289 distinct unclaimed attempts.
  Kafka offset bracket over 8 lanes: next offsets identical before and after the cut (sum 121), log ends sum 961 before and 963 after; crossing notices 2, overlap attempts 0, boundary-only attempts 0, stranded attempts 0; PostgreSQL arm crossings 0, overlap attempts 0, stranded attempts 0.

These counts show where retention placed the backlog. The timing comparison covers the complete task paths, so it does not isolate retention's share of any timing difference. The full offset vectors per lane are in each Kafka arm's `derived-summary.json` under `restart_offsets`.

### Claims, duplicates and disposition ledger (secondary)

| Repeat | Arm | Accepted claims | `DUPLICATE_ALREADY_CLAIMED` | `attempt.redispatch` rows | Witness refusals | Arm status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 1 | Kafka | 420 | 659 | 659 | 0 | PASS |
| 1 | PostgreSQL | 420 | 721 | 721 | 0 | PASS |
| 2 | Kafka | 420 | 657 | 657 | 0 | PASS |
| 2 | PostgreSQL | 420 | 747 | 747 | 0 | PASS |
| 3 | Kafka | 420 | 694 | 694 | 0 | PASS |
| 3 | PostgreSQL | 420 | 729 | 729 | 0 | PASS |

Every outage arm shows 420 accepted claims, matching the 420 planned workflows, and no `STALE_SUPERSEDED` disposition. The checker and the J6 verifier found no duplicate or invalid accepted receipt, no loss of an accepted identity and no second accepted claim of one attempt.

### Controls

- **No-outage pair.** Both arms PASS/PASS with 0 backlog identities, 0 unpublished task rows and 0 unread notices at the cut.
- **Kill-at-acknowledgment pair.** Both arms PASS/PASS. The restart followed the kill command by 45.00–45.03 s in both arms (registered 45 s, no backlog floor). Each arm had 82 attempts with a retained obligation: the Kafka task path showed 103 unread notices and the PostgreSQL-only task transport 103 unpublished task rows. The verifier table above counts 81 unclaimed backlog identities; the extra attempt is consistent with the claimed-but-unacknowledged attempt the hook created. These controls are not timing observations.
- **Qualification (`j6-q13`).** Both arms passed. Its restart counts and timings appear in the verifier table above as qualification values. They are not measured claims and are excluded from the envelopes.

### Residuals, censoring and integrity

- **Censoring:** none. No arm reached the 600 s verification deadline. The `censored` list in the verifier output is empty.
- **Residuals:** none. The residual lists (active attempts, outbox, unconsumed, unread, workflows) are empty in all 12 arms.
- **Integrity findings:** none. **Invalid or unperformed cells:** none.

### Claim limits

- One GitHub-hosted runner with one kind node. PostgreSQL, Kafka, workers, witness and checker share its CPU, memory and disk. Only the same-runner paired comparison inside a job is a unit; runner speed varies between jobs.
- One outage length (150 s), one rate (2.00 pure workflows/s), one pure workload, four fixed consumer slots, eight lanes, and one Kafka broker with replication factor 1. Three paired repeats, with the arm order alternating (Kafka first, PostgreSQL first, Kafka first).
- The comparison covers the two task paths as built. The PostgreSQL-only task transport still runs Kafka for event-class rows, so it is not a PostgreSQL-only deployment. In that transport the relay waits for a durable claim or duplicate disposition before a successful handoff and publishes one row at a time. The Kafka path waits for each broker acknowledgment and can publish ahead of its consumers (D2 relay coupling).
- Both arms use the J6 claim-before-acknowledgment mode, not the production Kafka worker's acknowledgment order (D3). Static lane assignment removes group coordination and likely favours Kafka's time to first claim. Fixed slots forgo redistribution if slots return unevenly, with uncertain effect on drain (D6).
- The timing covers the complete task paths including pod startup and lane resumption. It does not isolate retention's share of any difference.
- Never claimed: Kafka durability or availability, broker failure, high availability, production recovery or capacity, exactly-once delivery or effects, any other outage length or rate, shipped-worker recovery, retention expiry, non-pure activities, external side effects, or a general statement that either transport is better.

### Evidence

- [manifest.json](manifest.json): tooling head, registration and checker-lock digests, run, artifact and packet identities, verifier command and disposition.
- [timing.json](timing.json): the verifier's timing and censoring result, regenerated from the five packets.
- Per-packet directories (`qualification/`, `outage-1/`, `outage-2/`, `outage-3/`, `controls/`) hold `campaign.json`, the packet `index.json` and a verified subset of small member files copied byte for byte, plus one derived `derived-summary.json` per arm. The selection rule and the digest check are in [manifest.json](manifest.json) and `tests/test_j6_evidence_v1.py`.
- [release-index.md](release-index.md): the public pre-release of the five full packets. It links the published pre-release [`j6-v1-evidence`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/j6-v1-evidence).
- The 5-packet verifier command: `python scripts/j6_results.py <qualification> <outage-1> <outage-2> <outage-3> <controls> --output results.md`.
