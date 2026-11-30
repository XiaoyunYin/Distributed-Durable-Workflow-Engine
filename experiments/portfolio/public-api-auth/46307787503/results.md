# J12 public API authentication qualification — run 46307787503

The registered single-host fixture passed the J12 public API authentication and
namespace authorisation controls in the complete qualification reviewed in
Round 757. [J12 protocol](../protocol.md)

## Run and artifact

| Field | Recorded value |
| --- | --- |
| Run | [GitHub Actions run 46307787503](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46307787503), attempt 1 |
| Source | `main` at `caf962f5c65317797a98a883663d2041583a05c1` |
| Qualification job | 2026-11-29 20:41:54Z to 20:45:01Z on `ubuntu-24.04`. The artifact records the job's start-registration step at 20:41:57Z. [Job record](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/46307787503/job/141487029310) |
| Inputs | `mode=qualification`, `relay_switch=RUNTIME_RELAY_FULL_BATCH_LOOP`, `relay_value=1` |
| Effective switches | `RUNTIME_RELAY_FULL_BATCH_LOOP=1` and `RUNTIME_PUBLIC_API_AUTH=1` on all five runtime pods |
| Verdict, stage and cleanup | `pass`, `complete`, `cleanup: true` |
| Artifact | `j12-qualification-46307787503-1`, [qualification.json](qualification.json), 281,039 bytes |
| Artifact SHA-256 | `a3d60917a95c34fd806d853ac537a7a71a2d2501b32f8956d1d5ede3d0f8e051` |

## Image and migration inventory

| Component | Pinned image | Observed image ID |
| --- | --- | --- |
| kind node | `kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f` | `sha256:f3e3747ca921699cdd8bb42b538f7ac77fff7f829474e8ab4d2911ae3a51afac` |
| PostgreSQL | `postgres:18.6-bookworm@sha256:1c59e2c3c818eaa0f0628f695b36e7c9e362d6b219b36a54a32df645cbd7e1af` | `sha256:f372eda99ac2ea249c3dce566dcdf468397035371284d2cf2103b4bc52b3b39e` |
| Kafka | `apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837` | `sha256:47dccc76b32761bc57462b8753144cdbb73a16b123b1d13d3eedb92bb7952b11` |
| Runtime and probe pods | Built from the run revision | `sha256:2b24f7cfecec62025660460396cc1ca0841be8c38cab7f35313435e644daefe8` |

The 24 applied migration versions match the intended inventory. They include
base `000001` through `000023` and the J12-only requester migration `000026`.

## Control outcomes

All 389 controls passed. All 379 HTTP controls returned the expected status.
The other 10 controls have no HTTP status.

| Control family | Passing controls |
| --- | ---: |
| matrix | 336 |
| jwt | 12 |
| jwks | 8 |
| workflow | 8 |
| startup | 5 |
| wrong-namespace | 4 |
| foreign | 4 |
| offline | 3 |
| forged | 3 |
| fixtures | 2 |
| self | 2 |
| legacy | 1 |
| approval | 1 |

| Expected HTTP status | Matching controls |
| --- | ---: |
| 200 | 19 |
| 201 | 2 |
| 202 | 1 |
| 400 | 2 |
| 401 | 79 |
| 403 | 4 |
| 404 | 271 |
| 409 | 1 |

## SQL witness

The read-only PostgreSQL observer `j12_witness` recorded 11 distinct SQL
snapshots. All 760 references resolve, and the recomputed SHA-256 of each
snapshot's compact JSON matches its recorded digest. All 357 denial controls
had identical before and after snapshot digests.

Exactly 10 controls changed the observed SQL state. All were authorized
positives. They cover tenant submit, cancel-request and approval decision,
operator approval creation and both apply routes, and worker delivery, claim,
heartbeat and result. The final snapshot shows the self, legacy and
foreign intent fixtures still pending with zero grants, and effect table
counts are zero across the retained snapshots.

## Scope

The claim is limited to the registered single-host fixture with one kind node,
the registered fixture identities and routes, one Kafka partition per topic,
and the fixture-supplied leases and worker attempt. Multi-node trust
boundaries, production identity providers and performance are outside the
qualification. The legacy routes remain the K5/K6/J5 default.
