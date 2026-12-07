# Experiment evidence

Start with the [results table](../README.md#results-at-a-glance) or the
[claim-to-evidence map](portfolio/recruiter/claim-evidence.md). Each result
record defines its workload, fault model, observed outcome and limits. Follow
its manifest or evidence index for run identities, inputs and replay steps.

| Study | Record |
| --- | --- |
| Release and offline replay | [v0.2.0 verification](portfolio/release-verification/v0.2.0/results.md) |
| Task transport and relay | [Backlog recovery](portfolio/backlog-recovery/j6-v1/results.md) · [Relay comparison](portfolio/relay-throughput/j9a-q4-7bf9b515/results.md) |
| Load and alerting | [Load envelope](portfolio/load-envelope/j2-load-envelope-v1/results.md) · [Deadline alerting](portfolio/observability/j3-r426-46122607713/results.md) · [Alert runbooks](portfolio/observability/alert-runbooks.md) |
| Kubernetes lifecycle faults | [Lifecycle results](portfolio/k8s-recovery/k4-v1/acceptance/results.md) · [Recovery clocks](portfolio/k8s-recovery/k4-recovery-clocks.md) |
| Database recovery and fencing | [Backup and WAL restore](portfolio/postgres-restore/results.md) · [Standby promotion](portfolio/postgres-promotion/j10-m1-56fbc628/results.md) · [Lost-takeover rerun](portfolio/postgres-promotion/j10-lt1-2c5e0e17/results.md) · [Lease model](portfolio/lease-fencing-model/47268283150/results.md) |
| API and retry policies | [Authentication](portfolio/public-api-auth/46307787503/results.md) · [Claimed-attempt timeout policy](portfolio/timeout-retry-policy/protocol.md) · [Recorded provider recovery](portfolio/recorded-llm-recovery/j4-46849750378-1/results.md) |
| Local and cloud faults | [Local recovery](portfolio/local-recovery/) · [Single-region cloud recovery](portfolio/cloud-recovery/) · [Fault matrix](m5/f01-f11-results.json) · [Lease and dispatch studies](m7/) · [HTTP-to-worker pilot](m8/dur042-pilot/) |
| Incident agent and retrieval | [Incident evidence](m6/README.md) · [Retrieval study](m8/dur055-applied-ai-upgrade/README.md) · [Held-out agent study](m8/dur056-solvable-agent-study/gate-b-results-run-001-20260929.md) |
