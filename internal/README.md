# Internal Go packages

The [design document](../DESIGN.md) describes the transaction and process
boundaries. The runtime entry point lives in [`cmd/runtime`](../cmd/runtime/).

| Area | Packages |
| --- | --- |
| Workflow execution | [`api`](api/), [`engine`](engine/), [`state`](state/), [`partition`](partition/) |
| Delivery and recovery | [`transport`](transport/), [`effects`](effects/), [`reconciliation`](reconciliation/) |
| Incident workflow and worker identity | [`incident`](incident/), [`k6auth`](k6auth/) |
| Independent checks and instrumentation | [`invariants`](invariants/), [`reference`](reference/), [`faults`](faults/), [`telemetry`](telemetry/) |
| Study tooling | [`dur050`](dur050/), [`dur053`](dur053/), [`k4observe`](k4observe/), [`j6`](j6/), [`j6witness`](j6witness/), [`j7fences`](j7fences/), [`j7markers`](j7markers/), [`restoreledger`](restoreledger/), [`j9aharness`](j9aharness/), [`j10promotion`](j10promotion/) |
| Release tooling | [`j8contract`](j8contract/), [`j8release`](j8release/) |
| Effect-path study helpers | [`k6hook`](k6hook/), [`k6ingress`](k6ingress/), [`k6observation`](k6observation/), [`k6receipt`](k6receipt/) |
