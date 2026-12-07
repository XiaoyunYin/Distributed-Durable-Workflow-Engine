# Workflow alert runbooks

These alerts were exercised in the alerting drill fixture on single-node kind on one
GitHub-hosted runner, with admission disabled. Use the campaign and namespace
labels to scope every check. The outage fired the two workflow alerts. The
scrape-loss control fired only `ScrapeAbsent`.
[Drill timeline and controls](j3-r426-46122607713/results.md#registered-claim) ·
[Alert rules](../../../scripts/j3_rules.py).

| Alert | Meaning and likely causes | Checks and safe actions |
| --- | --- | --- |
| `OldestClaimable` | With fresh telemetry, claimable work has aged beyond the rule threshold. The drill reproduced this by stopping workers. Pending outbox publication or workers unable to claim can also leave work waiting. | Check Ready worker slots, claimable versus active attempts, and pending outbox rows. Confirm the recorded intervention and restore the registered worker deployment if it is still scaled down. Watch fresh claims and the oldest age until the clear condition holds. |
| `DeadlineBudgetBurn` | The fraction of eligible workflows missing the deadline exceeds the threshold in both windows. The drill reproduced this during the worker outage and it persisted during backlog drain. | Check eligible and missed-deadline counts in both windows and compare them with the worker, outbox and terminal progress series. After restoring the registered workers, follow durable terminal progress and wait for fresh window evidence. |
| `ScrapeAbsent` | The rules lack valid telemetry for the target. A severed scrape path was the drill control. A missing, stale or invalid SQL or demand sample also makes the rule input invalid. | Check the Prometheus target, exporter reachability, sample timestamps and the exporter SQL and demand cycle status. Restore the scrape path or repair the failing telemetry input. Require fresh samples before interpreting a domain alert or crediting a clear. |

Keep the notification and fault timestamps with the dashboard and durable
records. Use those records to confirm progress after restoration. Leave
queue entries and offsets intact during diagnosis.
[Dashboard](dashboard.json) ·
[Fault and receiver evidence](j3-r426-46122607713/results.md#primary-outage-recovery-and-deliveries) ·
[Scrape-loss evidence](j3-r426-46122607713/scrape-loss/timing-verdict.json).
