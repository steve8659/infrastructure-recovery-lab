# Postmortem · Rollout routed traffic to an incompatible application

## Impact

This controlled incident affected four synthetic client reads through the gateway. All four returned 503 during the fault. The gateway’s own liveness probe stayed 200. Six seeded records were present and readable through the compatible release.

## Timeline

| Stage | Observation or action |
| --- | --- |
| Baseline | Readiness and all four client probes returned 200 through the primary release. |
| Fault | The drill routed the gateway to a canary expecting schema version 2. |
| Diagnosis | Readiness and customer reads returned 503 with a schema mismatch. SQLite still reported version 1. |
| Mitigation | The runbook probed the known-good primary for readiness and exact records, then routed traffic back. |
| Verification | All four client probes received 200 and the exact six expected records and revisions. |

## Root cause

The canary’s application expectation and the database schema were incompatible. The fault deliberately moved traffic before proving the canary could read the database. Checking the gateway’s process health alone would have missed that failure.

## Prevention

Gate promotion on an application-level readiness check and a representative data read from the candidate. The local recovery runbook already validates both checks before moving traffic during rollback and failover. The companion Kubernetes drill exercises the same promotion protection with a readiness probe and a rolling update that preserves healthy replicas.
