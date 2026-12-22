# Infrastructure Recovery Lab

The lab runs three incidents against a disposable service, chooses rollback or failover, and verifies recovery from a client’s point of view.
The gateway stays live while an upstream has an incompatible schema, refuses a connection, or accepts a request and hangs. Recovery requires a healthy route and all six seeded records.

[![Infrastructure recovery checks](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml)

**Target roles** · Infrastructure Escalation Engineer · Cloud Support Engineer · Kubernetes Support Engineer

**Development credit.** Codex built the lab and implemented these improvements at Steve’s request. Reviewer feedback identified the timeout and availability evidence gaps.

## Quickstart

Run from the repository root with Python 3.12.

```sh
python3 -m recovery_lab
```

Save machine-readable evidence with `python3 -m recovery_lab --json > recovery-evidence.json`. Run the behavior tests with `python3 -m unittest discover -s recovery_lab -t . -v`.

## Results

| Incident | User-visible evidence | Recovery check |
| --- | --- | --- |
| Configuration drift after rollout | Gateway liveness remained 200. Readiness and all four client reads returned 503. The new route expected schema version 2 while SQLite reported version 1. | Verify the previous release, roll back traffic, and check four independent reads against all six expected records. |
| Primary replica listener stopped | Gateway liveness remained 200. Readiness and all four client reads returned 502 due to an unreachable upstream. | Verify the standby before switching traffic, then confirm readiness and exact data through the gateway. |
| Primary replica accepts requests and hangs | Gateway liveness remains 200. Readiness and all four client reads return 504 after the upstream timeout. | Verify and promote the standby, then match all six records through the gateway for each client. |

The report includes before, incident, and after probes, client failure counts, and measured timing. Run `python3 -m recovery_lab --scenario hung-upstream` to isolate the timeout case. [Sample probe evidence](sample-recovery.json) · [Incident postmortems](POSTMORTEM.md)

## Kubernetes rollout drill

Run `python3 k8s/rollout_drill.py` with Docker, kind v0.30.0, and kubectl v1.34.x. The drill rolls back a broken readiness path and a startup crash in an isolated cluster. The crash evidence includes Pod status, `kubectl describe`, previous logs, and events. The observer samples the Service through both failures and recoveries, recording failures, latency, and its longest sampling gap. [Kubernetes drill and prerequisites](k8s/README.md)

## Design decisions

```mermaid
flowchart LR
    A["Client probes"] --> B["Loopback gateway"]
    B --> C["Selected replica"]
    C --> D["SQLite records"]
    E["Rollback or failover"] --> B
```

- Liveness says the process is reachable. Readiness checks whether the application can serve its data with the current configuration.
- The runbook validates the recovery target before moving traffic. The post-recovery invariant compares values and revisions across all seeded records.
- The upstream socket timeout is 0.5 seconds. The client has 2.0 seconds, which gives the gateway time to turn an upstream stall into a 504 the runbook can interpret.
- The local drill uses owned loopback listeners and temporary state. The Kubernetes drill scopes its operations to a new cluster and an isolated kubeconfig.

## Limitations

The local replicas share a read-only fixture database. This exercises routing, data validation, and remediation. It leaves replication lag, network partitions, and write recovery for a multi-node environment. The timeout is a socket-operation budget in the lab. A production gateway would also need an end-to-end deadline and cancellation policy.

## What I’d do next

Run the same checks against independently seeded replicas and add a stale-standby test that proves rollback refuses to promote old data.

## Interview walkthrough

Show that a healthy gateway can still return 503 for a bad release, 502 for an unreachable replica, or 504 for a stalled one. Explain why the shorter upstream timeout lets the runbook receive evidence and check the standby. Then show what each client read after traffic moved.
