# Tier 3 · Infrastructure Escalation Engineering

**Infrastructure Recovery Lab** breaks a disposable service in two different ways, then runs the rollback or failover and verifies recovery from a client’s point of view.
The gateway remains live during both incidents. The drill identifies the failing layer, then requires readiness and all six seeded records to match before reporting recovery.

[![Infrastructure recovery checks](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml)

**Target roles** · Infrastructure Escalation Engineer · Cloud Support Engineer · Kubernetes Support Engineer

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

The report includes before, incident, and after probes, client failure counts, and measured timing. See the [sample probe evidence](sample-recovery.json) and [configuration drift postmortem](POSTMORTEM.md).

## Kubernetes rollout drill

Run `python3 k8s/rollout_drill.py` with Docker, kind v0.30.0, and kubectl v1.34.x. The drill creates an isolated, temporary cluster with a pinned workload image. It checks that an invalid readiness configuration blocks a rollout while the existing Service still answers. It rolls back, checks the replicas and Service, and removes the cluster. [Kubernetes drill and prerequisites](k8s/README.md).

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
- The local drill uses owned loopback listeners and temporary state. The Kubernetes drill scopes its operations to a new cluster and an isolated kubeconfig.

## Limitations

The local replicas share a read-only fixture database. This exercises routing, data validation, and remediation. It leaves replication lag, network partitions, and write recovery for a multi-node environment. Measured intervals describe a small local lab. Production recovery targets need separate measurement.

## What I’d do next

Run the same checks against independently seeded replicas and add a stale-standby test that proves rollback refuses to promote old data.

## Interview walkthrough

“I would show a gateway that says it’s alive while every client read is failing. A 503 with the wrong schema version leads me to roll back the release. A 502 from a stopped upstream leads me to the standby. In both cases, I check the target before rerouting traffic and verify the customer’s data before calling the incident resolved.”
