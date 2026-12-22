# Infrastructure Recovery Lab

The lab runs four incidents against a disposable service, chooses rollback or failover, and verifies recovery from a client’s point of view.
Recovery checks cover schema mismatch, an unreachable or stalled upstream, and incorrect data from a primary that still returns HTTP 200.

[![Infrastructure recovery checks](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/steve8659/infrastructure-recovery-lab/actions/workflows/ci.yml)

**Target roles** · Infrastructure Escalation Engineer · Cloud Support Engineer · Kubernetes Support Engineer

Reviewer feedback identified the timeout and availability evidence gaps.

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
| Primary returns an incorrect record revision | Liveness, readiness, and all four client reads return 200. Every read has the wrong revision in one of six records. | Promote the independent SQLite snapshot only after its exact data and readiness pass. Confirm all six records from each client. |

The report includes before, incident, and after probes, client failure counts, and measured timing. Run `python3 -m recovery_lab --scenario primary-data-corruption` to isolate the independent-standby case. [Sample probe evidence](sample-recovery.json) · [Incident postmortems](POSTMORTEM.md)

## Kubernetes rollout drill

Run `python3 k8s/rollout_drill.py` with Docker, kind v0.30.0, and kubectl v1.34.x. The drill rolls back three bad revisions in an isolated cluster. In the archived run, the first two revisions exercised rollout protection. The third passed Pod readiness and produced five HTTP 404 responses through the Service. Verified inventory recovery followed the first failed response by 8.998 seconds. [Kubernetes drill and prerequisites](k8s/README.md) · [Recorded workflow evidence](k8s/EVIDENCE.md)

## Design decisions

```mermaid
flowchart LR
    A["Client probes"] --> B["Loopback gateway"]
    B --> C["Selected replica"]
    C --> D["SQLite records"]
    E["Rollback or failover"] --> B
```

- Liveness says the process is reachable. Readiness checks whether the application can serve its data with the current configuration.
- The gateway accepts well-formed appended records and remembers every record it has verified. The runbook checks the candidate's readiness and verifies that those records still match before moving traffic.
- The upstream socket timeout is 0.5 seconds. The client has 2.0 seconds, which gives the gateway time to turn an upstream stall into a 504 the runbook can interpret.
- The local drill uses owned loopback listeners and temporary state. The Kubernetes drill scopes its operations to a new cluster and an isolated kubeconfig.

## Limitations

The standby uses its own read-only SQLite snapshot taken before fault injection. Record integrity is append-only in this exercise. The gateway remembers additional rows in memory after reading them. Writes it has yet to observe require a durable replication watermark or fresh snapshot before failover can be guaranteed safe. The upstream timeout is a socket-operation budget.

## What I’d do next

Measure recovery-point and recovery-time objectives with a write workload and independently restored snapshots.

## Interview walkthrough

Show that a healthy gateway can still return 503 for a bad release, 502 for an unreachable replica, or 504 for a stalled one. Explain why the shorter upstream timeout lets the runbook receive evidence and check the standby. Then show what each client read after traffic moved.
