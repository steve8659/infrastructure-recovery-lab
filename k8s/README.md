# Kubernetes rollout recovery drill

This companion exercise demonstrates how a Kubernetes rollout can stall while earlier replicas continue serving customer requests. The isolated drill creates a two-replica catalog, installs a readiness path the app does not serve, waits for the deployment controller to report failed progress, rolls back, and verifies the original response through the Service from a separate observer Pod.

## Run it

Run from the repository root with Python 3.10+, Docker on a local Unix socket, kind v0.30.0, and kubectl v1.34.x. The first run pulls the pinned node and workload images.

```sh
python3 k8s/rollout_drill.py > k8s-evidence.json
```

The script gives each run a unique cluster name and disposable kubeconfig. It sends kubectl commands only to that cluster, and the cluster is removed at exit. The workload uses a ClusterIP Service and the observer has no ServiceAccount token.

## Read the evidence

| Checkpoint | Controller observation | Customer-facing check |
|---|---|---|
| Baseline | Rollout complete on `/ready` | Two ready Service endpoints and the expected inventory payload |
| Broken probe | `ProgressDeadlineExceeded` for the revision using `/readiness-v2` | Two previous endpoints remain ready and inventory reads succeed |
| Rollback | `rollout undo` restores `/ready` and rollout status passes | Two ready endpoints and identical inventory response |

`maxUnavailable: 0` preserves the healthy revision while the replacement pod is unready. Polling requires the controller to observe the new generation before accepting a condition. The runbook requires both rollout recovery and a successful data read before marking the incident resolved.

The three HTTP probes are bounded observations. This exercise uses a fixed inventory fixture and a single local node. For a production release, require an application contract probe in staging and continuously sample user-facing success metrics while the new revision comes up.

[Kubernetes rolling deployment documentation](https://kubernetes.io/docs/tasks/run-application/update-deployment-rolling/) · [kind image and cluster setup](https://kind.sigs.k8s.io/docs/user/quick-start/)
