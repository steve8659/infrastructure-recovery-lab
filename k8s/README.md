# Kubernetes rollout recovery drill

This companion exercise runs two failed deployments against a two-replica catalog. One revision uses a readiness path the app cannot serve. The other exits at startup. The drill diagnoses each revision, rolls back to the known-good revision, and verifies the catalog through its Service.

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
| Broken probe | `ProgressDeadlineExceeded` for the revision using `/readiness-v2` | Two previous endpoints remain ready and the observer reads the expected inventory |
| Readiness rollback | Deployment returns to `/ready` | Two ready endpoints and identical inventory response |
| Startup crash | The unready revision reports `CrashLoopBackOff`, exit code 42, a previous startup error, and a Pod `BackOff` event | Two previous endpoints remain ready and the observer reads the expected inventory |
| Startup rollback | Deployment restores its previous startup command | Two ready endpoints and identical inventory response |

`maxUnavailable: 0` allows the healthy revision to remain available while the replacement Pod is unready. The drill waits for the controller to observe the failed readiness generation before accepting its condition. The crash diagnosis records Pod status, a `kubectl describe` excerpt, `kubectl logs --previous`, and events filtered to the crashed Pod's UID. Each rollback checks the diagnosed generation and specifies the last verified revision.

The healthy Deployment has a 90-second progress deadline. The bad readiness revision uses 25 seconds so the drill can observe the controller failure without waiting through the full healthy budget. The rollback restores the 90-second deadline, waits for the recovered generation and the ready Service endpoints, then reads the inventory. State reconciliation can take more than one observation. Each failed Service sample still counts as an observed failure.

`service_probes` records periodic inventory requests from the same observer Pod, starting before the first patch and ending after the second recovery. The worker targets one request per second. The report includes HTTP 404s, failures, payload checks, probe latency including `kubectl exec`, and the maximum gap between sample starts. `rollout_markers_seconds` locates each patch, diagnosis and recovery relative to those samples. A completed drill with a failed sample still writes the evidence JSON, sets `checks_passed` to `false`, and exits with an error. Successful samples show the Service delivered the expected inventory at the recorded times. An outage shorter than the sample gap can go unobserved. The drill uses synthetic inventory and one local kind node.

[Observed CI results](EVIDENCE.md).

[Kubernetes deployment documentation](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) · [Kubernetes Pod debugging](https://kubernetes.io/docs/tasks/debug/debug-application/debug-running-pod/) · [kind setup](https://kind.sigs.k8s.io/docs/user/quick-start/)
