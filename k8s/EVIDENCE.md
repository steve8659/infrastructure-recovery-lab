# Live rollout evidence

The repaired drill exercised the broken readiness path and startup crash in the same disposable kind cluster. It diagnosed `CrashLoopBackOff` with exit code `42`, verified the previous container logs and Pod events, then rolled back to the last healthy revision.

| Observer measurement | Observed value |
| --- | ---: |
| Service samples | 36 |
| Failed samples | 0 |
| Longest gap between sample starts | 1.0 s |
| Median probe time | 294.748 ms |
| Maximum probe time | 397.197 ms |

Probe times include `kubectl exec`. All 36 of 36 samples succeeded, roughly one per second. An outage between samples could go unobserved. The full report records the five checkpoints, crash evidence, and every observation. [Archived JSON](kubernetes-evidence.json) · [Source workflow run](https://github.com/steve8659/infrastructure-recovery-lab/actions/runs/50950553988)
