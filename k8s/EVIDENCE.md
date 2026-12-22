# Live rollout evidence

This GitHub Actions run exercised the broken readiness path and startup crash in the same disposable kind cluster. It diagnosed `CrashLoopBackOff` with exit code `42`, verified the previous container logs and Pod events, then rolled back to the last healthy revision.

| Observer measurement | Observed value |
| --- | ---: |
| Service samples | 36 |
| Failed samples | 0 |
| Longest gap between sample starts | 1.0 s |
| Median probe time | 197.646 ms |
| Maximum probe time | 393.658 ms |

Probe times include `kubectl exec`. These results describe the sampled requests. An outage between sample starts could go unobserved. The full JSON was published as the `kubernetes-evidence` artifact. [Verified workflow run](https://github.com/steve8659/infrastructure-recovery-lab/actions/runs/50948194380)
