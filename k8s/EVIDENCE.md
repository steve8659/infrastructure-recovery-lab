# Live rollout evidence

GitHub Actions ran all three rollbacks in one disposable kind cluster. The startup fault produced `CrashLoopBackOff` with exit code `42`. The third revision passed readiness, then returned HTTP 404 for inventory through the Service after the faulty rollout completed. The observer verified HTTP 200 and the original inventory after rollback.

| Observer measurement | Protected rollouts | Missing inventory rollout |
| --- | ---: | ---: |
| Service samples | 38 | 15 |
| HTTP 404 responses | 0 | 5 |
| Longest gap between sample starts | 1.0 s | 1.0 s |
| First observed 404 to verified recovery | — | 8.998 s |

The observer sampled approximately once per second. Recovery timing starts at the first failed response and ends at the verified response after rollback. The report preserves every sample, the rollout checkpoints, and the startup diagnosis. [Archived JSON](kubernetes-evidence.json) · [Source workflow run](https://github.com/steve8659/infrastructure-recovery-lab/actions/runs/50959648341)
