import json
import unittest
from unittest.mock import patch

from k8s import rollout_drill as drill


def deployment(generation: int, reason: str, replicas: int = 2) -> dict:
    return {
        "metadata": {"generation": generation, "annotations": {"deployment.kubernetes.io/revision": "3"}},
        "spec": {
            "replicas": 2,
            "template": {"spec": {"containers": [{"readinessProbe": {"httpGet": {"path": "/ready"}}}]}},
        },
        "status": {
            "observedGeneration": generation,
            "replicas": replicas,
            "updatedReplicas": replicas,
            "readyReplicas": replicas,
            "availableReplicas": replicas,
            "conditions": [{
                "type": "Progressing", "reason": reason,
                "status": "False" if reason == "ProgressDeadlineExceeded" else "True",
            }],
        },
    }


class RolloutDrillTests(unittest.TestCase):
    def test_recovery_waits_past_failed_revision_condition(self) -> None:
        stale = deployment(3, "ProgressDeadlineExceeded")
        healthy = deployment(4, "NewReplicaSetAvailable")
        stale["metadata"]["generation"] = 4
        with (
            patch.object(drill, "current_deployment", side_effect=[stale, healthy]) as current,
            patch.object(drill.time, "sleep"),
        ):
            drill.wait_for_healthy_rollout(lambda *_: "", healthy["spec"], "readiness_rolled_back")
        self.assertEqual(current.call_count, 2)

    def test_real_failure_has_a_bounded_recovery_window(self) -> None:
        failed = deployment(4, "ProgressDeadlineExceeded", replicas=1)
        with (
            patch.object(drill, "current_deployment", return_value=failed),
            patch.object(drill.time, "monotonic", side_effect=[0, 101]),
        ):
            with self.assertRaisesRegex(RuntimeError, "baseline:.*ProgressDeadlineExceeded"):
                drill.wait_for_healthy_rollout(lambda *_: "", failed["spec"], "baseline")

    def test_snapshot_waits_for_endpoint_slice_then_reads_the_service(self) -> None:
        calls: list[str] = []
        ready_counts = iter((1, 2))

        def kubectl(*args: str, **_: object) -> str:
            if args[:2] == ("get", drill.DEPLOYMENT):
                calls.append("deployment")
                return json.dumps(deployment(4, "NewReplicaSetAvailable"))
            if args[:2] == ("get", "endpointslice"):
                calls.append("endpoints")
                return json.dumps({"items": [{"endpoints": [
                    {"conditions": {"ready": True}} for _ in range(next(ready_counts))
                ]}]})
            if args[0] == "exec":
                calls.append("service")
                return json.dumps(drill.EXPECTED_INVENTORY)
            self.fail(f"Unexpected command: {args}")

        with patch.object(drill.time, "sleep"):
            check = drill.verify_snapshot(kubectl, "startup_rolled_back")
        self.assertEqual(check["ready_service_endpoints"], 2)
        self.assertEqual(calls, ["deployment", "endpoints", "deployment", "endpoints", "service"])

    def test_snapshot_does_not_retry_a_failed_service_read(self) -> None:
        attempts = 0

        def kubectl(*args: str, **_: object) -> str:
            nonlocal attempts
            if args[:2] == ("get", drill.DEPLOYMENT):
                return json.dumps(deployment(4, "NewReplicaSetAvailable"))
            if args[:2] == ("get", "endpointslice"):
                return json.dumps({"items": [{"endpoints": [
                    {"conditions": {"ready": True}}, {"conditions": {"ready": True}},
                ]}]})
            attempts += 1
            raise RuntimeError("observer could not connect")

        with self.assertRaisesRegex(RuntimeError, "readiness_rolled_back:.*observer could not connect"):
            drill.verify_snapshot(kubectl, "readiness_rolled_back")
        self.assertEqual(attempts, 1)

    def test_customer_recovery_requires_consecutive_verified_inventory_responses(self) -> None:
        def kubectl(*args: str, **_: object) -> str:
            if args[:2] == ("get", drill.DEPLOYMENT):
                return json.dumps(deployment(4, "NewReplicaSetAvailable"))
            if args[:2] == ("get", "endpointslice"):
                return json.dumps({"items": [{"endpoints": [
                    {"conditions": {"ready": True}}, {"conditions": {"ready": True}},
                ]}]})
            self.fail(f"Unexpected unmonitored service read: {args}")

        monitor = drill.ServiceMonitor(kubectl)
        monitor.samples.extend(
            drill.ServiceSample(index, 50, status, healthy, healthy)
            for index, (status, healthy) in enumerate([
                (200, True), (404, False), (200, True), (200, False), (200, True), (200, True), (200, True),
            ])
        )
        with patch.object(monitor, "elapsed", return_value=1.0):
            check = drill.verify_snapshot(kubectl, "inventory_restored", customer_monitor=monitor)
        self.assertEqual(check["verified_response_seconds"], 6.05)
        self.assertEqual(check["inventory"], drill.EXPECTED_INVENTORY)
        self.assertEqual(monitor.report()["http_404_count"], 1)
        self.assertEqual(monitor.report()["failure_count"], 2)

    def test_intermittent_success_cannot_pass_recovery_at_the_deadline(self) -> None:
        monitor = drill.ServiceMonitor(lambda *_: "")
        monitor.samples.extend([
            drill.ServiceSample(0.0, 20, 404, False, False),
            drill.ServiceSample(1.0, 20, 200, True, True),
            drill.ServiceSample(2.0, 20, 404, False, False),
            drill.ServiceSample(3.0, 20, 200, True, True),
        ])
        with self.assertRaisesRegex(RuntimeError, "did not record 3 matching Service samples"):
            monitor.wait_for_sample_after(0.0, status=200, consecutive=3, timeout=0.0)


if __name__ == "__main__":
    unittest.main()
