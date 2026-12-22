"""Exercise the recovery invariants against real loopback HTTP listeners."""

from contextlib import closing
from http.client import HTTPConnection
import sqlite3
import unittest

from .lab import LocalEndpoint, disposable_stack, expected_records, fetch, observe_phase, run_scenario, select_runbook


class RecoveryTests(unittest.TestCase):
    def assert_recovery(self, report, failure_status, reason, route):
        before = report["phases"]["before"]
        during = report["phases"]["during"]
        after = report["phases"]["after"]
        for phase in (before, during, after):
            self.assertEqual(phase["gateway_liveness"]["status"], 200)
            self.assertEqual(len(phase["read_probes"]), 4)
        self.assertEqual(during["readiness"]["status"], failure_status)
        self.assertEqual(during["readiness"]["payload"]["error"], reason)
        self.assertEqual(during["failed_client_probes"], 4)
        for probe in during["read_probes"]:
            self.assertEqual(probe["status"], failure_status)
            self.assertEqual(probe["payload"]["error"], reason)

        self.assertEqual(after["readiness"]["status"], 200)
        self.assertEqual(after["failed_client_probes"], 0)
        for probe in after["read_probes"]:
            self.assertEqual(probe["payload"]["records"], expected_records())
            self.assertEqual(probe["payload"]["backend"], route)
        self.assertEqual(report["mitigation"]["to"], route)
        self.assertEqual(report["verification"]["verified_records_per_client"], 6)
        self.assertTrue(report["verification"]["exact_record_match"])
        self.assertGreaterEqual(report["verification"]["detection_to_verified_recovery_ms"], 0)
        offsets = [step["elapsed_ms"] for step in report["timeline"]]
        self.assertEqual(offsets, sorted(offsets))

    def test_rollout_drift_returns_503_then_rolls_back_with_exact_data(self):
        self.assert_recovery(run_scenario("rollout-drift"), 503, "schema_mismatch", "primary")

    def test_stopped_upstream_returns_502_then_fails_over_with_exact_data(self):
        self.assert_recovery(run_scenario("replica-loss"), 502, "upstream_unreachable", "standby")

    def test_hung_upstream_returns_504_then_fails_over_with_exact_data(self):
        self.assert_recovery(run_scenario("hung-upstream"), 504, "upstream_timeout", "standby")

    def test_successful_http_with_corrupt_primary_data_recovers_from_independent_snapshot(self):
        report = run_scenario("primary-data-corruption")
        self.assertEqual(report["detected_cause"], "record_integrity_mismatch")
        during = report["phases"]["during"]
        self.assertEqual(during["readiness"]["status"], 200)
        self.assertEqual(during["failed_client_probes"], 4)
        for probe in during["read_probes"]:
            self.assertEqual(probe["status"], 200)
            self.assertEqual(len(probe["payload"]["records"]), len(expected_records()))
            self.assertNotEqual(probe["payload"]["records"], expected_records())
        for probe in report["phases"]["after"]["read_probes"]:
            self.assertEqual(probe["payload"], {"records": expected_records(), "backend": "standby"})
        self.assertEqual(report["mitigation"]["to"], "standby")

    def test_running_canary_is_not_ready_and_cannot_be_promoted(self):
        with disposable_stack() as stack:
            status, response = fetch(stack.gateway.backends["canary"].address, "/live")
            self.assertEqual(status, 200)
            self.assertEqual(response["backend"], "canary")
            with self.assertRaisesRegex(RuntimeError, "failed readiness or exact"):
                stack.gateway.mitigate("primary", "canary")
            self.assertEqual(stack.gateway.active, "primary")

    def test_valid_append_is_healthy_and_blocks_failover_to_stale_snapshot(self):
        with disposable_stack() as stack:
            with closing(sqlite3.connect(stack.primary_database)) as primary, primary:
                primary.execute("INSERT INTO events VALUES (7, 'new-order-completed', 24)")
            before = observe_phase(stack.address)
            self.assertEqual(before["failed_client_probes"], 0)
            for probe in before["read_probes"]:
                self.assertEqual(probe["payload"]["records"][-1]["id"], 7)
            with self.assertRaisesRegex(RuntimeError, "No automatic runbook"):
                select_runbook(before)

            stack.gateway.backends["primary"].close()
            fault = observe_phase(stack.address)
            plan = select_runbook(fault)
            with self.assertRaisesRegex(RuntimeError, "data verification of observed records"):
                stack.gateway.mitigate(plan.current, plan.target)
            self.assertEqual(stack.gateway.active, "primary")

    def test_same_record_count_with_changed_values_cannot_be_promoted(self):
        records = expected_records()
        records[0]["revision"] = 999
        mismatch = LocalEndpoint(lambda route: (200, {"records": records} if route == "/records" else {}))
        self.addCleanup(mismatch.close)
        with disposable_stack() as stack:
            stack.gateway.backends["wrong-data"] = mismatch
            with self.assertRaisesRegex(RuntimeError, "exact data"):
                stack.gateway.mitigate("primary", "wrong-data")
            self.assertEqual(stack.gateway.active, "primary")

    def test_stale_runbook_cannot_override_a_route_change(self):
        with disposable_stack() as stack:
            stack.gateway.switch("primary", "canary")
            with self.assertRaisesRegex(RuntimeError, "changed before mitigation"):
                stack.gateway.mitigate("primary", "standby")
            self.assertEqual(stack.gateway.active, "canary")

    def test_mixed_customer_and_readiness_symptoms_prevent_automatic_mitigation(self):
        with disposable_stack() as stack:
            stack.gateway.switch("primary", "canary")
            phase = observe_phase(stack.address)
            phase["read_probes"][0]["status"] = 200
            with self.assertRaisesRegex(RuntimeError, "mixed evidence"):
                select_runbook(phase)
            self.assertEqual(stack.gateway.active, "canary")

    def test_stack_context_closes_every_loopback_listener(self):
        with disposable_stack() as stack:
            addresses = [stack.address, *(proxy.address for proxy in stack.gateway.backends.values())]
            for address in addresses:
                self.assertEqual(address[0], "127.0.0.1")
                self.assertEqual(fetch(address, "/live")[0], 200)
        for address in addresses:
            with closing(HTTPConnection(*address, timeout=0.2)) as connection:
                with self.assertRaises(OSError):
                    connection.request("GET", "/live")
