"""Diagnose failed rollouts and verify recovery in a disposable kind cluster."""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import median
from threading import Condition, Event, Thread
from typing import Any

NODE_IMAGE = (
    "kindest/node:v1.34.0@sha256:"
    "7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a"
)
WORKLOAD = Path(__file__).with_name("workload.yml")
EXPECTED_INVENTORY = {"item": "motor-assembly", "available": 7}
READINESS_PATH = "/spec/template/spec/containers/0/readinessProbe/httpGet/path"
PROGRESS_DEADLINE_PATH = "/spec/progressDeadlineSeconds"
FAULT_PROGRESS_DEADLINE_SECONDS = 25
STARTUP_PATH = "/spec/template/spec/containers/0/args"
CRASH_LABEL = "drill-fault=startup-exit"
CRASH_MESSAGE = "catalog startup: inventory configuration missing"
CRASH_EXIT_CODE = 42
NAMESPACE = "rollout-drill"
DEPLOYMENT = "deployment/catalog"
SERVICE_URL = "http://catalog:8080/inventory"
PROBE_INTERVAL_SECONDS = 1.0
CUSTOMER_RECOVERY_PROBES = 3
CUSTOMER_RECOVERY_TIMEOUT_SECONDS = 20
PROBE_SEPARATOR = "\n---probe-result---\n"
HTTP_STATUS = re.compile(r"\bHTTP/\d+(?:\.\d+)?\s+(\d{3})\b")

# Keep wget's status diagnostics separate from the JSON body without a
# writable filesystem in the unprivileged observer Pod.
SERVICE_PROBE = """
exec 3>&1
body=$(wget -S -O - -T 4 "$1" 2>&3)
result=$?
printf '\\n---probe-result---\\n%s\\n%s\\n' "$result" "$body"
"""


def run(*args: str, timeout: int = 35, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"{' '.join(args[:3])} failed ({result.returncode}): {detail}")
    return result.stdout


def ensure_local_docker() -> None:
    missing = [tool for tool in ("docker", "kind", "kubectl") if not shutil.which(tool)]
    if missing:
        raise RuntimeError(f"Install the local prerequisites: {', '.join(missing)}")
    # Docker contexts and DOCKER_HOST can point at remote daemons.
    selected = run("docker", "context", "show").strip()
    host = run("docker", "context", "inspect", selected, "--format", "{{.Endpoints.docker.Host}}").strip()
    override = os.environ.get("DOCKER_HOST")
    if not host.startswith("unix:///") or (override and not override.startswith("unix:///")):
        raise RuntimeError("This drill requires a local Docker Unix socket")
    run("docker", "info", "--format", "{{.ServerVersion}}")


@dataclass(frozen=True)
class ServiceSample:
    started_seconds: float
    latency_ms: float
    http_status: int | None
    inventory_matches: bool
    succeeded: bool


def sample_service(kubectl: Callable[..., str], origin: float) -> ServiceSample:
    start = time.monotonic()
    status = None
    matches = False
    succeeded = False
    try:
        output = kubectl(
            "exec", "observer", "--", "sh", "-c", SERVICE_PROBE, "probe", SERVICE_URL, timeout=8,
        )
        headers, separator, result = output.partition(PROBE_SEPARATOR)
        codes = HTTP_STATUS.findall(headers)
        status = int(codes[-1]) if codes else None
        exit_code, _, payload = result.partition("\n")
        if separator and exit_code == "0":
            matches = json.loads(payload) == EXPECTED_INVENTORY
            succeeded = status == 200 and matches
    except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError):
        # Record failed execs, absent responses, and malformed bodies as samples.
        pass
    return ServiceSample(start - origin, (time.monotonic() - start) * 1000, status, matches, succeeded)


class ServiceMonitor:
    def __init__(self, kubectl: Callable[..., str]) -> None:
        self.kubectl = kubectl
        self.origin = time.monotonic()
        self.samples: list[ServiceSample] = []
        self.condition = Condition()
        self.stop = Event()
        self.worker = Thread(target=self._probe, name="service-monitor")

    def __enter__(self) -> "ServiceMonitor":
        self.worker.start()
        return self

    def __exit__(self, *error: object) -> None:
        self.stop.set()
        self.worker.join()

    def elapsed(self) -> float:
        return time.monotonic() - self.origin

    def _probe(self) -> None:
        while not self.stop.is_set():
            sample = sample_service(self.kubectl, self.origin)
            with self.condition:
                self.samples.append(sample)
                self.condition.notify_all()
            self.stop.wait(max(0.0, sample.started_seconds + PROBE_INTERVAL_SECONDS - self.elapsed()))

    def wait_for_sample_after(
        self, elapsed: float, *, status: int | None = None, consecutive: int = 1, timeout: float = 12,
    ) -> ServiceSample:
        def observed() -> ServiceSample | None:
            streak = 0
            for sample in self.samples:
                if sample.started_seconds < elapsed:
                    continue
                if status is not None and (sample.http_status != status or sample.succeeded != (status == 200)):
                    streak = 0
                    continue
                streak += 1
                if streak == consecutive:
                    return sample
            return None

        with self.condition:
            sample = self.condition.wait_for(observed, timeout=timeout)
            if sample is None:
                raise RuntimeError(f"Observer did not record {consecutive} matching Service samples at the checkpoint")
            return sample

    def report(self) -> dict[str, Any]:
        if len(self.samples) < 2:
            raise RuntimeError("Too few Service probes to characterize the rollout window")
        latencies = [sample.latency_ms for sample in self.samples]
        last = self.samples[-1]
        return {
            "client": "pod/observer",
            "requested_interval_seconds": PROBE_INTERVAL_SECONDS,
            "observed_span_seconds": round(last.started_seconds + last.latency_ms / 1000, 3),
            "maximum_gap_between_starts_seconds": round(max(
                latter.started_seconds - prior.started_seconds
                for prior, latter in zip(self.samples, self.samples[1:])
            ), 3),
            "sample_count": len(self.samples),
            "http_404_count": sum(sample.http_status == 404 for sample in self.samples),
            "failure_count": sum(not sample.succeeded for sample in self.samples),
            "median_probe_latency_ms": round(median(latencies), 3),
            "max_probe_latency_ms": round(max(latencies), 3),
            "samples": [
                {**asdict(sample), "started_seconds": round(sample.started_seconds, 3),
                 "latency_ms": round(sample.latency_ms, 3)}
                for sample in self.samples
            ],
        }


def verify_snapshot(
    kubectl: Callable[..., str], phase: str, *, customer_monitor: ServiceMonitor | None = None,
) -> dict[str, Any]:
    deadline = time.monotonic() + 15
    while True:
        workload = current_deployment(kubectl)
        endpoints = json.loads(kubectl(
            "get", "endpointslice", "-l", "kubernetes.io/service-name=catalog",
            "-o", "json", "--request-timeout=5s",
        ))
        ready_endpoints = sum(
            endpoint["conditions"].get("ready") is True
            for item in endpoints["items"]
            for endpoint in item["endpoints"]
        )
        ready = workload.get("status", {}).get("readyReplicas", 0)
        if ready == 2 and ready_endpoints == 2:
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"{phase}: expected 2 ready replicas/endpoints, observed {ready}/{ready_endpoints}"
            )
        # EndpointSlices can reconcile after the Deployment reports ready.
        time.sleep(1)

    verification = {}
    if customer_monitor is None:
        try:
            inventory = json.loads(
                kubectl("exec", "observer", "--", "wget", "-qO-", "-T", "4", SERVICE_URL, timeout=8)
            )
        except (RuntimeError, subprocess.TimeoutExpired, ValueError) as error:
            raise RuntimeError(f"{phase}: could not read Service inventory: {error}") from error
        if inventory != EXPECTED_INVENTORY:
            raise RuntimeError(f"{phase}: expected unchanged Service inventory, observed {inventory!r}")
    else:
        # Keep convergence failures in the same observer stream as the outage.
        sample = customer_monitor.wait_for_sample_after(
            customer_monitor.elapsed(), status=200, consecutive=CUSTOMER_RECOVERY_PROBES,
            timeout=CUSTOMER_RECOVERY_TIMEOUT_SECONDS,
        )
        inventory = EXPECTED_INVENTORY
        verification["verified_response_seconds"] = sample.started_seconds + sample.latency_ms / 1000
    progressing = next(
        condition for condition in workload["status"]["conditions"]
        if condition["type"] == "Progressing"
    )
    return {
        "phase": phase,
        "ready_replicas": ready,
        "ready_service_endpoints": ready_endpoints,
        "progressing_status": progressing["status"],
        "progressing_reason": progressing["reason"],
        "readiness_path": workload["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"],
        "revision": workload["metadata"]["annotations"]["deployment.kubernetes.io/revision"],
        "inventory": inventory,
        **verification,
    }


def current_deployment(kubectl: Callable[..., str]) -> dict[str, Any]:
    return json.loads(kubectl("get", DEPLOYMENT, "-o", "json", "--request-timeout=5s"))


def patch_deployment(kubectl: Callable[..., str], patch: list[dict[str, Any]]) -> int:
    changed = json.loads(kubectl("patch", DEPLOYMENT, "--type=json", "-p", json.dumps(patch), "-o", "json"))
    return changed["metadata"]["generation"]


def wait_for_controller(kubectl: Callable[..., str], generation: int, reason: str) -> None:
    deadline = time.monotonic() + 65
    while time.monotonic() < deadline:
        workload = current_deployment(kubectl)
        if workload["metadata"]["generation"] != generation:
            raise RuntimeError("Deployment changed while waiting for the injected failure")
        status = workload["status"]
        fresh = status.get("observedGeneration") == generation
        if fresh and any(
            c.get("type") == "Progressing" and c.get("reason") == reason
            for c in status.get("conditions", [])
        ):
            return
        time.sleep(1)
    raise RuntimeError(f"Deployment did not report {reason}")


def wait_for_healthy_rollout(
    kubectl: Callable[..., str], expected_spec: dict[str, Any], phase: str,
) -> None:
    deadline = time.monotonic() + 100
    expected_replicas = expected_spec["replicas"]
    while True:
        workload = current_deployment(kubectl)
        if workload["spec"] != expected_spec:
            raise RuntimeError(f"{phase}: Deployment spec changed while waiting for recovery")
        status = workload.get("status", {})
        progressing = next(
            (condition for condition in status.get("conditions", []) if condition["type"] == "Progressing"),
            {},
        )
        if (
            status.get("observedGeneration") == workload["metadata"]["generation"]
            and progressing.get("status") == "True"
            and all(status.get(key) == expected_replicas for key in (
                "replicas", "updatedReplicas", "readyReplicas", "availableReplicas",
            ))
        ):
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"{phase}: Deployment did not converge; reason={progressing.get('reason')}, "
                f"generation={workload['metadata']['generation']}, "
                f"observed={status.get('observedGeneration')}, updated={status.get('updatedReplicas', 0)}, "
                f"ready={status.get('readyReplicas', 0)}, available={status.get('availableReplicas', 0)}"
            )
        # The failed revision's ProgressDeadlineExceeded condition can remain
        # visible briefly while the controller processes a rollback.
        time.sleep(1)


def wait_for_crash(kubectl: Callable[..., str]) -> tuple[dict[str, Any], dict[str, Any]]:
    deadline = time.monotonic() + 70
    while time.monotonic() < deadline:
        pods = json.loads(kubectl("get", "pods", "-l", f"app=catalog,{CRASH_LABEL}", "-o", "json"))
        for pod in pods["items"]:
            for status in pod.get("status", {}).get("containerStatuses", []):
                if status.get("name") == "catalog" and (
                    status.get("state", {}).get("waiting", {}).get("reason") == "CrashLoopBackOff"
                    and status.get("restartCount", 0) > 0
                ):
                    return pod, status
        time.sleep(1)
    raise RuntimeError("The injected catalog revision did not reach CrashLoopBackOff")


def crash_evidence(kubectl: Callable[..., str]) -> dict[str, Any]:
    pod, status = wait_for_crash(kubectl)
    metadata = pod["metadata"]
    pod_name = metadata["name"]
    last_exit_code = status.get("lastState", {}).get("terminated", {}).get("exitCode")
    describe = kubectl("describe", "pod", pod_name)
    previous_logs = kubectl("logs", pod_name, "-c", "catalog", "--previous", "--tail=10").strip()
    deadline = time.monotonic() + 12
    event_details: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        events = json.loads(kubectl(
            "get", "events", "--field-selector", f"involvedObject.uid={metadata['uid']}", "-o", "json",
        ))
        event_details = [
            {"reason": event["reason"], "message": event.get("message", ""), "count": event.get("count", 1)}
            for event in events["items"]
        ]
        if any(event["reason"] == "BackOff" for event in event_details):
            break
        time.sleep(1)
    if not (
        last_exit_code == CRASH_EXIT_CODE
        and ("CrashLoopBackOff" in describe or re.search(rf"Exit Code:\s*{CRASH_EXIT_CODE}\b", describe))
        and CRASH_MESSAGE in previous_logs
        and any(event["reason"] == "BackOff" for event in event_details)
    ):
        raise RuntimeError("Pod status, describe, previous logs, and events did not confirm the startup crash")
    return {
        "pod": pod_name,
        "waiting_reason": "CrashLoopBackOff",
        "restart_count": status["restartCount"],
        "previous_exit_code": last_exit_code,
        "describe_excerpt": [
            line.strip() for line in describe.splitlines()
            if any(marker in line for marker in ("CrashLoopBackOff", "Exit Code:", "Restart Count:"))
        ],
        "previous_logs": previous_logs,
        "events": event_details,
    }


def roll_back(
    kubectl: Callable[..., str], generation: int, revision: str, phase: str,
    *, restore_progress_deadline: int | None = None, customer_monitor: ServiceMonitor | None = None,
) -> dict[str, Any]:
    workload = current_deployment(kubectl)
    if workload["metadata"]["generation"] != generation:
        raise RuntimeError(f"{phase}: Deployment changed since diagnosis, so automatic rollback is unsafe")
    if restore_progress_deadline is not None:
        # Rollout undo restores the Pod template, so restore this Deployment-level setting explicitly.
        generation = patch_deployment(kubectl, [
            {"op": "test", "path": "/metadata/generation", "value": generation},
            {"op": "test", "path": PROGRESS_DEADLINE_PATH, "value": FAULT_PROGRESS_DEADLINE_SECONDS},
            {"op": "replace", "path": PROGRESS_DEADLINE_PATH, "value": restore_progress_deadline},
        ])
    kubectl("rollout", "undo", DEPLOYMENT, f"--to-revision={revision}")
    recovering = current_deployment(kubectl)
    if recovering["metadata"]["generation"] <= generation:
        raise RuntimeError(f"{phase}: rollback did not create a new Deployment generation")
    wait_for_healthy_rollout(kubectl, recovering["spec"], phase)
    snapshot = verify_snapshot(kubectl, phase, customer_monitor=customer_monitor)
    if snapshot["progressing_status"] != "True" or snapshot["readiness_path"] != "/ready":
        raise RuntimeError(f"{phase}: rollback did not restore the expected readiness contract")
    return snapshot


def exercise_customer_failure(kubectl: Callable[..., str], healthy_revision: str) -> dict[str, Any]:
    current = current_deployment(kubectl)
    startup = current["spec"]["template"]["spec"]["containers"][0]["args"]
    broken_startup = startup[0].replace("exec httpd", "rm /www/inventory\nexec httpd", 1)
    if broken_startup == startup[0]:
        raise RuntimeError("Could not prepare the missing inventory fixture")

    with ServiceMonitor(kubectl) as monitor:
        monitor.wait_for_sample_after(0.0, status=200)
        fault_requested = monitor.elapsed()
        generation = patch_deployment(kubectl, [
            {"op": "test", "path": "/metadata/generation", "value": current["metadata"]["generation"]},
            {"op": "test", "path": STARTUP_PATH, "value": startup},
            {"op": "replace", "path": STARTUP_PATH, "value": [broken_startup]},
        ])
        faulty = current_deployment(kubectl)
        wait_for_healthy_rollout(kubectl, faulty["spec"], "inventory_missing")
        fully_rolled_out = monitor.elapsed()
        confirmed = monitor.wait_for_sample_after(fully_rolled_out, status=404)
        first_failure = monitor.wait_for_sample_after(fault_requested, status=404)

        rollback_requested = monitor.elapsed()
        recovered = roll_back(kubectl, generation, healthy_revision, "inventory_restored", customer_monitor=monitor)

    failure_response = first_failure.started_seconds + first_failure.latency_ms / 1000
    recovery_response = recovered.pop("verified_response_seconds")
    return {
        "fault": "inventory_missing_from_ready_release",
        "faulty_revision_http_status": confirmed.http_status,
        "rollback_requested_seconds": round(rollback_requested, 3),
        "first_failed_response_seconds": round(failure_response, 3),
        "verified_recovery_response_seconds": round(recovery_response, 3),
        "failure_to_verified_recovery_seconds": round(recovery_response - failure_response, 3),
        "required_consecutive_healthy_responses": CUSTOMER_RECOVERY_PROBES,
        "recovered": recovered,
        "probes": monitor.report(),
    }


def exercise(kubectl: Callable[..., str]) -> dict[str, Any]:
    kubectl("apply", "-f", str(WORKLOAD))
    baseline_spec = current_deployment(kubectl)["spec"]
    baseline_deadline = baseline_spec["progressDeadlineSeconds"]
    wait_for_healthy_rollout(kubectl, baseline_spec, "baseline")
    kubectl("wait", "--for=condition=Ready", "pod/observer", "--timeout=90s", timeout=100)
    baseline = verify_snapshot(kubectl, "baseline")

    with ServiceMonitor(kubectl) as monitor:
        monitor.wait_for_sample_after(0.0)
        markers = {"readiness_fault_requested": monitor.elapsed()}
        readiness_generation = patch_deployment(kubectl, [
            {"op": "test", "path": READINESS_PATH, "value": "/ready"},
            {"op": "replace", "path": READINESS_PATH, "value": "/readiness-v2"},
            {"op": "replace", "path": PROGRESS_DEADLINE_PATH, "value": FAULT_PROGRESS_DEADLINE_SECONDS},
        ])
        wait_for_controller(kubectl, readiness_generation, "ProgressDeadlineExceeded")
        stalled = verify_snapshot(kubectl, "readiness_stalled")
        if stalled["progressing_status"] != "False" or stalled["readiness_path"] != "/readiness-v2":
            raise RuntimeError("The expected readiness config drift was not observed")
        markers["readiness_stalled_observed"] = monitor.elapsed()
        monitor.wait_for_sample_after(markers["readiness_stalled_observed"])
        markers["readiness_rollback_requested"] = monitor.elapsed()
        readiness_recovered = roll_back(
            kubectl, readiness_generation, baseline["revision"], "readiness_rolled_back",
            restore_progress_deadline=baseline_deadline,
        )
        markers["readiness_recovery_observed"] = monitor.elapsed()
        monitor.wait_for_sample_after(markers["readiness_recovery_observed"])

        before_crash = current_deployment(kubectl)
        known_startup = before_crash["spec"]["template"]["spec"]["containers"][0]["args"]
        markers["startup_fault_requested"] = monitor.elapsed()
        crash_generation = patch_deployment(kubectl, [
            {"op": "test", "path": "/metadata/generation", "value": before_crash["metadata"]["generation"]},
            {"op": "test", "path": STARTUP_PATH, "value": known_startup},
            {"op": "add", "path": "/spec/template/metadata/labels/drill-fault", "value": "startup-exit"},
            {"op": "replace", "path": STARTUP_PATH,
             "value": [f"printf '%s\\n' '{CRASH_MESSAGE}' >&2\nexit {CRASH_EXIT_CODE}"]},
        ])
        diagnosis = crash_evidence(kubectl)
        crashing = verify_snapshot(kubectl, "startup_crash_observed")
        markers["startup_crash_observed"] = monitor.elapsed()
        monitor.wait_for_sample_after(markers["startup_crash_observed"])
        markers["startup_rollback_requested"] = monitor.elapsed()
        crash_recovered = roll_back(kubectl, crash_generation, readiness_recovered["revision"], "startup_rolled_back")
        recovered_startup = current_deployment(kubectl)["spec"]["template"]["spec"]["containers"][0]["args"]
        if recovered_startup != known_startup:
            raise RuntimeError("Startup rollback did not restore the known-good command")
        markers["startup_recovery_observed"] = monitor.elapsed()
        monitor.wait_for_sample_after(markers["startup_recovery_observed"])

    probes = monitor.report()
    customer_recovery = exercise_customer_failure(kubectl, crash_recovered["revision"])
    return {
        "exercise": "rollout-and-customer-path-recovery",
        "snapshots": [baseline, stalled, readiness_recovered, crashing, crash_recovered],
        "startup_diagnosis": diagnosis,
        "rollout_markers_seconds": {name: round(offset, 3) for name, offset in markers.items()},
        "service_probes": probes,
        "customer_visible_recovery": customer_recovery,
        "checks_passed": probes["failure_count"] == 0,
    }


def drill() -> dict[str, Any]:
    ensure_local_docker()
    cluster_name = f"rollout-drill-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix=cluster_name + "-") as directory:
        kubeconfig = str(Path(directory) / "kubeconfig")
        env = {**os.environ, "KUBECONFIG": kubeconfig, "KIND_EXPERIMENTAL_PROVIDER": "docker"}

        def kubectl(*args: str, timeout: int = 35) -> str:
            try:
                return run(
                    "kubectl", "--kubeconfig", kubeconfig, "--context", f"kind-{cluster_name}",
                    "--namespace", NAMESPACE, *args, timeout=timeout, env=env,
                )
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                raise RuntimeError(f"kubectl {' '.join(args[:3])}: {error}") from error

        try:
            run(
                "kind", "create", "cluster", "--name", cluster_name,
                "--image", NODE_IMAGE, "--kubeconfig", kubeconfig,
                "--wait", "120s", timeout=310, env=env,
            )
            evidence = exercise(kubectl)
        finally:
            run("kind", "delete", "cluster", "--name", cluster_name, timeout=75, env=env)
    return evidence


def main() -> int:
    try:
        evidence = drill()
    except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"Rollout drill failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(evidence, indent=2))
    if not evidence["checks_passed"]:
        probes = evidence["service_probes"]
        print(
            f"Observer recorded {probes['failure_count']} failed samples, including {probes['http_404_count']} HTTP 404s",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
