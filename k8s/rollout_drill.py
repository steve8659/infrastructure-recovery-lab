"""Verify a stalled rollout and rollback in a disposable local kind cluster."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

NODE_IMAGE = (
    "kindest/node:v1.34.0@sha256:"
    "7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a"
)
WORKLOAD = Path(__file__).with_name("workload.yml")
EXPECTED_INVENTORY = {"item": "motor-assembly", "available": 7}
READINESS_PATH = "/spec/template/spec/containers/0/readinessProbe/httpGet/path"
NAMESPACE = "rollout-drill"
DEPLOYMENT = "deployment/catalog"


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


def verify_snapshot(kubectl: Callable[..., str], phase: str) -> dict[str, Any]:
    workload = json.loads(kubectl("get", DEPLOYMENT, "-o", "json"))
    endpoints = json.loads(
        kubectl("get", "endpointslice", "-l", "kubernetes.io/service-name=catalog", "-o", "json")
    )
    ready_endpoints = sum(
        endpoint["conditions"].get("ready") is True
        for item in endpoints["items"]
        for endpoint in item["endpoints"]
    )
    inventory = json.loads(
        kubectl("exec", "observer", "--", "wget", "-qO-", "-T", "4", "http://catalog:8080/inventory")
    )
    ready = workload["status"].get("readyReplicas", 0)
    if inventory != EXPECTED_INVENTORY or ready != 2 or ready_endpoints != 2:
        raise RuntimeError(
            f"{phase}: expected unchanged inventory and 2 ready replicas/endpoints, "
            f"observed {inventory!r} and {ready}/{ready_endpoints}"
        )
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
        "inventory": inventory,
    }


def wait_for_controller(kubectl: Callable[..., str], reason: str) -> None:
    deadline = time.monotonic() + 65
    while time.monotonic() < deadline:
        workload = json.loads(kubectl("get", DEPLOYMENT, "-o", "json", "--request-timeout=5s"))
        status = workload["status"]
        fresh = status.get("observedGeneration") == workload["metadata"]["generation"]
        if fresh and any(c.get("reason") == reason for c in status.get("conditions", [])):
            return
        time.sleep(1)
    raise RuntimeError(f"Deployment did not report {reason}")


def exercise(kubectl: Callable[..., str]) -> dict[str, Any]:
    kubectl("apply", "-f", str(WORKLOAD))
    kubectl("rollout", "status", DEPLOYMENT, "--timeout=90s", timeout=100)
    kubectl("wait", "--for=condition=Ready", "pod/observer", "--timeout=90s", timeout=100)
    baseline = verify_snapshot(kubectl, "baseline")

    patch = [{"op": "test", "path": READINESS_PATH, "value": "/ready"},
             {"op": "replace", "path": READINESS_PATH, "value": "/readiness-v2"}]
    kubectl("patch", DEPLOYMENT, "--type=json", "-p", json.dumps(patch))
    wait_for_controller(kubectl, "ProgressDeadlineExceeded")
    stalled = verify_snapshot(kubectl, "stalled")
    if stalled["progressing_status"] != "False" or stalled["readiness_path"] != "/readiness-v2":
        raise RuntimeError("The expected readiness config drift was not observed")

    kubectl("rollout", "undo", DEPLOYMENT)
    kubectl("rollout", "status", DEPLOYMENT, "--timeout=90s", timeout=100)
    recovered = verify_snapshot(kubectl, "rolled_back")
    if recovered["progressing_status"] != "True" or recovered["readiness_path"] != "/ready":
        raise RuntimeError("Rollback did not restore the expected readiness contract")
    return {
        "exercise": "blocked-rollout-and-verified-rollback",
        "expected_cause": "readiness path drift",
        "snapshots": [baseline, stalled, recovered],
        "checks_passed": True,
    }


def drill() -> dict[str, Any]:
    ensure_local_docker()
    cluster_name = f"rollout-drill-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix=cluster_name + "-") as directory:
        kubeconfig = str(Path(directory) / "kubeconfig")
        env = {**os.environ, "KUBECONFIG": kubeconfig, "KIND_EXPERIMENTAL_PROVIDER": "docker"}

        def kubectl(*args: str, timeout: int = 35) -> str:
            return run(
                "kubectl", "--kubeconfig", kubeconfig, "--context", f"kind-{cluster_name}",
                "--namespace", NAMESPACE, *args, timeout=timeout, env=env,
            )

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
        print(json.dumps(drill(), indent=2))
    except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"Rollout drill failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
