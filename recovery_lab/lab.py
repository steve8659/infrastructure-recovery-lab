"""Run and measure controlled failures in a local HTTP and SQLite stack."""

from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
from time import perf_counter
from typing import Literal, TypedDict

Address = tuple[str, int]
Payload = dict[str, object]
Handler = Callable[[str], tuple[int, Payload] | None]
Scenario = Literal["rollout-drift", "replica-loss", "hung-upstream", "primary-data-corruption"]
RecordIndex = dict[int, tuple[str, int]]

SCENARIOS: tuple[Scenario, ...] = ("rollout-drift", "replica-loss", "hung-upstream", "primary-data-corruption")
CLIENT_TIMEOUT_SECONDS = 2.0
UPSTREAM_TIMEOUT_SECONDS = 0.5
CLIENTS = ("dispatch", "support", "field", "reporting")
RECORDS = (
    (1, "queue-resumed", 2),
    (2, "report-delivered", 7),
    (3, "input-validated", 10),
    (4, "artifact-stored", 12),
    (5, "callback-retried", 18),
    (6, "job-completed", 23),
)


class Probe(TypedDict):
    status: int
    latency_ms: float
    payload: Payload


class ClientProbe(Probe):
    client: str


class Phase(TypedDict):
    gateway_liveness: Probe
    readiness: Probe
    read_probes: list[ClientProbe]
    failed_client_probes: int


class Verification(TypedDict):
    expected_records: int
    verified_records_per_client: int
    exact_record_match: bool
    failed_client_probes_during: int
    detection_to_verified_recovery_ms: float


class RunReport(TypedDict):
    scenario: Scenario
    detected_cause: str
    phases: dict[str, Phase]
    mitigation: dict[str, str]
    timeline: list[Payload]
    verification: Verification


@dataclass(frozen=True)
class Mitigation:
    action: str
    current: str
    target: str
    cause: str


def expected_records() -> list[Payload]:
    return [
        {"id": identifier, "event": event, "revision": revision}
        for identifier, event, revision in RECORDS
    ]


def record_index(value: object) -> RecordIndex | None:
    if not isinstance(value, list):
        return None
    records: RecordIndex = {}
    for row in value:
        if not isinstance(row, dict):
            return None
        identifier, event, revision = row.get("id"), row.get("event"), row.get("revision")
        if type(identifier) is not int or identifier in records or not isinstance(event, str) or type(revision) is not int:
            return None
        records[identifier] = (event, revision)
    return records


BASELINE_RECORDS = {identifier: (event, revision) for identifier, event, revision in RECORDS}


def includes_records(observed: RecordIndex, required: RecordIndex) -> bool:
    return all(observed.get(identifier) == contents for identifier, contents in required.items())


def seed_database(path: Path) -> None:
    with closing(sqlite3.connect(path)) as database, database:
        database.execute(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, event TEXT NOT NULL, "
            "revision INTEGER NOT NULL)"
        )
        database.executemany("INSERT INTO events VALUES (?, ?, ?)", RECORDS)
        database.execute("PRAGMA user_version = 1")


class LocalEndpoint:
    """A private HTTP listener whose port and lifetime are owned by one run."""

    def __init__(self, handler: Handler) -> None:
        class EndpointHandler(BaseHTTPRequestHandler):
            def log_message(self, *_args: object) -> None:
                return

            def do_GET(self) -> None:
                reply = handler(self.path)
                if reply is None:
                    return
                status, payload = reply
                data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), EndpointHandler)
        port = self._server.server_address[1]
        self.address: Address = ("127.0.0.1", port)
        self._thread = Thread(target=self._server.serve_forever, args=(0.01,))
        self._thread.start()
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()
        self._closed = True


def fetch(address: Address, path: str, *, timeout: float = CLIENT_TIMEOUT_SECONDS) -> tuple[int, Payload]:
    with closing(HTTPConnection(*address, timeout=timeout)) as connection:
        connection.request("GET", path)
        response = connection.getresponse()
        payload = json.loads(response.read())
        if not isinstance(payload, dict):
            raise ValueError("Expected an object from the local endpoint")
        return response.status, payload


def backend_handler(path: Path, label: str, expected_schema: int) -> Callable[[str], tuple[int, Payload]]:
    def handle(route: str) -> tuple[int, Payload]:
        if route == "/live":
            return 200, {"status": "alive", "backend": label}
        if route not in ("/ready", "/records"):
            return 404, {"error": "unknown_route"}
        try:
            with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as database:
                version = database.execute("PRAGMA user_version").fetchone()[0]
                if version != expected_schema:
                    return 503, {
                        "error": "schema_mismatch",
                        "backend": label,
                        "expected_schema": expected_schema,
                        "observed_schema": version,
                    }
                rows = database.execute("SELECT id, event, revision FROM events ORDER BY id")
                records = [
                    {"id": identifier, "event": event, "revision": revision}
                    for identifier, event, revision in rows
                ]
        except sqlite3.Error:
            return 503, {"error": "database_read_failed", "backend": label}
        if route == "/ready":
            return 200, {"status": "ready", "backend": label}
        return 200, {"records": records, "backend": label}

    return handle


class Gateway:
    def __init__(self, backends: dict[str, LocalEndpoint]) -> None:
        self.backends = backends
        self._active = "primary"
        self._route_generation = 0
        self._verified = BASELINE_RECORDS.copy()
        self._lock = Lock()

    @property
    def active(self) -> str:
        with self._lock:
            return self._active

    def switch(self, expected_current: str, target: str) -> None:
        if target not in self.backends:
            raise ValueError("Unknown controlled backend")
        with self._lock:
            self._switch_locked(expected_current, target)

    def _switch_locked(self, expected_current: str, target: str) -> None:
        if self._active != expected_current:
            raise RuntimeError("Recorded active route changed before mitigation")
        self._active = target
        self._route_generation += 1

    def handle(self, route: str) -> tuple[int, Payload]:
        if route == "/live":
            return 200, {"status": "alive", "service": "gateway"}
        if route not in ("/ready", "/records"):
            return 404, {"error": "unknown_route"}
        with self._lock:
            active = self._active
            generation = self._route_generation
            verified_at_start = self._verified
        try:
            status, payload = fetch(self.backends[active].address, route, timeout=UPSTREAM_TIMEOUT_SECONDS)
        except TimeoutError:
            return 504, {"error": "upstream_timeout", "backend": active}
        except (OSError, HTTPException, ValueError):
            return 502, {"error": "upstream_unreachable", "backend": active}
        if status == 200 and route == "/records":
            records = record_index(payload.get("records"))
            with self._lock:
                if self._route_generation != generation:
                    return 503, {"error": "route_changed", "backend": active}
                if (
                    records is None or not includes_records(records, verified_at_start)
                    or any(self._verified.get(identifier, contents) != contents for identifier, contents in records.items())
                ):
                    payload = {**payload, "integrity_mismatch": True}
                else:
                    self._verified = self._verified | records
        return status, payload

    def mitigate(self, expected_current: str, target: str) -> None:
        address = self.backends[target].address
        try:
            ready_status, _ = fetch(address, "/ready", timeout=UPSTREAM_TIMEOUT_SECONDS)
            data_status, data = fetch(address, "/records", timeout=UPSTREAM_TIMEOUT_SECONDS)
        except (OSError, HTTPException, ValueError) as error:
            raise RuntimeError("Mitigation target could not be probed") from error
        records = record_index(data.get("records"))
        with self._lock:
            if (ready_status, data_status) != (200, 200) or records is None or not includes_records(records, self._verified):
                raise RuntimeError("Mitigation target failed readiness or exact data verification of observed records")
            self._switch_locked(expected_current, target)
            self._verified = records


@dataclass(frozen=True)
class Stack:
    gateway: Gateway
    address: Address
    stall_primary: Event
    primary_database: Path


@contextmanager
def disposable_stack() -> Iterator[Stack]:
    with TemporaryDirectory(prefix="tier3-recovery-") as directory, ExitStack() as cleanup:
        database = Path(directory, "primary.sqlite3")
        standby_database = Path(directory, "standby.sqlite3")
        seed_database(database)
        with (
            closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as source,
            closing(sqlite3.connect(standby_database)) as backup,
        ):
            source.backup(backup)

        def run_endpoint(handler: Handler) -> LocalEndpoint:
            endpoint = LocalEndpoint(handler)
            cleanup.callback(endpoint.close)
            return endpoint

        stall_primary = Event()
        release_stalled_requests = Event()
        primary = backend_handler(database, "primary", 1)

        def primary_handler(route: str) -> tuple[int, Payload] | None:
            if stall_primary.is_set() and route in ("/ready", "/records"):
                # Keep the connection open without sending headers until teardown.
                release_stalled_requests.wait()
                return None
            return primary(route)

        backends = {
            "primary": run_endpoint(primary_handler),
            "standby": run_endpoint(backend_handler(standby_database, "standby", 1)),
            "canary": run_endpoint(backend_handler(database, "canary", 2)),
        }
        gateway = Gateway(backends)
        address = run_endpoint(gateway.handle).address
        cleanup.callback(release_stalled_requests.set)
        yield Stack(gateway, address, stall_primary, database)


def elapsed_ms(start: float) -> float:
    return round((perf_counter() - start) * 1000, 3)


def observe(address: Address, path: str) -> Probe:
    started = perf_counter()
    status, payload = fetch(address, path)
    return {"status": status, "latency_ms": elapsed_ms(started), "payload": payload}


def observe_phase(address: Address) -> Phase:
    live = observe(address, "/live")
    ready = observe(address, "/ready")

    def probe_as(client: str) -> ClientProbe:
        probe = observe(address, "/records")
        return {"client": client, **probe}

    with ThreadPoolExecutor(max_workers=len(CLIENTS)) as pool:
        reads = list(pool.map(probe_as, CLIENTS))
    failed_reads = sum(not probe_matches(probe) for probe in reads)
    return {
        "gateway_liveness": live,
        "readiness": ready,
        "read_probes": reads,
        "failed_client_probes": failed_reads,
    }


def probe_matches(probe: Probe) -> bool:
    records = record_index(probe["payload"].get("records"))
    return (
        probe["status"] == 200 and not probe["payload"].get("integrity_mismatch")
        and records is not None and includes_records(records, BASELINE_RECORDS)
    )


def healthy(phase: Phase) -> bool:
    return (
        phase["gateway_liveness"]["status"] == 200
        and phase["readiness"]["status"] == 200
        and phase["failed_client_probes"] == 0
    )


def select_runbook(phase: Phase) -> Mitigation:
    """Choose a mitigation only when readiness and customer probes agree."""
    readiness = phase["readiness"]
    payload = readiness["payload"]
    observed = (readiness["status"], payload.get("error"), payload.get("backend"))
    if phase["gateway_liveness"]["status"] != 200 or not all(
        (probe["status"], probe["payload"].get("error"), probe["payload"].get("backend")) == observed
        for probe in phase["read_probes"]
    ):
        raise RuntimeError("Insufficient or mixed evidence for automatic mitigation")

    match observed:
        case (503, "schema_mismatch", "canary"):
            return Mitigation("rollback_config_to_schema_compatible_replica", "canary", "primary", "schema_mismatch")
        case (502, "upstream_unreachable", "primary"):
            return Mitigation("promote_ready_standby", "primary", "standby", "upstream_unreachable")
        case (504, "upstream_timeout", "primary"):
            return Mitigation("promote_ready_standby", "primary", "standby", "upstream_timeout")
        case (200, None, "primary") if phase["failed_client_probes"] == len(CLIENTS):
            return Mitigation("promote_verified_snapshot", "primary", "standby", "record_integrity_mismatch")
        case _:
            raise RuntimeError("No automatic runbook for the observed symptoms")


def run_scenario(scenario: Scenario) -> RunReport:
    with disposable_stack() as stack:
        started = perf_counter()
        timeline: list[Payload] = []

        def event(label: str) -> None:
            timeline.append({"event": label, "elapsed_ms": elapsed_ms(started)})

        before = observe_phase(stack.address)
        if not healthy(before):
            raise RuntimeError("Initial path failed readiness or exact data verification")
        event("healthy_baseline_verified")

        if scenario == "rollout-drift":
            stack.gateway.switch("primary", "canary")
        elif scenario == "replica-loss":
            stack.gateway.backends["primary"].close()
        elif scenario == "hung-upstream":
            stack.stall_primary.set()
        elif scenario == "primary-data-corruption":
            with closing(sqlite3.connect(stack.primary_database)) as database, database:
                database.execute("UPDATE events SET revision = revision + 1000 WHERE id = 1")
        else:
            raise ValueError("Unknown recovery scenario")

        event("local_fault_applied")
        during = observe_phase(stack.address)
        plan = select_runbook(during)
        detected = perf_counter()
        event("customer_path_failure_confirmed")

        stack.gateway.mitigate(plan.current, plan.target)
        event("healthy_target_verified_and_route_switched")
        after = observe_phase(stack.address)
        if not healthy(after):
            raise RuntimeError("Mitigation failed end-to-end readiness or exact data verification")
        recovery_ms = elapsed_ms(detected)
        event("customer_path_and_all_records_verified")
        return {
            "scenario": scenario,
            "detected_cause": plan.cause,
            "phases": {"before": before, "during": during, "after": after},
            "mitigation": {"action": plan.action, "from": plan.current, "to": plan.target},
            "timeline": timeline,
            "verification": {
                "expected_records": len(RECORDS),
                "verified_records_per_client": len(RECORDS),
                "exact_record_match": True,
                "failed_client_probes_during": during["failed_client_probes"],
                "detection_to_verified_recovery_ms": recovery_ms,
            },
        }
