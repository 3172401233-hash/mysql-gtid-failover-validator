"""Scenario execution and deterministic acceptance engine."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .bounded import BoundedMap, BoundedQueue, TraceRecorder
from .controller import SafeGTIDFailover
from .errors import CapacityExceeded
from .gtid import BoundedGTIDSet
from .naive import run_naive_control
from .verifier import InvariantMonitor
from .workload import paired_performance

PACKAGE_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = PACKAGE_ROOT.parent
DEFAULT_SCENARIO_PATH = PROJECT_ROOT / "scenarios" / "canonical_gtid_failover.json"
PRESSURE_SCENARIO_PATH = PROJECT_ROOT / "scenarios" / "memory_pressure.json"


def load_scenario(path: str | Path | None = None) -> dict[str, Any]:
    scenario_path = Path(path) if path is not None else DEFAULT_SCENARIO_PATH
    with scenario_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"scenario must be a JSON object: {scenario_path}")
    return data


def run_canonical(
    scenario: dict[str, Any] | str | Path | None = None,
    *,
    trace: TraceRecorder | None = None,
    trace_path: str | Path | None = None,
) -> dict[str, Any]:
    if scenario is None:
        scenario_data = load_scenario()
    elif isinstance(scenario, (str, Path)):
        scenario_data = load_scenario(scenario)
    else:
        scenario_data = scenario

    owns_trace = trace is None
    if trace is None:
        trace = TraceRecorder(str(trace_path) if trace_path else None)
    system = SafeGTIDFailover(scenario_data, trace=trace)
    timeline_result = system.run_canonical_timeline()
    violations = InvariantMonitor(system).verify()

    workload_config = scenario_data.get("workload", {})
    performance = paired_performance(
        seed=int(workload_config.get("seed", scenario_data.get("seed", 80_332))),
        duration_ms=int(workload_config.get("duration_ms", 60_000)),
        order_count=int(workload_config.get("order_count", 9_000)),
        billing_count=int(workload_config.get("billing_count", 3_000)),
    )
    naive_control = run_naive_control()
    memory = system.memory_snapshot()
    safety_ok = not violations
    overall_ok = (
        safety_ok
        and bool(timeline_result["recovery_time_ms"] <= scenario_data.get("slo", {}).get("recovery_deadline_ms", 8_000))
        and bool(naive_control["control_reproduction_ok"])
    )
    return {
        "ok": overall_ok,
        "scenario": scenario_data,
        "system": system,
        "timeline": timeline_result,
        "violations": [violation.to_dict() for violation in violations],
        "performance": performance,
        "memory": memory,
        "naive_control": naive_control,
        "recovery_time_ms": system.recovery_time_ms,
        "trace": trace,
        "owns_trace": owns_trace,
    }


def _pressure_case(name: str, build) -> dict[str, Any]:
    try:
        build()
        raised = None
        error = None
    except CapacityExceeded as exc:
        raised = "CapacityExceeded"
        error = str(exc)
    except Exception as exc:  # noqa: BLE001 - pressure harness records expected overflow
        raised = type(exc).__name__
        error = str(exc)
    container = getattr(build, "container", None)
    snapshot = container.snapshot() if container is not None else {}
    if hasattr(snapshot, "to_dict"):
        snapshot = snapshot.to_dict()
    if isinstance(snapshot, dict) and "max_entries" not in snapshot:
        snapshot["max_entries"] = snapshot.get("max_intervals")
        snapshot["peak_entries"] = snapshot.get("peak_intervals")
    return {"name": name, "raised": raised, "error": error, "snapshot": snapshot}


def run_memory_pressure() -> dict[str, Any]:
    cases: list[dict[str, Any]] = []
    memory: dict[str, dict[str, Any]] = {}
    rejection_resources: list[str] = []
    expected_resources = [
        "gtid_set",
        "relay_log",
        "applier_state",
        "waiting_transactions",
        "transactions",
        "connections",
        "relay_log_bytes",
    ]

    gtid_set = BoundedGTIDSet("pressure:gtid_set", max_intervals=2, max_sequences=10_000, max_bytes=8_192)

    def fill_gtid() -> None:
        for index, uuid in enumerate(("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01",
                                      "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbb02",
                                      "cccccccc-cccc-cccc-cccc-cccccccccc03")):
            gtid_set.add(f"{uuid}:{index + 1}")

    fill_gtid.container = gtid_set  # type: ignore[attr-defined]
    gtid_case = _pressure_case("gtid_set", fill_gtid)
    cases.append(gtid_case)
    memory["pressure:gtid_set"] = gtid_set.snapshot()
    memory["pressure:gtid_set"]["max_entries"] = gtid_set.max_intervals
    memory["pressure:gtid_set"]["peak_entries"] = gtid_set.peak_intervals
    if gtid_set.rejections:
        rejection_resources.append("gtid_set")

    relay = BoundedQueue("pressure:relay_log", max_depth=3, max_bytes=4_096)

    def fill_relay() -> None:
        for index in range(4):
            relay.push({"event_id": f"REL-P-{index}", "gtid": f"A:{index}", "payload": "x" * 64})

    fill_relay.container = relay  # type: ignore[attr-defined]
    relay_case = _pressure_case("relay_log", fill_relay)
    cases.append(relay_case)
    memory["pressure:relay_log"] = relay.snapshot().to_dict()
    if relay.rejections:
        rejection_resources.append("relay_log")

    relay_bytes = BoundedQueue("pressure:relay_log_bytes", max_depth=100, max_bytes=256)

    def fill_relay_bytes() -> None:
        relay_bytes.push({"event_id": "REL-BYTES-1", "payload": "y" * 220})

    fill_relay_bytes.container = relay_bytes  # type: ignore[attr-defined]
    byte_case = _pressure_case("relay_log_bytes", fill_relay_bytes)
    cases.append(byte_case)
    memory["pressure:relay_log_bytes"] = relay_bytes.snapshot().to_dict()
    if relay_bytes.rejections:
        rejection_resources.append("relay_log_bytes")

    maps = {
        "applier_state": BoundedMap("pressure:applier_state", max_entries=3, max_bytes=4_096),
        "waiting_transactions": BoundedMap("pressure:waiting_transactions", max_entries=2, max_bytes=4_096),
        "transactions": BoundedMap("pressure:transactions", max_entries=3, max_bytes=4_096),
        "connections": BoundedMap("pressure:connections", max_entries=4, max_bytes=4_096),
    }
    limits = {"applier_state": 3, "waiting_transactions": 2, "transactions": 3, "connections": 4}
    for name, registry in maps.items():
        limit = limits[name]

        def fill_map(registry=registry, limit=limit, name=name) -> None:
            for index in range(limit + 1):
                registry.put(f"{name}-{index}", {"id": f"{name}-{index}", "payload": "z" * 32})

        fill_map.container = registry  # type: ignore[attr-defined]
        case = _pressure_case(name, fill_map)
        cases.append(case)
        memory[f"pressure:{name}"] = registry.snapshot().to_dict()
        if registry.rejections:
            rejection_resources.append(name)

    cap_reproduction_ok = set(expected_resources).issubset(set(rejection_resources))
    return {
        "cap_reproduction_ok": cap_reproduction_ok,
        "expected_rejection_resources": expected_resources,
        "rejection_resources": rejection_resources,
        "cases": cases,
        "memory": memory,
    }
