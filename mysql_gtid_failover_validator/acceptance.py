"""Acceptance gates and JSON report generation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .engine import run_canonical, run_memory_pressure
from .controller import CRITICAL_GTID


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPORT_PATH = PROJECT_ROOT / "artifacts" / "mysql-gtid-failover-report.json"
DEFAULT_SUMMARY_PATH = PROJECT_ROOT / "artifacts" / "acceptance-summary.json"
DEFAULT_TRACE_PATH = PROJECT_ROOT / "artifacts" / "trace.jsonl"


def gate(
    gate_id: str,
    name: str,
    passed: bool,
    detail: str,
    *,
    actual: Any = None,
    threshold: Any = None,
) -> dict[str, Any]:
    return {
        "id": gate_id,
        "name": name,
        "pass": bool(passed),
        "detail": detail,
        "actual": actual,
        "threshold": threshold,
    }


def _memory_gates(memory: dict[str, dict[str, Any]], prefix: str) -> list[dict[str, Any]]:
    gates: list[dict[str, Any]] = []
    for resource, snapshot in sorted(memory.items()):
        max_entries = snapshot.get("max_entries")
        peak_entries = snapshot.get("peak_entries", snapshot.get("peak_depth", 0))
        max_bytes = snapshot.get("max_bytes")
        peak_bytes = snapshot.get("peak_bytes", 0)
        entry_ok = max_entries is None or peak_entries <= max_entries
        byte_ok = max_bytes is None or peak_bytes <= max_bytes
        gates.append(
            gate(
                f"{prefix}:memory:{resource}",
                f"bounded memory: {resource}",
                entry_ok and byte_ok,
                (
                    f"peak {peak_entries}/{max_entries} entries, "
                    f"{peak_bytes}/{max_bytes} bytes"
                ),
                actual={"peak_entries": peak_entries, "peak_bytes": peak_bytes,
                        "rejections": snapshot.get("rejections", 0)},
                threshold={"max_entries": max_entries, "max_bytes": max_bytes},
            )
        )
    return gates


def evaluate_canonical(result: dict[str, Any]) -> list[dict[str, Any]]:
    scenario = result["scenario"]
    slo = scenario.get("slo", {})
    recovery_deadline = int(slo.get("recovery_deadline_ms", 8_000))
    min_throughput = float(slo.get("min_throughput_ratio", 0.75))
    max_p99_ratio = float(slo.get("max_p99_ratio", 1.20))
    performance = result["performance"]
    timeline = result["timeline"]
    critical = timeline["critical"]
    naive = result["naive_control"]
    gates: list[dict[str, Any]] = []

    violations = result["violations"]
    gates.append(
        gate(
            "independent-invariants",
            "Independent invariant monitor reports zero violations",
            not violations,
            "all single-writer, GTID, idempotency, read-freshness and bound checks passed"
            if not violations else f"{len(violations)} violations: " + ", ".join(v["code"] for v in violations),
            actual=violations,
            threshold=[],
        )
    )
    gates.append(
        gate(
            "recovery-deadline-8s",
            "Failover completes within 8 seconds",
            result["recovery_time_ms"] is not None and result["recovery_time_ms"] <= recovery_deadline,
            f"recovery {result['recovery_time_ms']} ms <= {recovery_deadline} ms",
            actual=result["recovery_time_ms"],
            threshold=recovery_deadline,
        )
    )
    gates.append(
        gate(
            "throughput-ratio-75pct",
            "Paired deterministic throughput remains at least 75% of baseline",
            performance["throughput_ratio"] >= min_throughput,
            f"overall throughput ratio {performance['throughput_ratio']:.4f}",
            actual=performance["throughput_ratio"],
            threshold=f">= {min_throughput}",
        )
    )
    gates.append(
        gate(
            "p99-growth-20pct",
            "Paired deterministic P99 latency grows by at most 20%",
            performance["p99_ratio"] <= max_p99_ratio + 1e-9,
            f"overall P99 ratio {performance['p99_ratio']:.4f}",
            actual=performance["p99_ratio"],
            threshold=f"<= {max_p99_ratio}",
        )
    )
    orders_perf = performance["orders"]
    gates.append(
        gate("orders-throughput", "Orders group throughput gate",
             orders_perf["throughput_ratio"] >= min_throughput,
             f"orders throughput ratio {orders_perf['throughput_ratio']:.4f}",
             actual=orders_perf["throughput_ratio"], threshold=f">= {min_throughput}")
    )
    gates.append(
        gate("orders-p99", "Orders group P99 gate",
             orders_perf["p99_ratio"] <= max_p99_ratio + 1e-9,
             f"orders P99 ratio {orders_perf['p99_ratio']:.4f}",
             actual=orders_perf["p99_ratio"], threshold=f"<= {max_p99_ratio}")
    )
    billing = performance["billing"]
    unaffected = critical.get("unaffected_group", {})
    billing_requests = billing.get("safe", {}).get("requests", billing.get("baseline", {}).get("requests", 0))
    gates.append(
        gate(
            "unaffected-group-slo",
            "Unaffected billing group keeps serving with zero failures and SLO",
            billing["failures"] == 0
            and unaffected.get("failures") == 0
            and billing["throughput_ratio"] >= min_throughput
            and billing["p99_ratio"] <= max_p99_ratio + 1e-9,
            f"billing load {billing_requests} requests, failures={billing['failures']}, "
            f"throughput_ratio={billing['throughput_ratio']:.4f}, p99_ratio={billing['p99_ratio']:.4f}",
            actual={"performance": billing, "scripted": unaffected},
            threshold={"failures": 0, "throughput_ratio": min_throughput, "p99_ratio": max_p99_ratio},
        )
    )

    original = critical.get("original_commit", {})
    gates.append(
        gate("confirmed-transaction-origin", "Client-confirmed order is GTID A:13 on old primary",
             original.get("gtid") == CRITICAL_GTID,
             f"original commit GTID={original.get('gtid')}", actual=original)
    )
    missing = critical.get("missing_before_reconcile", [])
    gates.append(
        gate("promotion-gate-detects-gap", "Candidate horizon gap is detected before promotion",
             CRITICAL_GTID in missing,
             f"missing before reconcile={missing}", actual=missing)
    )
    old_retry = critical.get("old_connection_retry_blocked") or {}
    gates.append(
        gate("old-primary-fence-blocks-retry", "Old connection retry is rejected and creates no GTID",
             old_retry.get("code") in {"OLD_PRIMARY_FENCED", "STALE_CONNECTION_EPOCH", "STALE_CONNECTION_FENCED"},
             f"old retry result={old_retry.get('code')}", actual=old_retry)
    )
    reconciled = critical.get("reconciled_gtids", [])
    gates.append(
        gate("confirmed-gtid-reconciled", "Missing confirmed GTID is replayed exactly once on new primary",
             reconciled == [CRITICAL_GTID],
             f"reconciled={reconciled}", actual=reconciled)
    )
    fresh = critical.get("fresh_read", {})
    gates.append(
        gate("post-commit-read-fresh", "Read after commit routes to new primary and returns 1100",
             fresh.get("selected_node_id") == "new-b" and fresh.get("balance_after") == 1_100,
             f"selected={fresh.get('selected_node_id')}, balance={fresh.get('balance_after')}", actual=fresh)
    )
    stale_block = critical.get("stale_replica_read_blocked", {})
    gates.append(
        gate("laggard-read-rejected", "Direct read to lagging replica is rejected at GTID watermark",
             stale_block.get("accepted") is False and stale_block.get("code") == "REPLICA_BEHIND_WATERMARK",
             f"stale read={stale_block}", actual=stale_block)
    )
    candidate_stale_block = critical.get("candidate_stale_read_blocked", {})
    gates.append(
        gate(
            "candidate-gap-read-rejected",
            "Read to an uncaught candidate before reconciliation is rejected",
            candidate_stale_block.get("accepted") is False
            and candidate_stale_block.get("code") == "REPLICA_BEHIND_WATERMARK"
            and candidate_stale_block.get("node_id") == "new-b",
            f"candidate stale read={candidate_stale_block}",
            actual=candidate_stale_block,
        )
    )
    new_retry = critical.get("new_primary_idempotent_retry", {})
    gates.append(
        gate("new-primary-retry-idempotent", "Retry to new primary returns original GTID without new commit",
             new_retry.get("status") == "deduped"
             and new_retry.get("gtid") == CRITICAL_GTID
             and new_retry.get("new_gtid") is None,
             f"retry result={new_retry}", actual=new_retry)
    )
    final_read = critical.get("final_caught_up_read", {})
    gates.append(
        gate("caught-up-replica-read", "Eventually caught-up replica serves the same fresh balance",
             final_read.get("selected_node_id") == "replica-c" and final_read.get("balance_after") == 1_100,
             f"selected={final_read.get('selected_node_id')}, balance={final_read.get('balance_after')}",
             actual=final_read)
    )

    gates.extend(_memory_gates(result["memory"], "canonical"))
    canonical_rejections = sum(int(snapshot.get("rejections", 0)) for snapshot in result["memory"].values())
    gates.append(
        gate("canonical-capacity-backpressure-zero", "Canonical load stays inside all hard caps",
             canonical_rejections == 0,
             f"canonical capacity rejections={canonical_rejections}", actual=canonical_rejections, threshold=0)
    )

    gates.append(
        gate(
            "naive-control-reproduction",
            "Unsafe control plane reproduces all target pathologies",
            bool(naive.get("control_reproduction_ok")) and int(naive.get("pathology_count", 0)) >= 9,
            f"reproduced {naive.get('pathology_count')}/{naive.get('required_pathology_count')} pathologies",
            actual={"codes": naive.get("codes")},
        )
    )
    return gates


def evaluate_memory_pressure(pressure: dict[str, Any]) -> list[dict[str, Any]]:
    gates = [
        gate(
            "pressure-hard-caps-reproduce-overflow",
            "Every required bounded state rejects overflow",
            bool(pressure.get("cap_reproduction_ok")),
            "rejection resources: " + ", ".join(pressure.get("rejection_resources", [])),
            actual=pressure.get("rejection_resources"),
            threshold=pressure.get("expected_rejection_resources"),
        )
    ]
    gates.extend(_memory_gates(pressure["memory"], "pressure"))
    return gates


def build_report(
    canonical: dict[str, Any],
    pressure: dict[str, Any],
    canonical_gates: list[dict[str, Any]],
    pressure_gates: list[dict[str, Any]],
) -> dict[str, Any]:
    all_gates = canonical_gates + pressure_gates
    passed = sum(1 for item in all_gates if item["pass"])
    failed = [item["id"] for item in all_gates if not item["pass"]]
    verdict = "PASS" if not failed and canonical["ok"] else "FAIL"
    return {
        "project": "mysql-gtid-failover-validator",
        "verdict": verdict,
        "ok": verdict == "PASS",
        "gate_summary": {"total": len(all_gates), "passed": passed, "failed": len(failed), "failed_gate_ids": failed},
        "recovery_time_ms": canonical["recovery_time_ms"],
        "slo": canonical["scenario"].get("slo", {}),
        "performance": canonical["performance"],
        "canonical": {
            "violations": canonical["violations"],
            "timeline": canonical["timeline"]["timeline"],
            "critical": canonical["timeline"]["critical"],
            "memory": canonical["memory"],
        },
        "naive_control": {
            "control_reproduction_ok": canonical["naive_control"]["control_reproduction_ok"],
            "pathology_count": canonical["naive_control"]["pathology_count"],
            "required_pathology_count": canonical["naive_control"]["required_pathology_count"],
            "codes": canonical["naive_control"]["codes"],
            "pathologies": canonical["naive_control"]["pathologies"],
            "final_state": canonical["naive_control"]["final_state"],
        },
        "memory_pressure": {
            "cap_reproduction_ok": pressure["cap_reproduction_ok"],
            "expected_rejection_resources": pressure["expected_rejection_resources"],
            "rejection_resources": pressure["rejection_resources"],
            "cases": pressure["cases"],
            "memory": pressure["memory"],
        },
        "gates": all_gates,
    }


def write_json(path: str | Path, payload: dict[str, Any]) -> Path:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=False)
        handle.write("\n")
    return output_path


def run_acceptance(
    output_path: str | Path = DEFAULT_REPORT_PATH,
    summary_path: str | Path = DEFAULT_SUMMARY_PATH,
    trace_path: str | Path = DEFAULT_TRACE_PATH,
) -> dict[str, Any]:
    canonical = run_canonical(trace_path=trace_path)
    pressure = run_memory_pressure()
    canonical_gates = evaluate_canonical(canonical)
    pressure_gates = evaluate_memory_pressure(pressure)
    report = build_report(canonical, pressure, canonical_gates, pressure_gates)
    write_json(output_path, report)
    summary = {
        "project": report["project"],
        "verdict": report["verdict"],
        "ok": report["ok"],
        "gate_total": report["gate_summary"]["total"],
        "gate_passed": report["gate_summary"]["passed"],
        "gate_failed": report["gate_summary"]["failed"],
        "failed_gate_ids": report["gate_summary"]["failed_gate_ids"],
        "recovery_time_ms": report["recovery_time_ms"],
        "recovery_deadline_ms": report["slo"].get("recovery_deadline_ms", 8_000),
        "throughput_ratio": report["performance"]["throughput_ratio"],
        "p99_ratio": report["performance"]["p99_ratio"],
        "orders_throughput_ratio": report["performance"]["orders"]["throughput_ratio"],
        "orders_p99_ratio": report["performance"]["orders"]["p99_ratio"],
        "billing_throughput_ratio": report["performance"]["billing"]["throughput_ratio"],
        "billing_p99_ratio": report["performance"]["billing"]["p99_ratio"],
        "violation_count": len(report["canonical"]["violations"]),
        "naive_pathology_count": report["naive_control"]["pathology_count"],
        "memory_pressure_ok": report["memory_pressure"]["cap_reproduction_ok"],
        "report_path": str(Path(output_path).resolve()),
        "trace_path": str(Path(trace_path).resolve()),
    }
    write_json(summary_path, summary)
    trace = canonical.get("trace")
    if trace is not None and canonical.get("owns_trace"):
        trace.close()
    return report
