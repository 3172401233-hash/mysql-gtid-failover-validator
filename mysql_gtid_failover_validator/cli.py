"""Command-line interface for the GTID failover validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import (
    DEFAULT_REPORT_PATH,
    DEFAULT_SUMMARY_PATH,
    DEFAULT_TRACE_PATH,
    run_acceptance,
)
from .engine import run_canonical, run_memory_pressure


def _print_summary(report: dict) -> None:
    summary = report.get("gate_summary", {})
    print(f"Verdict: {report.get('verdict')}")
    print(
        f"Gates: {summary.get('passed', 0)}/{summary.get('total', 0)} passed"
        + (f"; failed={summary.get('failed_gate_ids')}" if summary.get("failed") else "")
    )
    print(f"Recovery: {report.get('recovery_time_ms')} ms (deadline 8000 ms)")
    performance = report.get("performance", {})
    print(
        "SLO ratios: "
        f"throughput={performance.get('throughput_ratio')} (>=0.75), "
        f"P99={performance.get('p99_ratio')} (<=1.20)"
    )
    naive = report.get("naive_control", {})
    print(f"Naive pathologies reproduced: {naive.get('pathology_count')}")
    print(f"Report: {DEFAULT_REPORT_PATH}")


def _command_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(
        output_path=args.output,
        summary_path=args.summary,
        trace_path=args.trace,
    )
    _print_summary(report)
    return 0 if report.get("ok") else 1


def _command_run(args: argparse.Namespace) -> int:
    result = run_canonical(scenario=args.scenario, trace_path=args.trace)
    payload = {
        "ok": result["ok"],
        "recovery_time_ms": result["recovery_time_ms"],
        "violations": result["violations"],
        "performance": result["performance"],
        "critical": result["timeline"]["critical"],
        "naive_control": {
            "control_reproduction_ok": result["naive_control"]["control_reproduction_ok"],
            "pathology_count": result["naive_control"]["pathology_count"],
            "codes": result["naive_control"]["codes"],
        },
    }
    if args.report:
        output = Path(args.report)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    trace = result.get("trace")
    if result.get("owns_trace") and trace is not None:
        trace.close()
    return 0 if result["ok"] and not result["violations"] else 1


def _command_pressure(args: argparse.Namespace) -> int:
    pressure = run_memory_pressure()
    payload = {
        "cap_reproduction_ok": pressure["cap_reproduction_ok"],
        "rejection_resources": pressure["rejection_resources"],
        "expected_rejection_resources": pressure["expected_rejection_resources"],
        "memory": pressure["memory"],
    }
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if pressure["cap_reproduction_ok"] else 1


def _command_demo(args: argparse.Namespace) -> int:
    report = run_acceptance()
    _print_summary(report)
    return 0 if report.get("ok") else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mysql-gtid-failover-validator",
        description="Deterministic MySQL GTID failover safety and SLO validator",
    )
    subparsers = parser.add_subparsers(dest="command")

    acceptance = subparsers.add_parser("acceptance", help="Run all gates and write artifacts")
    acceptance.add_argument("--output", default=str(DEFAULT_REPORT_PATH))
    acceptance.add_argument("--summary", default=str(DEFAULT_SUMMARY_PATH))
    acceptance.add_argument("--trace", default=str(DEFAULT_TRACE_PATH))
    acceptance.set_defaults(func=_command_acceptance)

    run = subparsers.add_parser("run", help="Run the canonical scenario")
    run.add_argument("--scenario", default=None)
    run.add_argument("--report", default=None)
    run.add_argument("--trace", default=None)
    run.set_defaults(func=_command_run)

    pressure = subparsers.add_parser("pressure", help="Run bounded-memory pressure cases")
    pressure.add_argument("--output", default=None)
    pressure.set_defaults(func=_command_pressure)

    demo = subparsers.add_parser("demo", help="Run acceptance and print a concise summary")
    demo.set_defaults(func=_command_demo)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        args = parser.parse_args(["acceptance"] + list(sys.argv[1:]))
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
