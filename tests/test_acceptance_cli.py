import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from mysql_gtid_failover_validator.acceptance import run_acceptance
from mysql_gtid_failover_validator.cli import main
from mysql_gtid_failover_validator.engine import run_memory_pressure


class AcceptanceAndCLITests(unittest.TestCase):
    def test_run_acceptance_writes_passing_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            report_path = tmp_path / "report.json"
            summary_path = tmp_path / "summary.json"
            trace_path = tmp_path / "trace.jsonl"
            report = run_acceptance(report_path, summary_path, trace_path)
            self.assertTrue(report["ok"])
            self.assertEqual(report["verdict"], "PASS")
            self.assertEqual(report["gate_summary"]["failed"], 0)
            self.assertTrue(report_path.exists())
            self.assertTrue(summary_path.exists())
            self.assertTrue(trace_path.exists())
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            self.assertEqual(summary["verdict"], "PASS")
            self.assertLessEqual(summary["recovery_time_ms"], 8_000)
            self.assertGreaterEqual(summary["throughput_ratio"], 0.75)
            self.assertLessEqual(summary["p99_ratio"], 1.20)
            trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
            self.assertGreater(len(trace_lines), 20)

    def test_cli_run_and_pressure_commands(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_report = Path(tmp) / "run.json"
            pressure_report = Path(tmp) / "pressure.json"
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                run_code = main(["run", "--report", str(run_report)])
                pressure_code = main(["pressure", "--output", str(pressure_report)])
            self.assertEqual(run_code, 0)
            self.assertEqual(pressure_code, 0)
            run_payload = json.loads(run_report.read_text(encoding="utf-8"))
            self.assertTrue(run_payload["ok"])
            pressure_payload = json.loads(pressure_report.read_text(encoding="utf-8"))
            self.assertTrue(pressure_payload["cap_reproduction_ok"])

    def test_pressure_engine_reports_caps(self):
        pressure = run_memory_pressure()
        self.assertTrue(pressure["cap_reproduction_ok"])
        self.assertIn("gtid_set", pressure["rejection_resources"])
        self.assertIn("waiting_transactions", pressure["rejection_resources"])


if __name__ == "__main__":
    unittest.main()
