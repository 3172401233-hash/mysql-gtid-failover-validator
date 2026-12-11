import unittest

from mysql_gtid_failover_validator.controller import (
    CRITICAL_GTID,
    CRITICAL_IDEMPOTENCY,
    CRITICAL_ORDER,
    NEW_UUID,
    OLD_UUID,
)
from mysql_gtid_failover_validator.engine import run_canonical, run_memory_pressure
from mysql_gtid_failover_validator.verifier import InvariantMonitor


class CanonicalControllerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.result = run_canonical()
        cls.system = cls.result["system"]
        cls.critical = cls.result["timeline"]["critical"]

    def test_canonical_run_passes_independent_audit(self):
        violations = InvariantMonitor(self.system).verify()
        self.assertEqual(violations, [])
        self.assertTrue(self.result["ok"])
        self.assertEqual(self.result["violations"], [])

    def test_recovery_meets_eight_second_deadline(self):
        self.assertEqual(self.result["recovery_time_ms"], 1_400)
        self.assertLessEqual(self.result["recovery_time_ms"], 8_000)

    def test_missing_confirmed_gtid_detected_and_reconciled_once(self):
        self.assertEqual(self.critical["missing_before_reconcile"], [CRITICAL_GTID])
        self.assertEqual(self.critical["reconciled_gtids"], [CRITICAL_GTID])
        new_b = self.system.groups["orders"].nodes["new-b"]
        self.assertTrue(new_b.gtid_set.contains(CRITICAL_GTID))
        self.assertEqual(new_b.idempotency.lookup(CRITICAL_IDEMPOTENCY)["gtid"], CRITICAL_GTID)

    def test_old_primary_fenced_and_does_not_allocate_new_gtid(self):
        old_a = self.system.groups["orders"].nodes["old-a"]
        self.assertFalse(old_a.writable)
        self.assertTrue(old_a.write_fence_active)
        self.assertEqual(old_a.local_sequence, 13)
        self.assertTrue(old_a.gtid_set.contains(f"{OLD_UUID}:13"))
        self.assertFalse(old_a.gtid_set.contains(f"{OLD_UUID}:14"))
        blocked = self.critical["old_connection_retry_blocked"]
        self.assertEqual(blocked["code"], "OLD_PRIMARY_FENCED")
        self.assertGreaterEqual(self.system.old_write_rejection_count, 1)

    def test_retry_to_new_primary_is_idempotent(self):
        retry = self.critical["new_primary_idempotent_retry"]
        self.assertEqual(retry["status"], "deduped")
        self.assertEqual(retry["gtid"], CRITICAL_GTID)
        self.assertIsNone(retry["new_gtid"])
        committed = [
            txn for txn in self.system.transactions.values()
            if hasattr(txn, "request") and txn.request.order_id == CRITICAL_ORDER
            and txn.state == "committed"
        ]
        self.assertEqual(len(committed), 1)
        self.assertEqual(committed[0].gtid, CRITICAL_GTID)

    def test_read_watermark_routes_to_fresh_nodes(self):
        fresh = self.critical["fresh_read"]
        self.assertEqual(fresh["selected_node_id"], "new-b")
        self.assertEqual(fresh["balance_after"], 1_100)
        stale = self.critical["stale_replica_read_blocked"]
        self.assertFalse(stale["accepted"])
        self.assertEqual(stale["code"], "REPLICA_BEHIND_WATERMARK")
        candidate_stale = self.critical["candidate_stale_read_blocked"]
        self.assertFalse(candidate_stale["accepted"])
        self.assertEqual(candidate_stale["code"], "REPLICA_BEHIND_WATERMARK")
        self.assertEqual(candidate_stale["node_id"], "new-b")
        final = self.critical["final_caught_up_read"]
        self.assertEqual(final["selected_node_id"], "replica-c")
        self.assertEqual(final["balance_after"], 1_100)

    def test_all_order_nodes_converge_to_same_gtid_set(self):
        group = self.system.groups["orders"]
        reference = group.primary.gtid_set
        self.assertEqual(group.primary_id, "new-b")
        for node_id in ("old-a", "new-b", "replica-c"):
            self.assertEqual(group.nodes[node_id].gtid_set, reference, node_id)
        self.assertTrue(reference.contains(f"{NEW_UUID}:16"))

    def test_only_one_writer_per_group(self):
        for group_id, group in self.system.groups.items():
            writers = group.writable_nodes()
            self.assertEqual(len(writers), 1, group_id)
            self.assertEqual(writers[0].role, "primary", group_id)

    def test_unaffected_billing_group_serves_traffic(self):
        unaffected = self.critical["unaffected_group"]
        self.assertEqual(unaffected["requests"], 180)
        self.assertEqual(unaffected["failures"], 0)
        billing = self.system.groups["billing"]
        self.assertEqual(len(billing.writable_nodes()), 1)
        self.assertEqual(billing.nodes["billing-replica-e"].gtid_set, billing.primary.gtid_set)

    def test_all_memory_snapshots_respect_hard_caps(self):
        for resource, snapshot in self.system.memory_snapshot().items():
            max_entries = snapshot.get("max_entries")
            peak_entries = snapshot.get("peak_entries", 0)
            max_bytes = snapshot.get("max_bytes")
            peak_bytes = snapshot.get("peak_bytes", 0)
            self.assertGreaterEqual(snapshot.get("bytes", 0), 0, resource)
            if max_entries is not None:
                self.assertLessEqual(peak_entries, max_entries, resource)
            if max_bytes is not None:
                self.assertLessEqual(peak_bytes, max_bytes, resource)

    def test_memory_pressure_reproduces_all_overflows(self):
        pressure = run_memory_pressure()
        self.assertTrue(pressure["cap_reproduction_ok"])
        for resource in pressure["expected_rejection_resources"]:
            self.assertIn(resource, pressure["rejection_resources"])
            snapshot = pressure["memory"][f"pressure:{resource}"]
            self.assertGreater(snapshot.get("rejections", 0), 0)


if __name__ == "__main__":
    unittest.main()
