import unittest

from mysql_gtid_failover_validator.errors import RoutingError
from mysql_gtid_failover_validator.models import CommitRecord, ReadRequest, RelayEvent, RelayStatus
from mysql_gtid_failover_validator.topology import MySQLNode, NodeLimits, ReplicationGroup


def make_node(node_id, uuid, role="replica", state="catching_up", **limits):
    return MySQLNode(
        node_id, "group-a", server_uuid=uuid, role=role, state=state,
        limits=NodeLimits(**limits),
    )


class TopologyTests(unittest.TestCase):
    def test_fence_promote_and_single_writer(self):
        group = ReplicationGroup("orders")
        old = make_node("old-a", "11111111-1111-1111-1111-111111111111", role="primary", state="online")
        new = make_node("new-b", "22222222-2222-2222-2222-222222222222")
        group.add_node(old, is_primary=True)
        group.add_node(new)
        conn = type("Conn", (), {"connection_id": "c1", "state": "open", "fenced_at_ms": None})()
        old.connections.put("c1", conn)

        group.fence_node("old-a", 2, 1_100, reason="test")
        self.assertFalse(old.writable)
        self.assertEqual(old.state, "fenced_read_only")
        self.assertEqual(conn.state, "fenced")

        group.promote("new-b", 2, 2_400, reason="ready")
        group.assert_single_writer()
        self.assertEqual(group.primary_id, "new-b")
        self.assertTrue(new.writable and new.role == "primary")
        self.assertFalse(old.writable)

    def test_read_route_requires_gtid_watermark(self):
        group = ReplicationGroup("orders")
        old = make_node("old-a", "11111111-1111-1111-1111-111111111111", role="primary", state="online")
        fresh = make_node("fresh-b", "22222222-2222-2222-2222-222222222222", role="replica", state="healthy")
        stale = make_node("stale-c", "33333333-3333-3333-3333-333333333333")
        group.add_node(old, is_primary=True)
        group.add_node(fresh)
        group.add_node(stale)
        fresh.gtid_set.add("11111111-1111-1111-1111-111111111111:13")
        old.gtid_set.add("11111111-1111-1111-1111-111111111111:13")

        request = ReadRequest("r1", "acct", 10, required_gtid="11111111-1111-1111-1111-111111111111:13")
        decision = group.route_read(request)
        self.assertEqual(decision.node_id, "fresh-b")

        stale_request = ReadRequest("r2", "acct", 11,
                                    required_gtid="11111111-1111-1111-1111-111111111111:99")
        with self.assertRaises(RoutingError):
            group.route_read(stale_request)

    def test_fenced_node_is_not_read_candidate(self):
        group = ReplicationGroup("orders")
        old = make_node("old-a", "11111111-1111-1111-1111-111111111111", role="primary", state="online")
        group.add_node(old, is_primary=True)
        old.gtid_set.add("11111111-1111-1111-1111-111111111111:1")
        group.fence_node("old-a", 2, 1, reason="fence")
        request = ReadRequest("r", "acct", 2, required_gtid="11111111-1111-1111-1111-111111111111:1")
        with self.assertRaises(RoutingError):
            group.route_read(request)


class ApplierTests(unittest.TestCase):
    def test_apply_commit_once_and_skip_duplicate(self):
        node = make_node("replica-c", "33333333-3333-3333-3333-333333333333")
        node.ledger.seed("acct-1", 1_000)
        record = CommitRecord(
            gtid="11111111-1111-1111-1111-111111111111:13",
            txn_id="tx-1", idempotency_key="idem-1", order_id="ORD-1",
            account_id="acct-1", amount=100, node_id="old-a", committed_at_ms=1,
        )
        event = RelayEvent("evt-1", record.gtid, record, "old-a", 1)
        node.relay_log.append(event)
        applied = node.applier.apply_event(event, 2)
        self.assertEqual(applied.status, RelayStatus.APPLIED)
        self.assertEqual(node.ledger.balance("acct-1"), 1_100)
        self.assertTrue(node.gtid_set.contains(record.gtid))
        self.assertEqual(len(node.relay_log), 0)

        duplicate = RelayEvent("evt-1-dup", record.gtid, record, "old-a", 1)
        result = node.applier.apply_event(duplicate, 3)
        self.assertEqual(result.status, RelayStatus.SKIPPED_DUPLICATE)
        self.assertEqual(node.ledger.balance("acct-1"), 1_100)

    def test_relay_log_hard_cap(self):
        node = make_node("replica-c", "33333333-3333-3333-3333-333333333333", relay_events=1)
        record = CommitRecord(
            gtid="uuid:1", txn_id="t1", idempotency_key="k1", order_id="o1",
            account_id="a", amount=1, node_id="old", committed_at_ms=1,
        )
        node.relay_log.append(RelayEvent("e1", "uuid:1", record, "old", 1))
        with self.assertRaises(Exception):
            node.relay_log.append(RelayEvent("e2", "uuid:2", record, "old", 2))


if __name__ == "__main__":
    unittest.main()
