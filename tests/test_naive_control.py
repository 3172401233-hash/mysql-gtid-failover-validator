import unittest

from mysql_gtid_failover_validator.naive import run_naive_control


class NaiveControlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.control = run_naive_control()

    def test_all_target_pathologies_are_reproduced(self):
        self.assertTrue(self.control["control_reproduction_ok"])
        self.assertGreaterEqual(self.control["pathology_count"], 9)
        expected = {
            "PROMOTED_WITHOUT_CONFIRMED_GTID",
            "MULTIPLE_WRITERS_AFTER_OLD_RECOVERY",
            "STALE_READ_AFTER_COMMIT",
            "LAGGING_REPLICA_READ_WITHOUT_WATERMARK",
            "OLD_CONNECTION_COMMIT_AFTER_FAILOVER",
            "DUPLICATE_ORDER_COMMITTED_ON_DIFFERENT_NODES",
            "GTID_FORK",
            "CONFIRMED_GTID_PERMANENT_GAP",
            "READ_ROUTING_HAS_NO_SESSION_WATERMARK",
        }
        self.assertTrue(expected.issubset(set(self.control["codes"])))

    def test_naive_final_state_has_split_brain_and_fork(self):
        state = self.control["final_state"]
        self.assertEqual(state["writers"], ["old-a", "new-b"])
        self.assertIn("A:14", state["gtid_sets"]["old-a"])
        self.assertIn("B:1", state["gtid_sets"]["new-b"])
        self.assertNotIn("A:13", state["gtid_sets"]["new-b"])
        order_commits = [
            commit for commit in state["order_commits"] if commit["order_id"] == "ORD-80332"
        ]
        nodes = {commit["node_id"] for commit in order_commits}
        self.assertEqual(nodes, {"old-a", "new-b"})


if __name__ == "__main__":
    unittest.main()
