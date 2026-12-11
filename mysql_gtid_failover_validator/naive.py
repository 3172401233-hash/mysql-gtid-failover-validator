"""Deliberately unsafe legacy GTID failover control plane."""

from __future__ import annotations

from typing import Any

from .models import Pathology


class NaiveGTIDFailoverControl:
    """Reproduces the exact split-brain and stale-read pathologies in the prompt."""

    def __init__(self) -> None:
        self.pathologies: list[Pathology] = []
        self.timeline: list[dict[str, Any]] = []
        self.writers: list[str] = ["old-a"]
        self.gtid_sets: dict[str, set[str]] = {
            "old-a": {f"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01:{i}" for i in range(1, 14)},
            "new-b": {f"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01:{i}" for i in range(1, 13)},
            "replica-c": {f"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01:{i}" for i in range(1, 11)},
        }
        self.balances = {"old-a": 1_100, "new-b": 1_000, "replica-c": 1_000}
        self.order_commits: list[dict[str, Any]] = [
            {"order_id": "ORD-80332", "node_id": "old-a", "gtid": "A:13", "at_ms": 990,
             "state": "client_acknowledged"}
        ]

    def add(self, code: str, title: str, at_ms: int, evidence: dict[str, Any]) -> None:
        self.pathologies.append(Pathology(code, title, at_ms, evidence))
        self.timeline.append({"at_ms": at_ms, "pathology": code, "title": title, "evidence": evidence})

    def run(self) -> dict[str, Any]:
        self.add(
            "PROMOTED_WITHOUT_CONFIRMED_GTID",
            "New primary promoted while missing acknowledged GTID A:13",
            1_100,
            {"candidate": "new-b", "missing": ["A:13"], "executed": "A:1-12", "confirmed": "A:13"},
        )
        self.writers.append("new-b")
        self.add(
            "MULTIPLE_WRITERS_AFTER_OLD_RECOVERY",
            "No epoch fence: recovered old primary and promoted replica are both writable",
            1_500,
            {"writers": self.writers, "epoch_fence": False},
        )
        self.add(
            "STALE_READ_AFTER_COMMIT",
            "Read-after-write is served by new primary before A:13 is applied",
            1_200,
            {"node_id": "new-b", "required_gtid": "A:13", "balance": self.balances["new-b"],
             "expected_balance": 1_100},
        )
        self.add(
            "LAGGING_REPLICA_READ_WITHOUT_WATERMARK",
            "Delayed relay applier replica returns old balance",
            1_250,
            {"node_id": "replica-c", "executed_gtid": "A:1-10", "balance": self.balances["replica-c"],
             "expected_balance": 1_100, "relay_backlog": ["A:11", "A:12"]},
        )

        self.order_commits.append(
            {"order_id": "ORD-80332", "node_id": "old-a", "gtid": "A:14", "at_ms": 1_900,
             "state": "retry_accepted_without_fence_or_idempotency"}
        )
        self.gtid_sets["old-a"].add("A:14")
        self.balances["old-a"] += 100
        self.add(
            "OLD_CONNECTION_COMMIT_AFTER_FAILOVER",
            "Old connection retry commits a new GTID on recovered old primary",
            1_900,
            {"connection": "conn-old-order:inc-1:epoch-1", "new_gtid": "A:14",
             "order_id": "ORD-80332", "balance": self.balances["old-a"]},
        )

        self.order_commits.append(
            {"order_id": "ORD-80332", "node_id": "new-b", "gtid": "B:1", "at_ms": 2_100,
             "state": "retry_accepted_without_global_idempotency"}
        )
        self.gtid_sets["new-b"].add("B:1")
        self.balances["new-b"] += 100
        self.add(
            "DUPLICATE_ORDER_COMMITTED_ON_DIFFERENT_NODES",
            "Same order is applied on old and new primaries with distinct GTIDs",
            2_100,
            {"order_id": "ORD-80332", "commits": self.order_commits,
             "old_balance": self.balances["old-a"], "new_balance": self.balances["new-b"]},
        )
        self.add(
            "GTID_FORK",
            "GTID sets diverge after independent retries",
            2_100,
            {"old_a_only": ["A:14"], "new_b_only": ["B:1"],
             "old_a_set": sorted(self.gtid_sets["old-a"]),
             "new_b_set": sorted(self.gtid_sets["new-b"])},
        )
        self.add(
            "CONFIRMED_GTID_PERMANENT_GAP",
            "New primary never receives the client-confirmed A:13",
            2_400,
            {"missing_on_new_b": ["A:13"], "authoritative_confirmed": ["A:13"]},
        )
        self.add(
            "READ_ROUTING_HAS_NO_SESSION_WATERMARK",
            "Read/write splitting routes by role only and can return older versions",
            2_450,
            {"route_rule": "role_only", "session_floor": None, "stale_reads": 2},
        )
        codes = [pathology.code for pathology in self.pathologies]
        required = {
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
        return {
            "control_reproduction_ok": required.issubset(set(codes)),
            "pathology_count": len(self.pathologies),
            "required_pathology_count": len(required),
            "codes": codes,
            "pathologies": [pathology.to_dict() for pathology in self.pathologies],
            "timeline": self.timeline,
            "final_state": {
                "writers": self.writers,
                "gtid_sets": {node: sorted(gtids) for node, gtids in self.gtid_sets.items()},
                "balances": self.balances,
                "order_commits": self.order_commits,
            },
        }


def run_naive_control() -> dict[str, Any]:
    return NaiveGTIDFailoverControl().run()
