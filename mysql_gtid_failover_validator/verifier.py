"""Independent invariant monitor for the safe GTID failover run."""

from __future__ import annotations

from typing import Any

from .controller import CRITICAL_GTID, CRITICAL_IDEMPOTENCY, CRITICAL_ORDER, NEW_UUID
from .models import TxnState, Violation


class InvariantMonitor:
    def __init__(self, system: Any) -> None:
        self.system = system
        self.violations: list[Violation] = []

    def add(
        self,
        code: str,
        message: str,
        *,
        at_ms: int | None = None,
        group_id: str | None = None,
        node_id: str | None = None,
        expected: Any = None,
        actual: Any = None,
    ) -> None:
        self.violations.append(
            Violation(code, message, at_ms=at_ms, group_id=group_id, node_id=node_id,
                       expected=expected, actual=actual)
        )

    def verify(self) -> list[Violation]:
        self._verify_single_writers()
        self._verify_orders_incident()
        self._verify_gtid_convergence()
        self._verify_authoritative_gtids()
        self._verify_exactly_once_orders()
        self._verify_read_freshness()
        self._verify_memory_bounds()
        self._verify_unaffected_group()
        return self.violations

    def _verify_single_writers(self) -> None:
        for group_id, group in self.system.groups.items():
            writers = group.writable_nodes()
            if len(writers) != 1 or writers[0].role != "primary":
                self.add(
                    "MULTIPLE_OR_ZERO_WRITERS",
                    f"group {group_id} must have exactly one writable primary after switch",
                    group_id=group_id,
                    expected=1,
                    actual=[node.node_id for node in writers],
                )

    def _verify_orders_incident(self) -> None:
        orders = self.system.groups["orders"]
        old_a = orders.nodes["old-a"]
        new_b = orders.nodes["new-b"]
        if not new_b.gtid_set.contains(CRITICAL_GTID):
            self.add("CONFIRMED_GTID_MISSING_NEW_PRIMARY", "new primary lacks acknowledged GTID",
                     group_id="orders", node_id="new-b", expected=CRITICAL_GTID,
                     actual=new_b.gtid_set.as_text())
        confirmed_record = self.system.confirmation_ledger.get(
            next(key for key, value in self.system.confirmation_ledger.items()
                 if isinstance(value, dict) and value.get("gtid") == CRITICAL_GTID)
        )
        if confirmed_record is None:
            self.add("CONFIRMATION_LEDGER_MISSING", "critical acknowledgement was not recorded",
                     group_id="orders", expected=CRITICAL_GTID)
        if new_b.idempotency.lookup(CRITICAL_IDEMPOTENCY) is None:
            self.add("IDEMPOTENCY_RECORD_MISSING_NEW_PRIMARY", "reconciled order key is absent on new primary",
                     group_id="orders", node_id="new-b", expected=CRITICAL_IDEMPOTENCY)
        if old_a.local_sequence > 13:
            self.add("OLD_PRIMARY_GENERATED_NEW_GTID", "fenced old primary allocated a new source GTID",
                     group_id="orders", node_id="old-a", expected=13, actual=old_a.local_sequence)
        if self.system.old_write_rejection_count < 1:
            self.add("OLD_PRIMARY_WRITE_NOT_BLOCKED", "old connection retry was not rejected after fence",
                     group_id="orders", node_id="old-a", expected="at least 1 rejection",
                     actual=self.system.old_write_rejection_count)
        if self.system.dedup_count < 1:
            self.add("IDEMPOTENT_RETRY_NOT_DEDUPED", "retry to new primary created a duplicate transaction",
                     group_id="orders", expected="deduped", actual=self.system.dedup_count)
        if self.system.recovery_time_ms is None or self.system.recovery_time_ms > 8_000:
            self.add("RECOVERY_DEADLINE_EXCEEDED", "failover did not complete within 8 seconds",
                     expected=8_000, actual=self.system.recovery_time_ms)

    def _verify_gtid_convergence(self) -> None:
        for group_id, group in self.system.groups.items():
            reference = group.primary.gtid_set
            for node_id, node in group.nodes.items():
                if node.gtid_set != reference:
                    self.add(
                        "GTID_SET_DIVERGENCE",
                        f"{node_id} GTID set differs from current primary {group.primary_id}",
                        group_id=group_id, node_id=node_id,
                        expected=reference.as_text(), actual=node.gtid_set.as_text(),
                    )
                for uuid, intervals in node.gtid_set.intervals().items():
                    if intervals != [(1, max(right for _, right in intervals))]:
                        self.add(
                            "GTID_PERMANENT_GAP",
                            f"{node_id} has non-contiguous GTID intervals for {uuid}",
                            group_id=group_id, node_id=node_id,
                            expected=[(1, max(r for _, r in intervals))], actual=intervals,
                        )

    def _verify_authoritative_gtids(self) -> None:
        for group_id, group in self.system.groups.items():
            authoritative: set[str] = set()
            for node in group.nodes.values():
                for key, record in node.binlog.items():
                    if hasattr(record, "gtid"):
                        authoritative.add(record.gtid)
                        authoritative.add(key)
            for node in group.nodes.values():
                for gtid_text in node.gtid_set.as_text().split(","):
                    if not gtid_text:
                        continue
                    uuid, interval_text = gtid_text.split(":", 1)
                    for part in interval_text.split(":"):
                        if "-" in part:
                            left, right = map(int, part.split("-", 1))
                            sequences = range(left, right + 1)
                        else:
                            sequences = [int(part)]
                        for sequence in sequences:
                            gtid = f"{uuid}:{sequence}"
                            if gtid not in authoritative:
                                self.add("UNEXPLAINED_GTID", "GTID exists in a set but not in any authoritative binlog",
                                         group_id=group_id, node_id=node.node_id, expected=authoritative, actual=gtid)

    def _verify_exactly_once_orders(self) -> None:
        committed_for_order = [
            txn for txn in self.system.transactions.values()
            if hasattr(txn, "request") and txn.request.order_id == CRITICAL_ORDER
            and txn.state in {TxnState.COMMITTED, TxnState.RECOVERED_COMMITTED}
        ]
        if len(committed_for_order) != 1 or committed_for_order[0].gtid != CRITICAL_GTID:
            self.add("DUPLICATE_ORDER_COMMIT", "critical order has more than one committed transaction",
                     group_id="orders", expected=[CRITICAL_GTID],
                     actual=[{"txn_id": txn.txn_id, "gtid": txn.gtid, "state": txn.state}
                             for txn in committed_for_order])
        for node_id in ("old-a", "new-b", "replica-c"):
            node = self.system.groups["orders"].nodes[node_id]
            applied = node.ledger.applied_orders.get(CRITICAL_ORDER)
            if not applied or applied.get("gtid") != CRITICAL_GTID:
                self.add("ORDER_EFFECT_NOT_EXACTLY_ONCE", f"{node_id} did not apply critical order as {CRITICAL_GTID}",
                         group_id="orders", node_id=node_id, expected={"gtid": CRITICAL_GTID}, actual=applied)
            idempotent = node.idempotency.lookup(CRITICAL_IDEMPOTENCY)
            if not idempotent or idempotent.get("gtid") != CRITICAL_GTID:
                self.add("ORDER_IDEMPOTENCY_MISMATCH", f"{node_id} has wrong idempotency result",
                         group_id="orders", node_id=node_id, expected=CRITICAL_GTID, actual=idempotent)

    def _verify_read_freshness(self) -> None:
        first = self.system.read_observations.get("READ-AFTER-WRITE-001")
        if not first or first.get("selected_node_id") != "new-b" or first.get("balance_after") != 1_100:
            self.add("POST_COMMIT_READ_STALE", "read-after-write did not return reconciled balance",
                     group_id="orders", expected={"node": "new-b", "balance": 1_100}, actual=first)
        final = self.system.read_observations.get("READ-FINAL-C-001")
        if not final or final.get("selected_node_id") != "replica-c" or final.get("balance_after") != 1_100:
            self.add("CAUGHT_UP_REPLICA_READ_INVALID", "final read from caught-up replica returned wrong value",
                     group_id="orders", expected={"node": "replica-c", "balance": 1_100}, actual=final)
        blocked = self.system.blocked_events.get("READ-STALE-C-001")
        if not blocked or blocked.get("code") != "REPLICA_BEHIND_WATERMARK":
            self.add("STALE_REPLICA_READ_NOT_BLOCKED", "laggard direct read was not rejected",
                     group_id="orders", node_id="replica-c", expected="REPLICA_BEHIND_WATERMARK", actual=blocked)

    def _verify_memory_bounds(self) -> None:
        for resource, snapshot in self.system.memory_snapshot().items():
            max_entries = snapshot.get("max_entries")
            peak_entries = snapshot.get("peak_entries", 0)
            max_bytes = snapshot.get("max_bytes")
            peak_bytes = snapshot.get("peak_bytes", 0)
            if max_entries is not None and peak_entries > max_entries:
                self.add("MEMORY_ENTRY_CAP_BREACH", f"{resource} exceeded entry cap",
                         expected=max_entries, actual=peak_entries)
            if max_bytes is not None and peak_bytes > max_bytes:
                self.add("MEMORY_BYTE_CAP_BREACH", f"{resource} exceeded byte cap",
                         expected=max_bytes, actual=peak_bytes)

    def _verify_unaffected_group(self) -> None:
        result = self.system.critical.get("unaffected_group", {})
        if result.get("failures") != 0 or result.get("requests") != 180:
            self.add("UNAFFECTED_GROUP_DEGRADED", "billing group did not serve its deterministic traffic",
                     group_id="billing", expected={"requests": 180, "failures": 0}, actual=result)
