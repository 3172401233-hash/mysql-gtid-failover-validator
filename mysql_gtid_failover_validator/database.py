"""Bounded account ledger and idempotency records."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .bounded import BoundedMap
from .models import CommitRecord


class AccountLedger:
    """In-memory balance table whose row count and serialized size are capped."""

    def __init__(self, name: str, *, max_accounts: int = 4_096, max_bytes: int = 256 * 1024) -> None:
        self.accounts = BoundedMap(f"accounts:{name}", max_entries=max_accounts, max_bytes=max_bytes)
        self.applied_orders = BoundedMap(f"applied-orders:{name}", max_entries=max_accounts * 4, max_bytes=max_bytes)

    def seed(self, account_id: str, balance: int) -> None:
        self.accounts.put(account_id, int(balance))

    def balance(self, account_id: str) -> int:
        return int(self.accounts.get(account_id, 0))

    def apply_commit(self, record: CommitRecord) -> int:
        """Apply a commit exactly once per GTID/order effect at storage layer."""
        if record.order_id in self.applied_orders:
            existing = self.applied_orders[record.order_id]
            if existing.get("gtid") == record.gtid:
                return self.balance(record.account_id)
            raise RuntimeError(
                f"order {record.order_id} already applied as {existing.get('gtid')} "
                f"but replay reached {record.gtid}"
            )
        new_balance = self.balance(record.account_id) + int(record.amount)
        self.accounts.put(record.account_id, new_balance)
        self.applied_orders.put(
            record.order_id,
            {"gtid": record.gtid, "account_id": record.account_id, "amount": record.amount},
        )
        return new_balance

    def snapshot(self) -> dict[str, Any]:
        return {
            "accounts": self.accounts.snapshot().to_dict(),
            "applied_orders": self.applied_orders.snapshot().to_dict(),
        }


class IdempotencyStore:
    """Durable-looking per-node idempotency table replicated with GTID events."""

    def __init__(self, node_id: str, *, max_keys: int = 4_096, max_bytes: int = 256 * 1024) -> None:
        self.records = BoundedMap(f"idempotency:{node_id}", max_entries=max_keys, max_bytes=max_bytes)

    def lookup(self, key: str) -> dict[str, Any] | None:
        value = self.records.get(key)
        return dict(value) if value is not None else None

    def observe_commit(self, record: CommitRecord) -> dict[str, Any]:
        existing = self.lookup(record.idempotency_key)
        if existing is not None:
            return existing
        value = {
            "idempotency_key": record.idempotency_key,
            "order_id": record.order_id,
            "gtid": record.gtid,
            "state": "committed",
            "account_id": record.account_id,
            "amount": record.amount,
            "node_id": record.node_id,
            "committed_at_ms": record.committed_at_ms,
        }
        self.records.put(record.idempotency_key, value)
        return value

    def snapshot(self) -> dict[str, Any]:
        return self.records.snapshot().to_dict()
