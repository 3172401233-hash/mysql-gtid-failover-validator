"""Relay logs and deterministic GTID applier."""

from __future__ import annotations

from typing import Any, Callable

from .bounded import BoundedMap, BoundedQueue
from .gtid import BoundedGTIDSet, GTID
from .models import CommitRecord, RelayEvent, RelayStatus
from .database import AccountLedger, IdempotencyStore


class RelayLog:
    def __init__(self, node_id: str, *, max_events: int, max_bytes: int) -> None:
        self.queue = BoundedQueue(f"relay-log:{node_id}", max_depth=max_events, max_bytes=max_bytes)

    def append(self, event: RelayEvent) -> RelayEvent:
        self.queue.push(event)
        return event

    def pop_left(self) -> RelayEvent:
        return self.queue.pop_left()

    def __len__(self) -> int:
        return len(self.queue)

    def discard(self, event: RelayEvent) -> bool:
        return self.queue.discard(event)

    def snapshot(self) -> dict[str, Any]:
        return self.queue.snapshot().to_dict()


class Applier:
    """Applies relay events in FIFO order and maintains executed GTID state."""

    def __init__(
        self,
        node_id: str,
        *,
        gtid_set: BoundedGTIDSet,
        relay_log: RelayLog,
        applied_state: BoundedMap,
        ledger: AccountLedger,
        idempotency: IdempotencyStore,
        trace: Callable[..., None] | None = None,
    ) -> None:
        self.node_id = node_id
        self.gtid_set = gtid_set
        self.relay_log = relay_log
        self.applied_state = applied_state
        self.ledger = ledger
        self.idempotency = idempotency
        self.trace = trace
        self.applied_count = 0
        self.duplicate_count = 0
        self.last_applied_at_ms: int | None = None

    def apply_event(self, event: RelayEvent, at_ms: int) -> RelayEvent:
        gtid = GTID.parse(event.gtid)
        if event.event_id in self.applied_state or self.gtid_set.contains(gtid):
            event.status = RelayStatus.SKIPPED_DUPLICATE
            event.applied_at_ms = at_ms
            self.duplicate_count += 1
            self.applied_state.put(
                event.event_id,
                {"event_id": event.event_id, "gtid": event.gtid, "status": event.status, "at_ms": at_ms},
            )
            self.relay_log.discard(event)
            if self.trace:
                self.trace("relay_duplicate_skipped", at_ms, node_id=self.node_id, gtid=event.gtid)
            return event

        balance = self.ledger.apply_commit(event.commit)
        self.idempotency.observe_commit(event.commit)
        self.gtid_set.add(gtid)
        event.status = RelayStatus.APPLIED
        event.applied_at_ms = at_ms
        self.applied_state.put(
            event.event_id,
            {
                "event_id": event.event_id,
                "gtid": event.gtid,
                "status": event.status,
                "applied_at_ms": at_ms,
                "balance_after": balance,
                "reconciled": event.reconciled,
            },
        )
        self.relay_log.discard(event)
        self.applied_count += 1
        self.last_applied_at_ms = at_ms
        if self.trace:
            self.trace(
                "relay_applied",
                at_ms,
                node_id=self.node_id,
                event_id=event.event_id,
                gtid=event.gtid,
                reconciled=event.reconciled,
                balance_after=balance,
            )
        return event

    def drain(self, at_ms: int, *, max_events: int | None = None) -> list[RelayEvent]:
        applied: list[RelayEvent] = []
        processed = 0
        while len(self.relay_log) and (max_events is None or processed < max_events):
            event = self.relay_log.queue.pop_left()
            applied.append(self.apply_event(event, at_ms + processed))
            processed += 1
        return applied

    def snapshot(self) -> dict[str, Any]:
        return {
            "applied_state": self.applied_state.snapshot().to_dict(),
            "applied_count": self.applied_count,
            "duplicate_count": self.duplicate_count,
            "last_applied_at_ms": self.last_applied_at_ms,
            "executed_gtid_set": self.gtid_set.snapshot(),
        }
