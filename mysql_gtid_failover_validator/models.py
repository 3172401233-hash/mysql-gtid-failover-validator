"""Plain domain models for the GTID failover simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class NodeRole:
    PRIMARY = "primary"
    REPLICA = "replica"
    FENCED = "fenced"


class NodeState:
    ONLINE = "online"
    HEALTHY = "healthy"
    CATCHING_UP = "catching_up"
    FAILED = "failed"
    RECOVERING = "recovering"
    FENCED_READ_ONLY = "fenced_read_only"
    READ_ONLY_REPLICA = "read_only_replica"


class ConnectionState:
    OPEN = "open"
    ACTIVE_TXN = "active_txn"
    FENCED = "fenced"
    CLOSED = "closed"


class TxnState:
    ACTIVE = "active"
    COMMITTING = "committing"
    COMMITTED = "committed"
    RECOVERED_COMMITTED = "recovered_committed"
    ROLLED_BACK = "rolled_back"
    REJECTED = "rejected"
    DEDUPED = "deduped"


class RelayStatus:
    PENDING = "pending"
    APPLIED = "applied"
    SKIPPED_DUPLICATE = "skipped_duplicate"
    REJECTED = "rejected"


class WaitKind:
    GTID_DRAIN = "gtid_drain"
    CONFIRMED_RECONCILE = "confirmed_reconcile"
    READ_WATERMARK = "read_watermark"
    RECONNECT = "reconnect"
    APPLIER_BACKLOG = "applier_backlog"


@dataclass
class WriteRequest:
    order_id: str
    idempotency_key: str
    account_id: str
    amount: int
    client_id: str = "app-order-service"
    attempt: int = 1
    required_gtid: str | None = None
    session_floor_gtid: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Transaction:
    txn_id: str
    request: WriteRequest
    connection_id: str
    node_id: str
    epoch: int
    created_at_ms: int
    state: str = TxnState.ACTIVE
    gtid: str | None = None
    committed_at_ms: int | None = None
    acknowledged_at_ms: int | None = None
    reconciled: bool = False
    duplicate_of: str | None = None
    rejection_code: str | None = None
    application_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.txn_id,
            "order_id": self.request.order_id,
            "idempotency_key": self.request.idempotency_key,
            "account_id": self.request.account_id,
            "amount": self.request.amount,
            "client_id": self.request.client_id,
            "attempt": self.request.attempt,
            "connection_id": self.connection_id,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "created_at_ms": self.created_at_ms,
            "state": self.state,
            "gtid": self.gtid,
            "committed_at_ms": self.committed_at_ms,
            "acknowledged_at_ms": self.acknowledged_at_ms,
            "reconciled": self.reconciled,
            "duplicate_of": self.duplicate_of,
            "rejection_code": self.rejection_code,
            "application_count": self.application_count,
        }


@dataclass
class Connection:
    connection_id: str
    node_id: str
    epoch: int
    incarnation: int
    created_at_ms: int
    state: str = ConnectionState.OPEN
    active_txn_id: str | None = None
    fenced_at_ms: int | None = None
    closed_at_ms: int | None = None

    @property
    def token(self) -> str:
        return f"{self.node_id}:{self.connection_id}:inc-{self.incarnation}:epoch-{self.epoch}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "connection_id": self.connection_id,
            "token": self.token,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "incarnation": self.incarnation,
            "created_at_ms": self.created_at_ms,
            "state": self.state,
            "active_txn_id": self.active_txn_id,
            "fenced_at_ms": self.fenced_at_ms,
            "closed_at_ms": self.closed_at_ms,
        }


@dataclass
class CommitRecord:
    gtid: str
    txn_id: str
    idempotency_key: str
    order_id: str
    account_id: str
    amount: int
    node_id: str
    committed_at_ms: int
    client_acknowledged: bool = False
    acknowledged_at_ms: int | None = None
    reconciled_from: str | None = None

    def payload(self) -> dict[str, Any]:
        return {
            "gtid": self.gtid,
            "txn_id": self.txn_id,
            "idempotency_key": self.idempotency_key,
            "order_id": self.order_id,
            "account_id": self.account_id,
            "amount": self.amount,
            "node_id": self.node_id,
            "committed_at_ms": self.committed_at_ms,
            "client_acknowledged": self.client_acknowledged,
            "acknowledged_at_ms": self.acknowledged_at_ms,
            "reconciled_from": self.reconciled_from,
        }

    def to_dict(self) -> dict[str, Any]:
        return self.payload()


@dataclass
class RelayEvent:
    event_id: str
    gtid: str
    commit: CommitRecord
    source_node_id: str
    created_at_ms: int
    fetched_at_ms: int | None = None
    applied_at_ms: int | None = None
    status: str = RelayStatus.PENDING
    reconciled: bool = False

    def estimated_size(self) -> int:
        from .bounded import estimate_bytes

        return estimate_bytes(self.payload_dict())

    def payload_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "gtid": self.gtid,
            "commit": self.commit.to_dict(),
            "source_node_id": self.source_node_id,
            "created_at_ms": self.created_at_ms,
            "fetched_at_ms": self.fetched_at_ms,
            "applied_at_ms": self.applied_at_ms,
            "status": self.status,
            "reconciled": self.reconciled,
        }

    def to_dict(self) -> dict[str, Any]:
        return self.payload_dict()


@dataclass
class WaitTicket:
    ticket_id: str
    kind: str
    resource_key: str
    created_at_ms: int
    deadline_ms: int
    status: str = "waiting"
    resolved_at_ms: int | None = None
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class ReadRequest:
    request_id: str
    account_id: str
    at_ms: int
    required_gtid: str | None = None
    consistency: str = "read_after_write"
    preferred_node_id: str | None = None


@dataclass
class ReadObservation:
    request_id: str
    account_id: str
    at_ms: int
    required_gtid: str | None
    selected_node_id: str
    selected_role: str
    balance_after: int
    gtid_set_text: str
    route_reason: str
    accepted: bool

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Violation:
    code: str
    message: str
    at_ms: int | None = None
    group_id: str | None = None
    node_id: str | None = None
    expected: Any = None
    actual: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "at_ms": self.at_ms,
            "group_id": self.group_id,
            "node_id": self.node_id,
            "expected": self.expected,
            "actual": self.actual,
        }


@dataclass
class Pathology:
    code: str
    title: str
    at_ms: int
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "title": self.title, "at_ms": self.at_ms, "evidence": self.evidence}
