"""Replication topology, monotonic epochs, fencing, and freshness routing."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .bounded import BoundedMap
from .database import AccountLedger, IdempotencyStore
from .errors import RoutingError
from .gtid import BoundedGTIDSet, GTID
from .models import NodeRole, NodeState, ReadRequest
from .replication import Applier, RelayLog


@dataclass
class NodeLimits:
    gtid_intervals: int = 4_096
    gtid_sequences: int = 1_000_000
    gtid_bytes: int = 262_144
    relay_events: int = 4_096
    relay_bytes: int = 262_144
    applier_entries: int = 4_096
    applier_bytes: int = 262_144
    connections: int = 256
    connection_bytes: int = 65_536
    binlog_entries: int = 4_096
    binlog_bytes: int = 524_288
    idempotency_keys: int = 4_096
    idempotency_bytes: int = 262_144
    accounts: int = 4_096
    account_bytes: int = 131_072


class MySQLNode:
    def __init__(
        self,
        node_id: str,
        group_id: str,
        *,
        server_uuid: str,
        role: str,
        state: str,
        limits: NodeLimits,
        trace=None,
    ) -> None:
        self.node_id = node_id
        self.group_id = group_id
        self.server_uuid = server_uuid
        self.role = role
        self.state = state
        self.writable = role == NodeRole.PRIMARY and state == NodeState.ONLINE
        self.limits = limits
        self.trace = trace
        self.epoch = 1
        self.fence_epoch = 0
        self.write_fence_active = False
        self.local_sequence = 0
        self.gtid_set = BoundedGTIDSet(
            f"gtid:{node_id}",
            max_intervals=limits.gtid_intervals,
            max_sequences=limits.gtid_sequences,
            max_bytes=limits.gtid_bytes,
        )
        self.relay_log = RelayLog(node_id, max_events=limits.relay_events, max_bytes=limits.relay_bytes)
        self.applied_state = BoundedMap(
            f"applier-state:{node_id}",
            max_entries=limits.applier_entries,
            max_bytes=limits.applier_bytes,
        )
        self.ledger = AccountLedger(node_id, max_accounts=limits.accounts, max_bytes=limits.account_bytes)
        self.idempotency = IdempotencyStore(node_id, max_keys=limits.idempotency_keys, max_bytes=limits.idempotency_bytes)
        self.binlog = BoundedMap(f"binlog:{node_id}", max_entries=limits.binlog_entries, max_bytes=limits.binlog_bytes)
        self.connections = BoundedMap(
            f"connections:{node_id}",
            max_entries=limits.connections,
            max_bytes=limits.connection_bytes,
        )
        self.applier = Applier(
            node_id,
            gtid_set=self.gtid_set,
            relay_log=self.relay_log,
            applied_state=self.applied_state,
            ledger=self.ledger,
            idempotency=self.idempotency,
            trace=trace,
        )

    def own_gtid(self, sequence: int | None = None) -> str:
        sequence = self.local_sequence + 1 if sequence is None else sequence
        return f"{self.server_uuid}:{sequence}"

    def allocate_own_gtid(self) -> str:
        candidate = self.own_gtid()
        self.gtid_set.add(GTID.parse(candidate))
        self.local_sequence += 1
        return candidate

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "gtid_set": self.gtid_set.snapshot(),
            "relay_log": self.relay_log.snapshot(),
            "applier": self.applier.snapshot(),
            "ledger": self.ledger.snapshot(),
            "idempotency": self.idempotency.snapshot(),
            "binlog": self.binlog.snapshot().to_dict(),
            "connections": self.connections.snapshot().to_dict(),
        }


@dataclass
class RouteDecision:
    node_id: str
    role: str
    reason: str
    required_gtid: str | None
    candidates_considered: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role,
            "reason": self.reason,
            "required_gtid": self.required_gtid,
            "candidates_considered": self.candidates_considered,
        }


class ReplicationGroup:
    def __init__(self, group_id: str, *, epoch: int = 1) -> None:
        self.group_id = group_id
        self.nodes: dict[str, MySQLNode] = {}
        self.primary_id: str | None = None
        self.epoch = epoch

    def add_node(self, node: MySQLNode, *, is_primary: bool = False) -> MySQLNode:
        self.nodes[node.node_id] = node
        node.epoch = self.epoch
        if is_primary:
            self.primary_id = node.node_id
            node.role = NodeRole.PRIMARY
            node.writable = True
            node.state = NodeState.ONLINE
        return node

    @property
    def primary(self) -> MySQLNode:
        if self.primary_id is None:
            raise RoutingError("NO_PRIMARY", f"group {self.group_id} has no primary")
        return self.nodes[self.primary_id]

    def writable_nodes(self) -> list[MySQLNode]:
        return [node for node in self.nodes.values() if node.writable]

    def mark_failed(self, node_id: str, at_ms: int) -> MySQLNode:
        node = self.nodes[node_id]
        node.state = NodeState.FAILED
        node.writable = False
        if node.trace:
            node.trace("node_failed", at_ms, group_id=self.group_id, node_id=node_id)
        return node

    def fence_node(self, node_id: str, epoch: int, at_ms: int, *, reason: str) -> MySQLNode:
        node = self.nodes[node_id]
        node.fence_epoch = epoch
        node.write_fence_active = True
        node.writable = False
        if node.state != NodeState.FAILED:
            node.state = NodeState.FENCED_READ_ONLY
        if node.trace:
            node.trace(
                "node_fenced",
                at_ms,
                group_id=self.group_id,
                node_id=node_id,
                epoch=epoch,
                reason=reason,
            )
        for connection in node.connections.values():
            if getattr(connection, "fenced_at_ms", None) is None:
                connection.state = "fenced"
                connection.fenced_at_ms = at_ms
        return node

    def recover_fenced_node(self, node_id: str, at_ms: int) -> MySQLNode:
        node = self.nodes[node_id]
        node.state = NodeState.FENCED_READ_ONLY if node.write_fence_active else NodeState.HEALTHY
        node.writable = False
        if node.trace:
            node.trace(
                "node_recovered_under_fence",
                at_ms,
                group_id=self.group_id,
                node_id=node_id,
                fence_epoch=node.fence_epoch,
                writable=node.writable,
            )
        return node

    def promote(self, candidate_id: str, epoch: int, at_ms: int, *, reason: str) -> MySQLNode:
        candidate = self.nodes[candidate_id]
        self.epoch = epoch
        for node in self.nodes.values():
            node.epoch = epoch
            if node.node_id != candidate_id:
                node.writable = False
                if node.role == NodeRole.PRIMARY:
                    node.role = NodeRole.REPLICA
                if node.state == NodeState.ONLINE and not node.write_fence_active:
                    node.state = NodeState.READ_ONLY_REPLICA
        candidate.role = NodeRole.PRIMARY
        candidate.state = NodeState.ONLINE
        candidate.writable = True
        candidate.epoch = epoch
        self.primary_id = candidate_id
        if candidate.trace:
            candidate.trace(
                "primary_promoted",
                at_ms,
                group_id=self.group_id,
                node_id=candidate_id,
                epoch=epoch,
                reason=reason,
                gtid_set=candidate.gtid_set.as_text(),
            )
        return candidate

    def reconfigure_as_read_only_replica(self, node_id: str, at_ms: int) -> MySQLNode:
        node = self.nodes[node_id]
        node.role = NodeRole.REPLICA
        node.state = NodeState.READ_ONLY_REPLICA
        node.writable = False
        node.write_fence_active = True
        if node.trace:
            node.trace("old_primary_reconfigured_read_only", at_ms, group_id=self.group_id, node_id=node_id)
        return node

    def assert_single_writer(self) -> None:
        writers = self.writable_nodes()
        if len(writers) != 1 or writers[0].role != NodeRole.PRIMARY:
            raise RoutingError(
                "MULTIPLE_OR_ZERO_WRITERS",
                f"group {self.group_id} has {len(writers)} writable nodes",
                details={"writers": [node.node_id for node in writers], "epoch": self.epoch},
            )

    def route_read(self, request: ReadRequest) -> RouteDecision:
        required = request.required_gtid
        considered: list[dict[str, Any]] = []
        eligible: list[MySQLNode] = []
        for node in self.nodes.values():
            has_floor = True
            if required:
                has_floor = node.gtid_set.contains(GTID.parse(required))
            reasons = []
            if node.state in {
                NodeState.FAILED,
                NodeState.RECOVERING,
                NodeState.FENCED_READ_ONLY,
            }:
                reasons.append(node.state)
            if not has_floor:
                reasons.append(f"missing_gtid:{required}")
            considered.append(
                {
                    "node_id": node.node_id,
                    "role": node.role,
                    "state": node.state,
                    "writable": node.writable,
                    "gtid_set": node.gtid_set.as_text(),
                    "eligible": not reasons,
                    "reject_reasons": reasons,
                }
            )
            if not reasons:
                eligible.append(node)
        if not eligible:
            raise RoutingError(
                "NO_FRESH_READ_REPLICA",
                f"no node satisfies read floor {required}",
                details={"request_id": request.request_id, "candidates": considered},
            )
        replicas = [node for node in eligible if node.role == NodeRole.REPLICA]
        chosen_pool = replicas or eligible
        chosen = sorted(chosen_pool, key=lambda node: (0 if node.role == NodeRole.REPLICA else 1, node.node_id))[0]
        reason = "caught_up_replica" if chosen.role == NodeRole.REPLICA else "current_primary_fresh"
        if request.preferred_node_id and request.preferred_node_id != chosen.node_id:
            preferred = self.nodes[request.preferred_node_id]
            if preferred in eligible:
                chosen = preferred
                reason = "preferred_fresh_node"
            else:
                reason = f"preferred_{request.preferred_node_id}_not_fresh_rerouted"
        return RouteDecision(chosen.node_id, chosen.role, reason, required, considered)
