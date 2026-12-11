"""Safe GTID failover controller and deterministic canonical timeline."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedMap, TraceRecorder
from .errors import CapacityExceeded, FencingError, RoutingError
from .gtid import GTID
from .models import (
    CommitRecord,
    Connection,
    NodeState,
    ReadObservation,
    ReadRequest,
    RelayEvent,
    RelayStatus,
    Transaction,
    TxnState,
    WaitTicket,
    WaitKind,
    WriteRequest,
)
from .topology import MySQLNode, NodeLimits, ReplicationGroup

OLD_UUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01"
NEW_UUID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbb02"
LAGGARD_UUID = "cccccccc-cccc-cccc-cccc-cccccccccc03"
BILLING_PRIMARY_UUID = "dddddddd-dddd-dddd-dddd-dddddddddddd04"
BILLING_REPLICA_UUID = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeee05"
CRITICAL_GTID = f"{OLD_UUID}:13"
CRITICAL_ORDER = "ORD-80332"
CRITICAL_IDEMPOTENCY = "idem:order:ORD-80332"
CRITICAL_ACCOUNT = "acct-80332"


class SafeGTIDFailover:
    """A failover plane that fences before promotion and reconciles confirmed GTIDs."""

    def __init__(self, scenario: dict[str, Any] | None = None, trace: TraceRecorder | None = None) -> None:
        self.scenario = scenario or {}
        self.trace = trace or TraceRecorder()
        limits = self.scenario.get("limits", {})
        node_limits = NodeLimits(**{key: value for key, value in limits.items() if key in NodeLimits.__dataclass_fields__})
        self.node_limits = node_limits
        self.groups: dict[str, ReplicationGroup] = {}
        self._incarnations: dict[str, int] = {}
        self._event_seq = 0
        self._txn_seq = 0
        self._ticket_seq = 0
        self._read_seq = 0
        self.transactions = BoundedMap(
            "transactions",
            max_entries=int(limits.get("transaction_entries", 2_048)),
            max_bytes=int(limits.get("transaction_bytes", 524_288)),
        )
        self.waiting = BoundedMap(
            "waiting_transactions",
            max_entries=int(limits.get("wait_entries", 128)),
            max_bytes=int(limits.get("wait_bytes", 65_536)),
        )
        self.confirmation_ledger = BoundedMap(
            "client_confirmation_ledger",
            max_entries=int(limits.get("confirmation_entries", 2_048)),
            max_bytes=int(limits.get("confirmation_bytes", 262_144)),
        )
        self.read_observations = BoundedMap(
            "read_observations",
            max_entries=int(limits.get("read_observation_entries", 1_024)),
            max_bytes=int(limits.get("read_observation_bytes", 262_144)),
        )
        self.blocked_events = BoundedMap(
            "blocked_security_events",
            max_entries=int(limits.get("blocked_event_entries", 1_024)),
            max_bytes=int(limits.get("blocked_event_bytes", 262_144)),
        )
        self.reconciled_gtids: list[str] = []
        self.blocked_count = 0
        self.dedup_count = 0
        self.old_write_rejection_count = 0
        self.stale_read_rejection_count = 0
        self.recovery_time_ms: int | None = None
        self.critical: dict[str, Any] = {}
        self.timeline: list[dict[str, Any]] = []
        self._build_topology()
        self._seed_baseline()

    def _next_event_id(self, prefix: str) -> str:
        self._event_seq += 1
        return f"{prefix}-{self._event_seq:05d}"

    def _next_txn_id(self) -> str:
        self._txn_seq += 1
        return f"TX-{self._txn_seq:05d}"

    def _record_timeline(self, event: str, at_ms: int, **details: Any) -> None:
        item = {"at_ms": at_ms, "event": event, **details}
        self.timeline.append(item)
        self.trace.record(event, at_ms, **details)

    def _build_topology(self) -> None:
        orders = ReplicationGroup("orders", epoch=1)
        old_a = MySQLNode(
            "old-a", "orders", server_uuid=OLD_UUID, role="primary", state="online",
            limits=self.node_limits, trace=self.trace.record,
        )
        new_b = MySQLNode(
            "new-b", "orders", server_uuid=NEW_UUID, role="replica", state="catching_up",
            limits=self.node_limits, trace=self.trace.record,
        )
        laggard_c = MySQLNode(
            "replica-c", "orders", server_uuid=LAGGARD_UUID, role="replica", state="catching_up",
            limits=self.node_limits, trace=self.trace.record,
        )
        orders.add_node(old_a, is_primary=True)
        orders.add_node(new_b)
        orders.add_node(laggard_c)
        self.groups["orders"] = orders

        billing = ReplicationGroup("billing", epoch=1)
        billing_d = MySQLNode(
            "billing-primary-d", "billing", server_uuid=BILLING_PRIMARY_UUID, role="primary", state="online",
            limits=self.node_limits, trace=self.trace.record,
        )
        billing_e = MySQLNode(
            "billing-replica-e", "billing", server_uuid=BILLING_REPLICA_UUID, role="replica", state="healthy",
            limits=self.node_limits, trace=self.trace.record,
        )
        billing.add_node(billing_d, is_primary=True)
        billing.add_node(billing_e)
        self.groups["billing"] = billing

    def _seed_commit(
        self,
        node: MySQLNode,
        *,
        gtid: str,
        order_id: str,
        idempotency_key: str,
        account_id: str,
        amount: int,
        committed_at_ms: int,
        acknowledged: bool = False,
    ) -> CommitRecord:
        parsed = GTID.parse(gtid)
        record = CommitRecord(
            gtid=gtid,
            txn_id=f"SEED-{order_id}",
            idempotency_key=idempotency_key,
            order_id=order_id,
            account_id=account_id,
            amount=amount,
            node_id=node.node_id,
            committed_at_ms=committed_at_ms,
            client_acknowledged=acknowledged,
            acknowledged_at_ms=committed_at_ms if acknowledged else None,
        )
        node.gtid_set.add(parsed)
        if parsed.uuid == node.server_uuid:
            node.local_sequence = max(node.local_sequence, parsed.sequence)
        node.binlog.put(gtid, record)
        node.ledger.apply_commit(record)
        node.idempotency.observe_commit(record)
        return record

    def _seed_replica_event(
        self,
        source: MySQLNode,
        replica: MySQLNode,
        record: CommitRecord,
        *,
        fetched_at_ms: int,
        enqueue: bool = True,
    ) -> RelayEvent:
        event = RelayEvent(
            event_id=self._next_event_id(f"REL-{replica.node_id}-{record.gtid.split(':')[-1]}"),
            gtid=record.gtid,
            commit=record,
            source_node_id=source.node_id,
            created_at_ms=record.committed_at_ms,
            fetched_at_ms=fetched_at_ms,
        )
        if enqueue:
            replica.relay_log.append(event)
        return event

    def _seed_baseline(self) -> None:
        orders = self.groups["orders"]
        old_a = orders.nodes["old-a"]
        new_b = orders.nodes["new-b"]
        replica_c = orders.nodes["replica-c"]
        old_a.ledger.seed(CRITICAL_ACCOUNT, 1_000)
        new_b.ledger.seed(CRITICAL_ACCOUNT, 1_000)
        replica_c.ledger.seed(CRITICAL_ACCOUNT, 1_000)

        seeded_records: list[CommitRecord] = []
        for sequence in range(1, 13):
            order_id = f"ORD-BASE-{sequence:03d}"
            account_id = f"acct-base-{sequence % 4:02d}"
            amount = 10 + sequence
            committed_at = 100 + sequence * 70
            record = self._seed_commit(
                old_a,
                gtid=f"{OLD_UUID}:{sequence}",
                order_id=order_id,
                idempotency_key=f"idem:{order_id}",
                account_id=account_id,
                amount=amount,
                committed_at_ms=committed_at,
                acknowledged=True,
            )
            seeded_records.append(record)
            self.confirmation_ledger.put(
                record.txn_id,
                {"gtid": record.gtid, "idempotency_key": record.idempotency_key, "order_id": order_id,
                 "acknowledged_at_ms": committed_at},
            )

        for record in seeded_records[:11]:
            event = self._seed_replica_event(old_a, new_b, record, fetched_at_ms=record.committed_at_ms + 25)
            new_b.applier.apply_event(event, record.committed_at_ms + 80)
        self._seed_replica_event(
            old_a, new_b, seeded_records[11], fetched_at_ms=seeded_records[11].committed_at_ms + 25
        )
        for record in seeded_records:
            self._seed_replica_event(old_a, replica_c, record, fetched_at_ms=record.committed_at_ms + 120)
        replica_c.applier.drain(0, max_events=10)
        for event in list(replica_c.relay_log.queue._queue):  # noqa: SLF001 - deterministic seed setup
            event.fetched_at_ms = max(event.fetched_at_ms or 0, 900)

        billing = self.groups["billing"]
        billing_d = billing.nodes["billing-primary-d"]
        billing_e = billing.nodes["billing-replica-e"]
        billing_d.ledger.seed("acct-billing-root", 5_000)
        for sequence in range(1, 6):
            record = self._seed_commit(
                billing_d,
                gtid=f"{BILLING_PRIMARY_UUID}:{sequence}",
                order_id=f"BILL-SEED-{sequence}",
                idempotency_key=f"idem:bill-seed-{sequence}",
                account_id="acct-billing-root",
                amount=sequence,
                committed_at_ms=500 + sequence * 100,
                acknowledged=True,
            )
            event = self._seed_replica_event(billing_d, billing_e, record, fetched_at_ms=record.committed_at_ms + 10)
            billing_e.applier.apply_event(event, record.committed_at_ms + 30)

    def add_wait_ticket(
        self,
        kind: str,
        resource_key: str,
        at_ms: int,
        *,
        deadline_ms: int | None = None,
        reason: str = "",
    ) -> WaitTicket:
        self._ticket_seq += 1
        ticket = WaitTicket(
            ticket_id=f"WAIT-{self._ticket_seq:04d}",
            kind=kind,
            resource_key=resource_key,
            created_at_ms=at_ms,
            deadline_ms=deadline_ms if deadline_ms is not None else at_ms + 8_000,
            reason=reason,
        )
        self.waiting.put(ticket.ticket_id, ticket)
        self.trace.record("wait_ticket_opened", at_ms, ticket_id=ticket.ticket_id, kind=kind, resource=resource_key)
        return ticket

    def resolve_wait_ticket(self, ticket_id: str, at_ms: int, *, reason: str = "") -> None:
        ticket = self.waiting.get(ticket_id)
        if ticket is None:
            return
        ticket.status = "resolved"
        ticket.resolved_at_ms = at_ms
        ticket.reason = reason
        self.waiting.put(ticket.ticket_id, ticket)
        self.trace.record("wait_ticket_resolved", at_ms, ticket_id=ticket_id, reason=reason)

    def open_connection(
        self,
        group_id: str,
        node_id: str,
        at_ms: int,
        *,
        connection_id: str | None = None,
        epoch: int | None = None,
    ) -> Connection:
        group = self.groups[group_id]
        node = group.nodes[node_id]
        self._incarnations[node_id] = self._incarnations.get(node_id, 0) + 1
        incarnation = self._incarnations[node_id]
        conn_id = connection_id or f"conn-{node_id}-{incarnation}"
        connection = Connection(
            connection_id=conn_id,
            node_id=node_id,
            epoch=group.epoch if epoch is None else epoch,
            incarnation=incarnation,
            created_at_ms=at_ms,
        )
        node.connections.put(conn_id, connection)
        self.trace.record(
            "connection_opened",
            at_ms,
            group_id=group_id,
            node_id=node_id,
            connection_id=conn_id,
            token=connection.token,
            epoch=connection.epoch,
        )
        return connection

    def _authorize_write(self, group: ReplicationGroup, node: MySQLNode, connection: Connection, at_ms: int) -> None:
        if group.primary_id != node.node_id:
            raise FencingError(
                "WRITE_TO_NON_PRIMARY",
                f"{node.node_id} is not the current primary of {group.group_id}",
                details={"current_primary": group.primary_id, "at_ms": at_ms},
            )
        if not node.writable or node.state != NodeState.ONLINE:
            raise FencingError(
                "OLD_PRIMARY_FENCED",
                f"{node.node_id} is not writable in epoch {group.epoch}",
                details={
                    "node_state": node.state,
                    "fence_epoch": node.fence_epoch,
                    "write_fence_active": node.write_fence_active,
                    "at_ms": at_ms,
                },
            )
        if connection.state in {"fenced", "closed"}:
            raise FencingError(
                "STALE_CONNECTION_FENCED",
                f"connection {connection.connection_id} is {connection.state}",
                details={"token": connection.token, "at_ms": at_ms},
            )
        if connection.epoch != group.epoch:
            raise FencingError(
                "STALE_CONNECTION_EPOCH",
                f"connection epoch {connection.epoch} != group epoch {group.epoch}",
                details={"token": connection.token, "at_ms": at_ms},
            )

    def submit_order(
        self,
        group_id: str,
        node_id: str,
        connection: Connection,
        request: WriteRequest,
        at_ms: int,
        *,
        acknowledge_at_ms: int | None = None,
        replicate: bool = True,
    ) -> dict[str, Any]:
        group = self.groups[group_id]
        node = group.nodes[node_id]
        txn_id = self._next_txn_id()
        txn = Transaction(
            txn_id=txn_id,
            request=request,
            connection_id=connection.connection_id,
            node_id=node_id,
            epoch=connection.epoch,
            created_at_ms=at_ms,
        )
        self.transactions.put(txn_id, txn)

        try:
            self._authorize_write(group, node, connection, at_ms)
        except FencingError as exc:
            txn.state = TxnState.REJECTED
            txn.rejection_code = exc.code
            self.transactions.put(txn_id, txn)
            self.blocked_count += 1
            self.old_write_rejection_count += 1 if node_id == "old-a" else 0
            self.blocked_events.put(
                txn_id,
                {"txn_id": txn_id, "code": exc.code, "message": str(exc), "at_ms": at_ms,
                 "order_id": request.order_id, "idempotency_key": request.idempotency_key,
                 "connection_token": connection.token},
            )
            self.trace.record(
                "write_rejected",
                at_ms,
                txn_id=txn_id,
                code=exc.code,
                node_id=node_id,
                order_id=request.order_id,
                idempotency_key=request.idempotency_key,
            )
            raise

        existing = node.idempotency.lookup(request.idempotency_key)
        if existing is not None:
            txn.state = TxnState.DEDUPED
            txn.duplicate_of = existing["gtid"]
            self.transactions.put(txn_id, txn)
            self.dedup_count += 1
            self.trace.record(
                "idempotent_retry_deduped",
                at_ms,
                txn_id=txn_id,
                order_id=request.order_id,
                idempotency_key=request.idempotency_key,
                original_gtid=existing["gtid"],
                node_id=node_id,
            )
            return {
                "status": "deduped",
                "txn_id": txn_id,
                "order_id": request.order_id,
                "idempotency_key": request.idempotency_key,
                "gtid": existing["gtid"],
                "balance_after": node.ledger.balance(request.account_id),
                "new_gtid": None,
                "node_id": node_id,
                "at_ms": at_ms,
            }

        connection.state = "active_txn"
        connection.active_txn_id = txn_id
        record = self._commit_transaction(txn, node, request, at_ms, acknowledge_at_ms=acknowledge_at_ms)
        connection.state = "open"
        connection.active_txn_id = None
        if replicate:
            self._replicate_record(group, node, record, at_ms)
        return {
            "status": "committed",
            "txn_id": txn.txn_id,
            "order_id": request.order_id,
            "idempotency_key": request.idempotency_key,
            "gtid": record.gtid,
            "balance_after": node.ledger.balance(request.account_id),
            "new_gtid": record.gtid,
            "node_id": node_id,
            "at_ms": at_ms,
            "acknowledged_at_ms": record.acknowledged_at_ms,
        }

    def _commit_transaction(
        self,
        txn: Transaction,
        node: MySQLNode,
        request: WriteRequest,
        at_ms: int,
        *,
        acknowledge_at_ms: int | None = None,
    ) -> CommitRecord:
        gtid = node.allocate_own_gtid()
        ack_at = acknowledge_at_ms if acknowledge_at_ms is not None else at_ms
        record = CommitRecord(
            gtid=gtid,
            txn_id=txn.txn_id,
            idempotency_key=request.idempotency_key,
            order_id=request.order_id,
            account_id=request.account_id,
            amount=request.amount,
            node_id=node.node_id,
            committed_at_ms=at_ms,
            client_acknowledged=True,
            acknowledged_at_ms=ack_at,
        )
        node.binlog.put(gtid, record)
        balance = node.ledger.apply_commit(record)
        node.idempotency.observe_commit(record)
        txn.gtid = gtid
        txn.state = TxnState.COMMITTED
        txn.committed_at_ms = at_ms
        txn.acknowledged_at_ms = ack_at
        txn.application_count = 1
        self.transactions.put(txn.txn_id, txn)
        self.confirmation_ledger.put(
            txn.txn_id,
            {"gtid": gtid, "idempotency_key": request.idempotency_key, "order_id": request.order_id,
             "account_id": request.account_id, "amount": request.amount, "acknowledged_at_ms": ack_at},
        )
        self.trace.record(
            "transaction_committed",
            at_ms,
            txn_id=txn.txn_id,
            gtid=gtid,
            node_id=node.node_id,
            order_id=request.order_id,
            balance_after=balance,
            acknowledged_at_ms=ack_at,
        )
        return record

    def _replicate_record(
        self,
        group: ReplicationGroup,
        source: MySQLNode,
        record: CommitRecord,
        at_ms: int,
        *,
        include_nodes: set[str] | None = None,
    ) -> list[RelayEvent]:
        events: list[RelayEvent] = []
        for replica in group.nodes.values():
            if replica.node_id == source.node_id:
                continue
            if include_nodes is not None and replica.node_id not in include_nodes:
                continue
            if replica.writable and replica.role == "primary":
                continue
            event = RelayEvent(
                event_id=self._next_event_id(f"REL-{replica.node_id}-{record.gtid.split(':')[-1]}"),
                gtid=record.gtid,
                commit=record,
                source_node_id=source.node_id,
                created_at_ms=record.committed_at_ms,
                fetched_at_ms=at_ms,
            )
            replica.relay_log.append(event)
            events.append(event)
            self.trace.record(
                "relay_event_queued",
                at_ms,
                node_id=replica.node_id,
                event_id=event.event_id,
                gtid=record.gtid,
                source_node=source.node_id,
            )
        return events

    def apply_relay(self, group_id: str, node_id: str, at_ms: int, *, max_events: int | None = None):
        node = self.groups[group_id].nodes[node_id]
        return node.applier.drain(at_ms, max_events=max_events)

    def reconcile_confirmed_gtids(self, group_id: str, old_id: str, candidate_id: str, at_ms: int) -> list[str]:
        group = self.groups[group_id]
        old = group.nodes[old_id]
        candidate = group.nodes[candidate_id]
        confirmed = [
            record for record in old.binlog.values()
            if isinstance(record, CommitRecord) and record.client_acknowledged
        ]
        confirmed.sort(key=lambda record: GTID.parse(record.gtid).sequence)
        reconciled: list[str] = []
        for record in confirmed:
            gtid = GTID.parse(record.gtid)
            if candidate.gtid_set.contains(gtid):
                continue
            event = RelayEvent(
                event_id=self._next_event_id(f"REC-{candidate_id}-{gtid.sequence}"),
                gtid=record.gtid,
                commit=record,
                source_node_id=old_id,
                created_at_ms=record.committed_at_ms,
                fetched_at_ms=at_ms,
                reconciled=True,
            )
            candidate.relay_log.append(event)
            candidate.applier.apply_event(event, at_ms + len(reconciled))
            candidate.binlog.put(record.gtid, record)
            self.reconciled_gtids.append(record.gtid)
            reconciled.append(record.gtid)
            self.trace.record(
                "confirmed_gtid_reconciled",
                at_ms,
                group_id=group_id,
                old_primary=old_id,
                new_primary=candidate_id,
                gtid=record.gtid,
                order_id=record.order_id,
                balance_after=candidate.ledger.balance(record.account_id),
            )
        return reconciled

    def read_fresh(
        self,
        group_id: str,
        request: ReadRequest,
        *,
        expected_balance: int | None = None,
    ) -> ReadObservation:
        group = self.groups[group_id]
        decision = group.route_read(request)
        node = group.nodes[decision.node_id]
        balance = node.ledger.balance(request.account_id)
        observation = ReadObservation(
            request_id=request.request_id,
            account_id=request.account_id,
            at_ms=request.at_ms,
            required_gtid=request.required_gtid,
            selected_node_id=decision.node_id,
            selected_role=decision.role,
            balance_after=balance,
            gtid_set_text=node.gtid_set.as_text(),
            route_reason=decision.reason,
            accepted=True,
        )
        self.read_observations.put(request.request_id, observation.to_dict())
        self.trace.record(
            "fresh_read_served",
            request.at_ms,
            request_id=request.request_id,
            node_id=decision.node_id,
            reason=decision.reason,
            balance=balance,
            required_gtid=request.required_gtid,
        )
        if expected_balance is not None and balance != expected_balance:
            raise RoutingError(
                "STALE_READ_RETURNED",
                f"read {request.request_id} returned {balance}, expected {expected_balance}",
                details={"observation": observation.to_dict()},
            )
        return observation

    def attempt_stale_read(self, group_id: str, node_id: str, request: ReadRequest) -> dict[str, Any]:
        node = self.groups[group_id].nodes[node_id]
        if request.required_gtid and not node.gtid_set.contains(GTID.parse(request.required_gtid)):
            self.stale_read_rejection_count += 1
            code = "REPLICA_BEHIND_WATERMARK"
            self.blocked_events.put(
                request.request_id,
                {"request_id": request.request_id, "code": code, "node_id": node_id,
                 "required_gtid": request.required_gtid, "at_ms": request.at_ms,
                 "gtid_set": node.gtid_set.as_text()},
            )
            self.trace.record("stale_read_blocked", request.at_ms, request_id=request.request_id, node_id=node_id,
                              required_gtid=request.required_gtid, code=code)
            return {"accepted": False, "code": code, "node_id": node_id, "gtid_set": node.gtid_set.as_text()}
        observation = ReadObservation(
            request_id=request.request_id, account_id=request.account_id, at_ms=request.at_ms,
            required_gtid=request.required_gtid, selected_node_id=node_id, selected_role=node.role,
            balance_after=node.ledger.balance(request.account_id), gtid_set_text=node.gtid_set.as_text(),
            route_reason="direct_node", accepted=True,
        )
        self.read_observations.put(request.request_id, observation.to_dict())
        return {"accepted": True, "observation": observation.to_dict()}

    def run_unaffected_group(self) -> dict[str, Any]:
        group = self.groups["billing"]
        primary = group.nodes["billing-primary-d"]
        replica = group.nodes["billing-replica-e"]
        connection = self.open_connection("billing", primary.node_id, 1_000, connection_id="conn-billing-load")
        requests = 180
        writes = 0
        reads = 0
        failures = 0
        for index in range(requests):
            at_ms = 1_000 + index * 20
            if index % 4 == 0:
                order_id = f"BILL-LIVE-{index:04d}"
                request = WriteRequest(
                    order_id=order_id,
                    idempotency_key=f"idem:{order_id}",
                    account_id=f"acct-bill-{index % 12:02d}",
                    amount=1 + index % 5,
                    client_id="billing-service",
                )
                outcome = self.submit_order(
                    "billing", primary.node_id, connection, request, at_ms, replicate=False
                )
                events = self._replicate_record(
                    group, primary,
                    group.nodes[primary.node_id].binlog[outcome["gtid"]],
                    at_ms + 2,
                )
                for event in events:
                    replica.applier.apply_event(event, at_ms + 5)
                writes += 1
            else:
                required = f"{BILLING_PRIMARY_UUID}:{primary.local_sequence}"
                read_request = ReadRequest(
                    f"READ-BILL-{index:04d}", f"acct-bill-{index % 12:02d}", at_ms + 3,
                    required_gtid=required, consistency="read_after_write",
                )
                observation = self.read_fresh("billing", read_request)
                if observation.selected_node_id not in {primary.node_id, replica.node_id}:
                    failures += 1
                reads += 1
        return {"requests": requests, "writes": writes, "reads": reads, "failures": failures}

    def run_canonical_timeline(self) -> dict[str, Any]:
        orders = self.groups["orders"]
        old_a = orders.nodes["old-a"]
        new_b = orders.nodes["new-b"]
        replica_c = orders.nodes["replica-c"]

        old_conn = self.open_connection("orders", "old-a", 500, connection_id="conn-old-order")
        critical_request = WriteRequest(
            order_id=CRITICAL_ORDER,
            idempotency_key=CRITICAL_IDEMPOTENCY,
            account_id=CRITICAL_ACCOUNT,
            amount=100,
            client_id="order-service",
        )
        original = self.submit_order(
            "orders", "old-a", old_conn, critical_request, 990,
            acknowledge_at_ms=990, replicate=False,
        )
        self.critical["original_commit"] = original
        self._record_timeline("critical_transaction_confirmed_without_replication", 990, gtid=CRITICAL_GTID)

        orders.mark_failed("old-a", 1_000)
        self._record_timeline("primary_failure_detected", 1_080, detection_ms=80)
        orders.epoch = 2
        orders.fence_node("old-a", 2, 1_100, reason="failover epoch 2 fence before promotion")
        drain_ticket = self.add_wait_ticket(WaitKind.GTID_DRAIN, "new-b:relay", 1_100,
                                            deadline_ms=1_900, reason="drain candidate relay")
        confirmed_ticket = self.add_wait_ticket(WaitKind.CONFIRMED_RECONCILE, CRITICAL_GTID, 1_120,
                                                deadline_ms=9_000, reason="recover confirmed GTID from fenced old binlog")
        new_b.state = NodeState.CATCHING_UP

        self.apply_relay("orders", "new-b", 1_150)
        self.resolve_wait_ticket(drain_ticket.ticket_id, 1_160, reason="A:12 applied; candidate horizon A:12")
        missing_before = [gtid for gtid in new_b.gtid_set.missing_gtids(old_a.gtid_set)]
        self.critical["missing_before_reconcile"] = [str(gtid) for gtid in missing_before]
        self._record_timeline("promotion_gate_blocks_missing_confirmed_gtid", 1_200,
                               missing=[str(gtid) for gtid in missing_before])
        candidate_stale_request = ReadRequest(
            "READ-CANDIDATE-B-001", CRITICAL_ACCOUNT, 1_300,
            required_gtid=CRITICAL_GTID, consistency="read_after_write",
        )
        candidate_stale = self.attempt_stale_read("orders", "new-b", candidate_stale_request)
        self.critical["candidate_stale_read_blocked"] = candidate_stale
        self._record_timeline(
            "candidate_stale_read_blocked", 1_300,
            node_id="new-b", code=candidate_stale.get("code"),
        )

        orders.recover_fenced_node("old-a", 1_800)
        self._record_timeline("old_primary_recovers_under_fence", 1_800)

        retry_old_request = WriteRequest(
            order_id=CRITICAL_ORDER, idempotency_key=CRITICAL_IDEMPOTENCY,
            account_id=CRITICAL_ACCOUNT, amount=100, client_id="order-service", attempt=2,
        )
        old_retry_error: dict[str, Any] | None = None
        try:
            self.submit_order("orders", "old-a", old_conn, retry_old_request, 1_900)
        except FencingError as exc:
            old_retry_error = {"code": exc.code, "message": str(exc), "details": exc.details}
        self.critical["old_connection_retry_blocked"] = old_retry_error
        self._record_timeline("old_connection_retry_rejected_by_fence", 1_900,
                               code=old_retry_error and old_retry_error["code"])

        reconciled = self.reconcile_confirmed_gtids("orders", "old-a", "new-b", 2_050)
        self.resolve_wait_ticket(confirmed_ticket.ticket_id, 2_100, reason="original GTID replayed exactly once")
        self.critical["reconciled_gtids"] = reconciled

        c_pending = list(replica_c.relay_log.queue)
        if c_pending:
            first_event = replica_c.relay_log.pop_left()
            replica_c.applier.apply_event(first_event, 2_200)
        c_pending_after_first = list(replica_c.relay_log.queue)
        if c_pending_after_first:
            second_event = replica_c.relay_log.pop_left()
            replica_c.applier.apply_event(second_event, 2_300)
        self._record_timeline("laggard_applier_advances", 2_300,
                               c_gtid_set=replica_c.gtid_set.as_text(), pending=len(replica_c.relay_log))

        preflight = {
            "candidate_has_all_confirmed": new_b.gtid_set.contains(GTID.parse(CRITICAL_GTID)),
            "candidate_relay_empty": len(new_b.relay_log) == 0,
            "old_fenced": old_a.write_fence_active and not old_a.writable,
            "single_writer_before_promotion": len(orders.writable_nodes()) == 0,
        }
        self.critical["promotion_preflight"] = preflight
        if not all(preflight.values()):
            raise RuntimeError(f"unsafe promotion preflight failed: {preflight}")
        orders.promote("new-b", 2, 2_400, reason="all acknowledged GTIDs durable and reconciled")
        self.recovery_time_ms = 2_400 - 1_000
        self._record_timeline("new_primary_promoted", 2_400, recovery_time_ms=self.recovery_time_ms)

        stale_request = ReadRequest("READ-STALE-C-001", CRITICAL_ACCOUNT, 2_440,
                                     required_gtid=CRITICAL_GTID, consistency="read_after_write")
        stale_result = self.attempt_stale_read("orders", "replica-c", stale_request)
        self.critical["stale_replica_read_blocked"] = stale_result

        fresh_request = ReadRequest("READ-AFTER-WRITE-001", CRITICAL_ACCOUNT, 2_450,
                                    required_gtid=CRITICAL_GTID, consistency="read_after_write")
        fresh_observation = self.read_fresh("orders", fresh_request, expected_balance=1_100)
        self.critical["fresh_read"] = fresh_observation.to_dict()

        new_conn = self.open_connection("orders", "new-b", 2_480, connection_id="conn-new-retry", epoch=2)
        retry_new_request = WriteRequest(
            order_id=CRITICAL_ORDER, idempotency_key=CRITICAL_IDEMPOTENCY,
            account_id=CRITICAL_ACCOUNT, amount=100, client_id="order-service", attempt=3,
        )
        new_retry = self.submit_order("orders", "new-b", new_conn, retry_new_request, 2_500)
        self.critical["new_primary_idempotent_retry"] = new_retry

        write_conn = self.open_connection("orders", "new-b", 2_550, connection_id="conn-new-writes", epoch=2)
        post_records: list[CommitRecord] = []
        for index in range(1, 17):
            order_id = f"ORD-NEW-{index:03d}"
            request = WriteRequest(
                order_id=order_id,
                idempotency_key=f"idem:{order_id}",
                account_id=f"acct-new-{index % 8:02d}",
                amount=10 + index,
                client_id="order-service",
            )
            outcome = self.submit_order("orders", "new-b", write_conn, request, 2_600 + index * 50, replicate=False)
            record = new_b.binlog[outcome["gtid"]]
            post_records.append(record)
            self._replicate_record(orders, new_b, record, record.committed_at_ms + 10, include_nodes={"replica-c"})
        self._record_timeline("post_failover_orders_committed", 3_400, new_gtid_count=len(post_records))

        critical_to_c = new_b.binlog[CRITICAL_GTID]
        c_event = RelayEvent(
            event_id=self._next_event_id("REL-replica-c-13-replay"), gtid=CRITICAL_GTID,
            commit=critical_to_c, source_node_id="new-b", created_at_ms=2_050, fetched_at_ms=3_000,
        )
        replica_c.applier.apply_event(c_event, 3_050)
        self.apply_relay("orders", "replica-c", 3_200)
        self._record_timeline("laggard_c_caught_up", 3_200, c_gtid_set=replica_c.gtid_set.as_text())

        orders.reconfigure_as_read_only_replica("old-a", 3_300)
        for index, record in enumerate(post_records):
            event = RelayEvent(
                event_id=self._next_event_id(f"REL-old-a-B{index+1}"), gtid=record.gtid,
                commit=record, source_node_id="new-b", created_at_ms=record.committed_at_ms,
                fetched_at_ms=3_400 + index,
            )
            old_a.relay_log.append(event)
        old_a.applier.drain(3_800)
        self._record_timeline("old_a_rebuilt_as_read_only_replica", 3_800,
                               old_gtid_set=old_a.gtid_set.as_text())

        final_read_request = ReadRequest("READ-FINAL-C-001", CRITICAL_ACCOUNT, 3_900,
                                         required_gtid=f"{NEW_UUID}:16", consistency="read_after_write",
                                         preferred_node_id="replica-c")
        final_observation = self.read_fresh("orders", final_read_request, expected_balance=1_100)
        self.critical["final_caught_up_read"] = final_observation.to_dict()

        unaffected = self.run_unaffected_group()
        self.critical["unaffected_group"] = unaffected
        return {
            "recovery_time_ms": self.recovery_time_ms,
            "timeline": self.timeline,
            "critical": self.critical,
            "reconciled_gtids": self.reconciled_gtids,
            "blocked_count": self.blocked_count,
            "dedup_count": self.dedup_count,
            "old_write_rejection_count": self.old_write_rejection_count,
            "stale_read_rejection_count": self.stale_read_rejection_count,
            "unaffected": unaffected,
        }

    def memory_snapshot(self) -> dict[str, dict[str, Any]]:
        snapshot: dict[str, dict[str, Any]] = {}

        def add(prefix: str, data: dict[str, Any] | None) -> None:
            if not data:
                return
            if "max_entries" in data and "peak_entries" in data:
                snapshot[prefix] = dict(data)
            else:
                for key, value in data.items():
                    if isinstance(value, dict):
                        add(f"{prefix}:{key}", value)

        for group_id, group in self.groups.items():
            for node_id, node in group.nodes.items():
                gtid_snapshot = node.gtid_set.snapshot()
                gtid_snapshot["max_entries"] = gtid_snapshot["max_intervals"]
                gtid_snapshot["peak_entries"] = gtid_snapshot["peak_intervals"]
                snapshot[f"{group_id}:{node_id}:gtid_set"] = gtid_snapshot
                add(f"{group_id}:{node_id}:relay_log", node.relay_log.snapshot())
                add(f"{group_id}:{node_id}:applier_state", node.applied_state.snapshot().to_dict())
                add(f"{group_id}:{node_id}:ledger_accounts", node.ledger.accounts.snapshot().to_dict())
                add(f"{group_id}:{node_id}:applied_orders", node.ledger.applied_orders.snapshot().to_dict())
                add(f"{group_id}:{node_id}:idempotency", node.idempotency.snapshot())
                add(f"{group_id}:{node_id}:binlog", node.binlog.snapshot().to_dict())
                add(f"{group_id}:{node_id}:connections", node.connections.snapshot().to_dict())
        add("controller:transactions", self.transactions.snapshot().to_dict())
        add("controller:waiting_transactions", self.waiting.snapshot().to_dict())
        add("controller:confirmation_ledger", self.confirmation_ledger.snapshot().to_dict())
        add("controller:read_observations", self.read_observations.snapshot().to_dict())
        add("controller:blocked_events", self.blocked_events.snapshot().to_dict())
        for name, item in list(snapshot.items()):
            if name.endswith("gtid_set") and "max_entries" not in item:
                item["max_entries"] = item.get("max_intervals")
                item["peak_entries"] = item.get("peak_intervals")
        return snapshot
