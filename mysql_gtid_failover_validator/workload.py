"""Deterministic paired workload and SLO model."""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Callable

from .hashing import seeded_rng
from .metrics import percentile


@dataclass(frozen=True)
class LoadRequest:
    seq: int
    at_ms: int
    group_id: str
    stream: str
    op: str
    size_bytes: int
    base_service_ms: float


@dataclass
class LoadSample:
    seq: int
    at_ms: int
    group_id: str
    stream: str
    op: str
    wait_ms: float
    queue_ms: float
    service_ms: float
    latency_ms: float
    status: str = "ok"

    def as_dict(self) -> dict:
        return {
            "seq": self.seq,
            "at_ms": self.at_ms,
            "group_id": self.group_id,
            "stream": self.stream,
            "op": self.op,
            "wait_ms": round(self.wait_ms, 4),
            "queue_ms": round(self.queue_ms, 4),
            "service_ms": round(self.service_ms, 4),
            "latency_ms": round(self.latency_ms, 4),
            "status": self.status,
        }


@dataclass
class LoadResult:
    mode: str
    samples: list[LoadSample] = field(default_factory=list)
    request_count: int = 0
    completed: int = 0
    failures: int = 0
    throughput_ops_s: float = 0.0
    p50_ms: float = 0.0
    p99_ms: float = 0.0
    max_latency_ms: float = 0.0
    span_ms: float = 1.0

    def metrics(self) -> dict:
        return {
            "mode": self.mode,
            "requests": self.request_count,
            "completed": self.completed,
            "failures": self.failures,
            "throughput_ops_s": round(self.throughput_ops_s, 3),
            "p50_latency_ms": round(self.p50_ms, 4),
            "p99_latency_ms": round(self.p99_ms, 4),
            "max_latency_ms": round(self.max_latency_ms, 4),
            "span_ms": round(self.span_ms, 2),
        }

    def subset(self, *, group_id: str | None = None) -> "LoadResult":
        samples = [sample for sample in self.samples if group_id is None or sample.group_id == group_id]
        latencies = [sample.latency_ms for sample in samples]
        first_arrival = min((sample.at_ms for sample in samples), default=0)
        last_finish = max((sample.at_ms + sample.latency_ms for sample in samples), default=first_arrival)
        span = max(1.0, last_finish - first_arrival)
        return LoadResult(
            mode=f"{self.mode}:{group_id or 'all'}",
            samples=samples,
            request_count=len(samples),
            completed=sum(1 for sample in samples if sample.status == "ok"),
            failures=sum(1 for sample in samples if sample.status != "ok"),
            throughput_ops_s=len(samples) / (span / 1000.0),
            p50_ms=percentile(latencies, 0.50),
            p99_ms=percentile(latencies, 0.99),
            max_latency_ms=max(latencies, default=0.0),
            span_ms=span,
        )


def _service_time(op: str, size_bytes: int, rng: Callable[[], float]) -> float:
    transfer_ms = size_bytes / 4096.0
    jitter_ms = rng() * 0.32
    base_ms = 2.35 if op == "write" else 1.05
    return base_ms + transfer_ms + jitter_ms


def generate_workload(
    seed: int = 80_332,
    duration_ms: int = 60_000,
    order_count: int = 9_000,
    billing_count: int = 3_000,
) -> list[LoadRequest]:
    randomizer = seeded_rng(seed)
    requests: list[LoadRequest] = []
    seq = 0
    streams = [
        {
            "group_id": "orders",
            "stream": "order-write-read",
            "count": order_count,
            "write_fraction": 0.28,
            "avg_bytes": 620,
        },
        {
            "group_id": "billing",
            "stream": "billing-read-only",
            "count": billing_count,
            "write_fraction": 0.04,
            "avg_bytes": 260,
        },
    ]
    for spec in streams:
        count = int(spec["count"])
        spacing = duration_ms / count
        for index in range(count):
            center = index * spacing
            jitter_limit = min(spacing * 0.18, 1.2)
            arrival = max(0, int(round(center + (randomizer.random() * 2.0 - 1.0) * jitter_limit)))
            op = "write" if randomizer.random() < float(spec["write_fraction"]) else "read"
            size = max(1, int(spec["avg_bytes"] * (0.55 + randomizer.random() * 0.9)))
            requests.append(
                LoadRequest(
                    seq=seq,
                    at_ms=arrival,
                    group_id=str(spec["group_id"]),
                    stream=str(spec["stream"]),
                    op=op,
                    size_bytes=size,
                    base_service_ms=round(_service_time(op, size, randomizer.random), 4),
                )
            )
            seq += 1
    requests.sort(key=lambda request: (request.at_ms, request.seq))
    return requests


def safe_overhead_ms(request: LoadRequest) -> float:
    if request.group_id == "orders":
        return round(0.14 + (request.seq % 7) * 0.012 + (0.05 if request.op == "write" else 0.0), 4)
    return round(0.05 + (request.seq % 5) * 0.006, 4)


def failover_coordination_wait_ms(request: LoadRequest) -> float:
    if request.group_id != "orders":
        return 0.0
    if 1_000 <= request.at_ms < 1_320:
        return round(7.0 + (request.seq % 5) * 1.7, 3)
    return 0.0


def run_load(
    requests: list[LoadRequest],
    mode: str,
    *,
    overhead_fn: Callable[[LoadRequest], float] | None = None,
    wait_fn: Callable[[LoadRequest], float] | None = None,
    concurrency_by_group: dict[str, int] | None = None,
) -> LoadResult:
    concurrency_by_group = concurrency_by_group or {"orders": 32, "billing": 16}
    worker_heaps: dict[str, list[float]] = {}
    samples: list[LoadSample] = []

    for request in requests:
        wait_ms = float(wait_fn(request)) if wait_fn else 0.0
        overhead_ms = float(overhead_fn(request)) if overhead_fn else 0.0
        ready_at = request.at_ms + wait_ms
        concurrency = int(concurrency_by_group.get(request.group_id, 16))
        heap = worker_heaps.setdefault(request.group_id, [])
        if len(heap) < concurrency:
            start_at = float(ready_at)
        else:
            earliest_free = heapq.heappop(heap)
            start_at = max(float(ready_at), earliest_free)
        service_ms = request.base_service_ms + overhead_ms
        finish_at = start_at + service_ms
        heapq.heappush(heap, finish_at)
        queue_ms = max(0.0, start_at - max(float(request.at_ms), ready_at))
        latency_ms = finish_at - request.at_ms
        samples.append(
            LoadSample(
                seq=request.seq,
                at_ms=request.at_ms,
                group_id=request.group_id,
                stream=request.stream,
                op=request.op,
                wait_ms=wait_ms,
                queue_ms=round(queue_ms, 4),
                service_ms=round(service_ms, 4),
                latency_ms=round(latency_ms, 4),
            )
        )

    latencies = [sample.latency_ms for sample in samples]
    first_arrival = requests[0].at_ms if requests else 0
    last_finish = max((sample.at_ms + sample.latency_ms for sample in samples), default=float(first_arrival))
    span_ms = max(1.0, last_finish - first_arrival)
    return LoadResult(
        mode=mode,
        samples=samples,
        request_count=len(requests),
        completed=len(samples),
        failures=0,
        throughput_ops_s=len(samples) / (span_ms / 1000.0),
        p50_ms=percentile(latencies, 0.50),
        p99_ms=percentile(latencies, 0.99),
        max_latency_ms=max(latencies, default=0.0),
        span_ms=span_ms,
    )


def paired_performance(
    seed: int = 80_332,
    duration_ms: int = 60_000,
    order_count: int = 9_000,
    billing_count: int = 3_000,
) -> dict:
    requests = generate_workload(seed, duration_ms, order_count, billing_count)
    baseline = run_load(requests, "baseline")
    safe = run_load(
        requests,
        "safe_gtid_failover",
        overhead_fn=safe_overhead_ms,
        wait_fn=failover_coordination_wait_ms,
    )
    orders_baseline = baseline.subset(group_id="orders")
    orders_safe = safe.subset(group_id="orders")
    billing_baseline = baseline.subset(group_id="billing")
    billing_safe = safe.subset(group_id="billing")
    return {
        "model": "deterministic_virtual_clock_worker_heap",
        "seed": seed,
        "duration_ms": duration_ms,
        "request_count": len(requests),
        "baseline": baseline.metrics(),
        "safe": safe.metrics(),
        "orders": {
            "baseline": orders_baseline.metrics(),
            "safe": orders_safe.metrics(),
            "throughput_ratio": round(orders_safe.throughput_ops_s / orders_baseline.throughput_ops_s, 4),
            "p99_ratio": round(orders_safe.p99_ms / orders_baseline.p99_ms, 4),
        },
        "billing": {
            "baseline": billing_baseline.metrics(),
            "safe": billing_safe.metrics(),
            "throughput_ratio": round(billing_safe.throughput_ops_s / billing_baseline.throughput_ops_s, 4),
            "p99_ratio": round(billing_safe.p99_ms / billing_baseline.p99_ms, 4),
            "failures": billing_safe.failures,
        },
        "throughput_ratio": round(safe.throughput_ops_s / baseline.throughput_ops_s, 4),
        "p99_ratio": round(safe.p99_ms / baseline.p99_ms, 4),
        "thresholds": {
            "recovery_deadline_ms": 8_000,
            "min_throughput_ratio": 0.75,
            "max_p99_ratio": 1.20,
        },
    }
