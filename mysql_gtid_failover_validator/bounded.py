"""Bounded in-memory containers used by every replication state table."""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Iterator

from .errors import CapacityExceeded
from .hashing import canonical_json


def estimate_bytes(value: Any) -> int:
    """Estimate live model bytes without relying on platform-specific ``sizeof``."""

    if value is None:
        return 0
    if isinstance(value, bool):
        return 1
    if isinstance(value, int):
        return 28
    if isinstance(value, float):
        return 24
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 49
    if isinstance(value, bytes):
        return len(value) + 33
    if isinstance(value, dict):
        total = 64 + len(value) * 32
        for key, item in value.items():
            total += estimate_bytes(key) + estimate_bytes(item)
        return total
    if isinstance(value, (list, tuple, set, frozenset)):
        total = 56 + len(value) * 8
        for item in value:
            total += estimate_bytes(item)
        return total
    if hasattr(value, "to_dict"):
        try:
            return estimate_bytes(value.to_dict()) + 64
        except Exception:
            pass
    if hasattr(value, "__dict__"):
        return estimate_bytes(vars(value)) + 64
    text = canonical_json(str(value))
    return len(text.encode("utf-8")) + 64


@dataclass
class MemorySnapshot:
    name: str
    entries: int
    peak_entries: int
    max_entries: int | None
    bytes_used: int
    peak_bytes: int
    max_bytes: int | None
    rejections: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "entries": self.entries,
            "peak_entries": self.peak_entries,
            "max_entries": self.max_entries,
            "bytes": self.bytes_used,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "rejections": self.rejections,
        }


class BoundedMap:
    """Dict-like registry with simultaneous count and estimated-byte caps."""

    def __init__(
        self,
        name: str,
        *,
        max_entries: int | None = 10_000,
        max_bytes: int | None = 16 * 1024 * 1024,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: dict[str, Any] = {}
        self._bytes = 0
        self._key_bytes: dict[str, int] = {}
        self.peak_entries = 0
        self.peak_bytes = 0
        self.rejections = 0
        self._record_peak()

    def _record_peak(self) -> None:
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def put(self, key: str, value: Any) -> Any:
        item_bytes = estimate_bytes(key) + estimate_bytes(value)
        replacing = key in self._items
        old_charged_bytes = self._key_bytes.get(key, 0) if replacing else 0
        projected_entries = len(self._items) if replacing else len(self._items) + 1
        projected_bytes = self._bytes - old_charged_bytes + item_bytes
        if self.max_entries is not None and projected_entries > self.max_entries:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_entries,
                current_entries=len(self._items),
                limit_bytes=self.max_bytes,
                current_bytes=self._bytes,
                requested_bytes=item_bytes,
            )
        if self.max_bytes is not None and projected_bytes > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_entries,
                current_entries=len(self._items),
                limit_bytes=self.max_bytes,
                current_bytes=self._bytes,
                requested_bytes=item_bytes,
            )
        self._items[key] = value
        self._key_bytes[key] = item_bytes
        self._bytes = projected_bytes
        self._record_peak()
        return value

    def setdefault(self, key: str, factory: Any) -> Any:
        if key in self._items:
            return self._items[key]
        value = factory() if callable(factory) else factory
        self.put(key, value)
        return value

    def get(self, key: str, default: Any = None) -> Any:
        return self._items.get(key, default)

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._items:
            return default
        value = self._items.pop(key)
        charged_bytes = self._key_bytes.pop(key, estimate_bytes(key) + estimate_bytes(value))
        self._bytes -= charged_bytes
        return value

    def __getitem__(self, key: str) -> Any:
        return self._items[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.put(key, value)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def items(self):
        return self._items.items()

    def keys(self):
        return self._items.keys()

    def values(self):
        return self._items.values()

    def snapshot(self) -> MemorySnapshot:
        return MemorySnapshot(
            name=self.name,
            entries=len(self._items),
            peak_entries=self.peak_entries,
            max_entries=self.max_entries,
            bytes_used=self._bytes,
            peak_bytes=self.peak_bytes,
            max_bytes=self.max_bytes,
            rejections=self.rejections,
        )

    def to_dict(self) -> dict[str, Any]:
        return self.snapshot().to_dict()


class BoundedQueue:
    """FIFO queue with depth and estimated-byte hard limits."""

    def __init__(
        self,
        name: str,
        *,
        max_depth: int | None = 10_000,
        max_bytes: int | None = 16 * 1024 * 1024,
    ) -> None:
        self.name = name
        self.max_depth = max_depth
        self.max_bytes = max_bytes
        self._queue: Deque[Any] = deque()
        self._bytes = 0
        self._charged_sizes: dict[int, int] = {}
        self.peak_depth = 0
        self.peak_bytes = 0
        self.rejections = 0
        self._record_peak()

    def _record_peak(self) -> None:
        self.peak_depth = max(self.peak_depth, len(self._queue))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def push(self, item: Any) -> Any:
        item_bytes = estimate_bytes(item)
        projected_depth = len(self._queue) + 1
        projected_bytes = self._bytes + item_bytes
        if self.max_depth is not None and projected_depth > self.max_depth:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_depth,
                current_entries=len(self._queue),
                limit_bytes=self.max_bytes,
                current_bytes=self._bytes,
                requested_bytes=item_bytes,
            )
        if self.max_bytes is not None and projected_bytes > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_depth,
                current_entries=len(self._queue),
                limit_bytes=self.max_bytes,
                current_bytes=self._bytes,
                requested_bytes=item_bytes,
            )
        self._queue.append(item)
        self._bytes += item_bytes
        self._charged_sizes[id(item)] = item_bytes
        self._record_peak()
        return item

    def pop_left(self) -> Any:
        item = self._queue.popleft()
        charged_bytes = self._charged_sizes.pop(id(item), estimate_bytes(item))
        self._bytes -= charged_bytes
        return item

    def discard(self, item: Any) -> bool:
        """Remove a specific queued object after direct application."""
        try:
            self._queue.remove(item)
        except ValueError:
            return False
        charged_bytes = self._charged_sizes.pop(id(item), estimate_bytes(item))
        self._bytes -= charged_bytes
        return True

    def peek(self) -> Any:
        return self._queue[0]

    def drain(self, max_items: int | None = None) -> list[Any]:
        if max_items is None:
            max_items = len(self._queue)
        return [self.pop_left() for _ in range(min(max_items, len(self._queue)))]

    def __len__(self) -> int:
        return len(self._queue)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._queue)

    def __bool__(self) -> bool:
        return bool(self._queue)

    def snapshot(self) -> MemorySnapshot:
        return MemorySnapshot(
            name=self.name,
            entries=len(self._queue),
            peak_entries=self.peak_depth,
            max_entries=self.max_depth,
            bytes_used=self._bytes,
            peak_bytes=self.peak_bytes,
            max_bytes=self.max_bytes,
            rejections=self.rejections,
        )

    def to_dict(self) -> dict[str, Any]:
        return self.snapshot().to_dict()


class TraceRecorder:
    """Append-only deterministic event trace, optionally mirrored to JSONL."""

    def __init__(self, path: str | None = None, *, max_memory_events: int = 20_000) -> None:
        self.path = path
        self._handle = open(path, "w", encoding="utf-8") if path else None
        self.events: Deque[dict[str, Any]] = deque(maxlen=max_memory_events)
        self.sequence = 0

    def record(self, event_type: str, at_ms: int | float | None = None, **details: Any) -> dict[str, Any]:
        self.sequence += 1
        event = {
            "seq": self.sequence,
            "at_ms": at_ms if at_ms is not None else details.pop("now_ms", 0),
            "type": event_type,
            **details,
        }
        self.events.append(event)
        if self._handle is not None:
            self._handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
            self._handle.flush()
        return event

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def __enter__(self) -> "TraceRecorder":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
