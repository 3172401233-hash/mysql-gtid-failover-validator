"""MySQL-style GTID parsing, interval sets, and bounded memory accounting."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .bounded import estimate_bytes
from .errors import CapacityExceeded


@dataclass(frozen=True, order=True)
class GTID:
    uuid: str
    sequence: int

    def __str__(self) -> str:
        return f"{self.uuid}:{self.sequence}"

    @classmethod
    def parse(cls, text: str) -> "GTID":
        try:
            uuid, sequence_text = text.strip().split(":", 1)
            return cls(uuid, int(sequence_text))
        except (ValueError, AttributeError) as exc:
            raise ValueError(f"invalid GTID: {text!r}") from exc


def parse_gtid_set(text: str) -> dict[str, list[tuple[int, int]]]:
    result: dict[str, list[tuple[int, int]]] = {}
    for chunk in text.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        uuid, intervals_text = chunk.split(":", 1)
        intervals: list[tuple[int, int]] = []
        for part in intervals_text.split(":"):
            if "-" in part:
                left, right = part.split("-", 1)
                intervals.append((int(left), int(right)))
            else:
                value = int(part)
                intervals.append((value, value))
        result[uuid] = normalize_intervals(intervals)
    return result


def normalize_intervals(intervals: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    normalized: list[tuple[int, int]] = []
    for left, right in sorted((int(a), int(b)) for a, b in intervals):
        if left > right:
            left, right = right, left
        if not normalized or left > normalized[-1][1] + 1:
            normalized.append((left, right))
        else:
            normalized[-1] = (normalized[-1][0], max(normalized[-1][1], right))
    return normalized


class BoundedGTIDSet:
    """Interval-compressed GTID set with hard fragment, sequence, and byte caps."""

    def __init__(
        self,
        name: str = "gtid_set",
        *,
        max_intervals: int = 4_096,
        max_sequences: int = 1_000_000,
        max_bytes: int = 256 * 1024,
    ) -> None:
        self.name = name
        self.max_intervals = max_intervals
        self.max_sequences = max_sequences
        self.max_bytes = max_bytes
        self._intervals: dict[str, list[tuple[int, int]]] = {}
        self.peak_intervals = 0
        self.peak_sequences = 0
        self.peak_bytes = 0
        self.rejections = 0
        self._record_peak()

    def _record_peak(self) -> None:
        interval_count = sum(len(items) for items in self._intervals.values())
        sequence_count = self.sequence_count()
        byte_count = estimate_bytes(self._intervals)
        self.peak_intervals = max(self.peak_intervals, interval_count)
        self.peak_sequences = max(self.peak_sequences, sequence_count)
        self.peak_bytes = max(self.peak_bytes, byte_count)

    def sequence_count(self) -> int:
        return sum(right - left + 1 for intervals in self._intervals.values() for left, right in intervals)

    def interval_count(self) -> int:
        return sum(len(intervals) for intervals in self._intervals.values())

    def byte_size(self) -> int:
        return estimate_bytes(self._intervals)

    def _ensure_capacity(self, candidate: dict[str, list[tuple[int, int]]]) -> None:
        interval_count = sum(len(items) for items in candidate.values())
        sequence_count = sum(r - l + 1 for items in candidate.values() for l, r in items)
        byte_count = estimate_bytes(candidate)
        if self.max_intervals is not None and interval_count > self.max_intervals:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_intervals,
                current_entries=self.interval_count(),
                limit_bytes=self.max_bytes,
                current_bytes=self.byte_size(),
                requested_bytes=byte_count,
            )
        if self.max_sequences is not None and sequence_count > self.max_sequences:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_sequences,
                current_entries=self.sequence_count(),
                limit_bytes=self.max_bytes,
                current_bytes=self.byte_size(),
                requested_bytes=byte_count,
            )
        if self.max_bytes is not None and byte_count > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                self.name,
                limit_entries=self.max_intervals,
                current_entries=self.interval_count(),
                limit_bytes=self.max_bytes,
                current_bytes=self.byte_size(),
                requested_bytes=byte_count,
            )

    def add(self, gtid: GTID | str) -> "BoundedGTIDSet":
        if isinstance(gtid, str):
            gtid = GTID.parse(gtid)
        candidate = {uuid: list(intervals) for uuid, intervals in self._intervals.items()}
        candidate.setdefault(gtid.uuid, []).append((gtid.sequence, gtid.sequence))
        candidate[gtid.uuid] = normalize_intervals(candidate[gtid.uuid])
        self._ensure_capacity(candidate)
        self._intervals = candidate
        self._record_peak()
        return self

    def add_set_text(self, text: str) -> "BoundedGTIDSet":
        for uuid, intervals in parse_gtid_set(text).items():
            for left, right in intervals:
                for sequence in range(left, right + 1):
                    self.add(GTID(uuid, sequence))
        return self

    def contains(self, gtid: GTID | str) -> bool:
        if isinstance(gtid, str):
            gtid = GTID.parse(gtid)
        for left, right in self._intervals.get(gtid.uuid, []):
            if left <= gtid.sequence <= right:
                return True
        return False

    def contains_set(self, other: "BoundedGTIDSet") -> bool:
        for uuid, intervals in other._intervals.items():
            own = self._intervals.get(uuid, [])
            for target_left, target_right in intervals:
                cursor = target_left
                for left, right in own:
                    if right < cursor:
                        continue
                    if left > cursor:
                        return False
                    cursor = max(cursor, right + 1)
                    if cursor > target_right:
                        break
                if cursor <= target_right:
                    return False
        return True

    def missing_intervals(self, other: "BoundedGTIDSet") -> dict[str, list[tuple[int, int]]]:
        missing: dict[str, list[tuple[int, int]]] = {}
        for uuid, target_intervals in other._intervals.items():
            own = self._intervals.get(uuid, [])
            for target_left, target_right in target_intervals:
                cursor = target_left
                for left, right in own:
                    if right < cursor:
                        continue
                    if left > cursor:
                        missing.setdefault(uuid, []).append((cursor, min(left - 1, target_right)))
                    cursor = max(cursor, right + 1)
                    if cursor > target_right:
                        break
                if cursor <= target_right:
                    missing.setdefault(uuid, []).append((cursor, target_right))
        return {uuid: normalize_intervals(intervals) for uuid, intervals in missing.items()}

    def missing_gtids(self, other: "BoundedGTIDSet") -> list[GTID]:
        result: list[GTID] = []
        for uuid, intervals in self.missing_intervals(other).items():
            for left, right in intervals:
                result.extend(GTID(uuid, sequence) for sequence in range(left, right + 1))
        return result

    def union(self, other: "BoundedGTIDSet") -> "BoundedGTIDSet":
        combined = BoundedGTIDSet(
            f"{self.name}+{other.name}",
            max_intervals=self.max_intervals,
            max_sequences=self.max_sequences,
            max_bytes=self.max_bytes,
        )
        for uuid, intervals in self._intervals.items():
            combined._intervals[uuid] = list(intervals)
        for uuid, intervals in other._intervals.items():
            combined._intervals.setdefault(uuid, []).extend(intervals)
            combined._intervals[uuid] = normalize_intervals(combined._intervals[uuid])
        combined._ensure_capacity(combined._intervals)
        combined._record_peak()
        return combined

    def as_text(self) -> str:
        parts = []
        for uuid in sorted(self._intervals):
            interval_text = ":".join(f"{left}" if left == right else f"{left}-{right}" for left, right in self._intervals[uuid])
            parts.append(f"{uuid}:{interval_text}")
        return ",".join(parts)

    def intervals(self) -> dict[str, list[tuple[int, int]]]:
        return {uuid: list(items) for uuid, items in self._intervals.items()}

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "gtid_set": self.as_text(),
            "interval_count": self.interval_count(),
            "peak_intervals": self.peak_intervals,
            "max_intervals": self.max_intervals,
            "sequence_count": self.sequence_count(),
            "peak_sequences": self.peak_sequences,
            "max_sequences": self.max_sequences,
            "bytes": self.byte_size(),
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "rejections": self.rejections,
        }

    def __eq__(self, other: object) -> bool:
        return isinstance(other, BoundedGTIDSet) and self._intervals == other._intervals

    def __repr__(self) -> str:
        return f"BoundedGTIDSet({self.as_text()!r})"
