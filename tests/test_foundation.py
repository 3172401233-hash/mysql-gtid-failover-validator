import tempfile
import unittest
from pathlib import Path

from mysql_gtid_failover_validator.bounded import BoundedMap, BoundedQueue, TraceRecorder
from mysql_gtid_failover_validator.errors import CapacityExceeded
from mysql_gtid_failover_validator.gtid import GTID, BoundedGTIDSet, parse_gtid_set
from mysql_gtid_failover_validator.metrics import percentile, ratio


class GTIDTests(unittest.TestCase):
    def test_parse_and_format(self):
        gtid = GTID.parse("uuid-a:42")
        self.assertEqual(gtid.uuid, "uuid-a")
        self.assertEqual(gtid.sequence, 42)
        self.assertEqual(str(gtid), "uuid-a:42")

    def test_interval_merge_contains_and_missing(self):
        gtid_set = BoundedGTIDSet("test")
        for sequence in range(1, 13):
            gtid_set.add(f"uuid-a:{sequence}")
        gtid_set.add("uuid-a:13")
        self.assertTrue(gtid_set.contains("uuid-a:13"))
        self.assertEqual(gtid_set.as_text(), "uuid-a:1-13")

        other = BoundedGTIDSet("other")
        other.add_set_text("uuid-a:1-13,uuid-b:1-2")
        missing = gtid_set.missing_gtids(other)
        self.assertEqual([str(item) for item in missing], ["uuid-b:1", "uuid-b:2"])

    def test_parse_gtid_set_supports_intervals(self):
        parsed = parse_gtid_set("uuid-a:1-3:5,uuid-b:9")
        self.assertEqual(parsed, {"uuid-a": [(1, 3), (5, 5)], "uuid-b": [(9, 9)]})

    def test_gtid_entry_cap_is_real(self):
        gtid_set = BoundedGTIDSet("cap", max_intervals=2, max_sequences=100, max_bytes=4096)
        gtid_set.add("uuid-a:1")
        gtid_set.add("uuid-b:1")
        with self.assertRaises(CapacityExceeded):
            gtid_set.add("uuid-c:1")
        self.assertEqual(gtid_set.rejections, 1)
        self.assertEqual(gtid_set.peak_intervals, 2)

    def test_gtid_byte_cap_is_real(self):
        gtid_set = BoundedGTIDSet("byte-cap", max_intervals=100, max_sequences=1000, max_bytes=80)
        with self.assertRaises(CapacityExceeded):
            gtid_set.add("uuid-with-a-very-long-identifier-prefix:100000")
        self.assertGreater(gtid_set.rejections, 0)


class BoundedContainerTests(unittest.TestCase):
    def test_bounded_map_count_and_byte_caps(self):
        registry = BoundedMap("map", max_entries=2, max_bytes=10_000)
        registry.put("a", {"value": 1})
        registry.put("b", {"value": 2})
        with self.assertRaises(CapacityExceeded):
            registry.put("c", {"value": 3})
        self.assertEqual(registry.rejections, 1)
        self.assertEqual(registry.peak_entries, 2)

        byte_registry = BoundedMap("bytes", max_entries=10, max_bytes=120)
        with self.assertRaises(CapacityExceeded):
            byte_registry.put("large", {"payload": "x" * 200})
        self.assertGreater(byte_registry.rejections, 0)

    def test_bounded_queue_fifo_and_discard(self):
        queue = BoundedQueue("queue", max_depth=2, max_bytes=10_000)
        first = {"id": 1}
        second = {"id": 2}
        queue.push(first)
        queue.push(second)
        with self.assertRaises(CapacityExceeded):
            queue.push({"id": 3})
        self.assertIs(queue.pop_left(), first)
        self.assertTrue(queue.discard(second))
        self.assertEqual(len(queue), 0)
        self.assertEqual(queue.peak_depth, 2)

    def test_trace_recorder_writes_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.jsonl"
            recorder = TraceRecorder(str(path))
            recorder.record("event.one", 10, key="value")
            recorder.record("event.two", 20)
            recorder.close()
            lines = path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertIn('"type": "event.one"', lines[0])
            self.assertIn('"at_ms": 10', lines[0])


class MetricsTests(unittest.TestCase):
    def test_percentile_and_ratio(self):
        values = list(range(1, 101))
        self.assertAlmostEqual(percentile(values, 0.50), 50.5)
        self.assertAlmostEqual(percentile(values, 0.99), 99.01)
        self.assertEqual(ratio(3, 4), 0.75)
        self.assertEqual(ratio(1, 0), float("inf"))


if __name__ == "__main__":
    unittest.main()
