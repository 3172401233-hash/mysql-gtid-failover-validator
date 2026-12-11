import unittest

from mysql_gtid_failover_validator.workload import generate_workload, paired_performance, run_load


class WorkloadTests(unittest.TestCase):
    def test_generated_workload_is_deterministic_and_sorted(self):
        first = generate_workload(seed=80332, order_count=200, billing_count=50)
        second = generate_workload(seed=80332, order_count=200, billing_count=50)
        self.assertEqual(len(first), 250)
        self.assertEqual(len({request.seq for request in first}), 250)
        self.assertEqual([request.at_ms for request in first],
                         sorted(request.at_ms for request in first))
        self.assertEqual([request.base_service_ms for request in first],
                         [request.base_service_ms for request in second])

    def test_paired_slo_meets_task_thresholds(self):
        performance = paired_performance(seed=80332, order_count=1_200, billing_count=400)
        self.assertGreaterEqual(performance["throughput_ratio"], 0.75)
        self.assertLessEqual(performance["p99_ratio"], 1.20)
        self.assertGreaterEqual(performance["orders"]["throughput_ratio"], 0.75)
        self.assertLessEqual(performance["orders"]["p99_ratio"], 1.20)
        self.assertEqual(performance["billing"]["failures"], 0)
        self.assertGreaterEqual(performance["billing"]["throughput_ratio"], 0.75)
        self.assertLessEqual(performance["billing"]["p99_ratio"], 1.20)

    def test_load_run_completes_all_samples(self):
        requests = generate_workload(seed=1, order_count=50, billing_count=10)
        result = run_load(requests, "test")
        self.assertEqual(result.request_count, 60)
        self.assertEqual(result.completed, 60)
        self.assertEqual(result.failures, 0)
        self.assertGreater(result.p99_ms, 0)


if __name__ == "__main__":
    unittest.main()
