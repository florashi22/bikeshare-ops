import unittest

from bikeshare.benchmark import check_equal, summarize, workload_counts


class BenchmarkPlanTests(unittest.TestCase):
    def test_workload_scale(self):
        for size in (1_000_000, 5_000_000, 10_000_000):
            plan = workload_counts(size)
            self.assertEqual(plan["unique"], size)
            self.assertEqual(plan["duplicates"], size // 20)
            self.assertEqual(plan["invalid"], size // 100)
            self.assertEqual(plan["incremental_unique"], 50_000)
        with self.assertRaises(ValueError):
            workload_counts(99)

    def test_medians_separate_settings(self):
        common = {"unique_initial_events": 10_000, "recovery_retry_seconds": 2}
        rows = [
            {**common, "shuffle_partitions": 4, "initial_processing_seconds": 2, "initial_rows_per_second": 5000},
            {**common, "shuffle_partitions": 4, "initial_processing_seconds": 4, "initial_rows_per_second": 2500},
            {**common, "shuffle_partitions": 8, "initial_processing_seconds": 1, "initial_rows_per_second": 10000},
        ]
        summary = summarize(rows)
        self.assertEqual(summary[0]["median_initial_seconds"], 3)
        self.assertEqual(summary[0]["median_initial_rows_per_second"], 3750)
        self.assertEqual(summary[1]["median_initial_seconds"], 1)
        self.assertEqual(summary[1]["trials"], 1)

    def test_count_mismatch_fails(self):
        check_equal((10, 10), (10, 10), "facts")
        with self.assertRaises(AssertionError):
            check_equal((10, 9), (10, 10), "facts")
