"""Optional real Spark/Delta tests: RUN_SPARK_TESTS=1 python -m unittest discover -s tests -v."""
import json
import os
import tempfile
import unittest
from pathlib import Path


@unittest.skipUnless(os.getenv("RUN_SPARK_TESTS") == "1", "enable with RUN_SPARK_TESTS=1")
class SparkIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from bikeshare.spark_common import session
        cls.spark = session("BikeShareTest")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fixture(self):
        good = {"station_id": "A", "num_bikes_available": 0, "num_docks_available": 3,
                "num_ebikes_available": 0, "is_installed": 1, "is_renting": 1, "is_returning": 1,
                "source_updated": 1767225600, "last_reported": 1767225500,
                "collected_at": "2026-01-01T00:00:45+00:00"}
        rows = [(json.dumps(good), "test-topic", 0, 0),
                (json.dumps(good), "test-topic", 0, 1),
                (json.dumps({**good, "source_updated": 1767225660}), "test-topic", 0, 2),
                (json.dumps({**good, "num_bikes_available": -1}), "test-topic", 0, 3),
                ("not json", "test-topic", 0, 4)]
        return self.spark.createDataFrame(rows, "value string, topic string, partition int, offset long")

    def test_validation_and_business_metrics(self):
        from bikeshare.silver import parse, split_and_deduplicate
        from bikeshare.gold import operational, metrics
        valid, bad = split_and_deduplicate(parse(self.fixture()))
        self.assertEqual(valid.count(), 2)
        self.assertEqual(bad.count(), 2)
        self.assertEqual({r.station_id for r in valid.collect()}, {"A"})
        row = metrics(operational(valid), ["event_time"]).first()
        self.assertEqual(row.bike_shortages, 1)
        self.assertEqual(row.dock_shortages, 0)
        self.assertEqual(row.rental_availability_pct, 0.0)
        self.assertEqual(row.return_availability_pct, 100.0)

    def test_delta_retry_does_not_duplicate(self):
        from bikeshare.silver import parse, process_batch
        batch = parse(self.fixture())
        with tempfile.TemporaryDirectory() as tmp:
            fact, quarantine = Path(tmp) / "fact", Path(tmp) / "bad"
            process_batch(batch, 0, fact, quarantine)
            process_batch(batch, 1, fact, quarantine)
            self.assertEqual(self.spark.read.format("delta").load(str(fact)).count(), 2)
            self.assertEqual(self.spark.read.format("delta").load(str(quarantine)).count(), 2)

    def test_timestamp_quality_and_clock_skew(self):
        from bikeshare.silver import parse, split_and_deduplicate, MAX_CLOCK_SKEW_SECONDS
        # 2026-01-01 at 00:00:45 UTC, all historical rows remain eligible.
        collected = 1767225645
        good = {"station_id": "A", "num_bikes_available": 1, "num_docks_available": 0,
                "is_installed": 1, "is_renting": 1, "is_returning": 1,
                "source_updated": collected + MAX_CLOCK_SKEW_SECONDS,
                "collected_at": "2026-01-01T00:00:45+00:00"}
        rows = [(json.dumps(good), "test-topic", 0, 0),
                (json.dumps({**good, "source_updated": collected + MAX_CLOCK_SKEW_SECONDS + 1}),
                 "test-topic", 0, 1),
                (json.dumps({**good, "source_updated": -1}), "test-topic", 0, 2),
                (json.dumps({**good, "collected_at": "not a timestamp"}), "test-topic", 0, 3),
                ("null", "test-topic", 0, 4)]
        batch = self.spark.createDataFrame(rows, "value string, topic string, partition int, offset long")
        valid, bad = split_and_deduplicate(parse(batch))
        kept = valid.collect()
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0].offset, 0)
        self.assertIsNone(kept[0].num_ebikes_available)
        rejected = {row.offset: row.rejection_reason for row in bad.collect()}
        self.assertIn("source_timestamp_after_collection", rejected[1])
        self.assertIn("invalid_source_timestamp", rejected[2])
        self.assertIn("invalid_collection_timestamp", rejected[3])
        self.assertIn("malformed_json", rejected[4])

    def test_dimension_refresh_does_not_regress(self):
        from unittest.mock import patch
        from bikeshare.dimension import refresh
        from bikeshare import config
        from bikeshare.domain import atomic_json

        def metadata(timestamp, name):
            return {"collected_at": "2026-01-01T00:01:00+00:00",
                    "payload": {"last_updated": timestamp, "data": {"stations": [
                        {"station_id": " A ", "name": name, "lat": 40.0, "lon": -74.0, "capacity": 25}
                    ]}}}

        with tempfile.TemporaryDirectory() as tmp:
            dim, snapshot = Path(tmp) / "dim", Path(tmp) / "metadata.json"
            with patch.object(config, "DIM", dim):
                atomic_json(snapshot, metadata(1767225600, "Current"))
                refresh(self.spark, snapshot)
                atomic_json(snapshot, metadata(1767225500, "Old"))
                refresh(self.spark, snapshot)
                rows = self.spark.read.format("delta").load(str(dim)).collect()
                self.assertEqual([(row.station_id, row.name) for row in rows], [("A", "Current")])

    def test_benchmark_case_recovers_partial_write(self):
        from bikeshare.benchmark import benchmark_case
        with tempfile.TemporaryDirectory() as tmp:
            result = benchmark_case(self.spark, 1000, 4, 1, Path(tmp))
        self.assertEqual(result["initial_input_rows"], 1060)
        self.assertEqual(result["verified_final_fact_rows"], 1100)
        self.assertEqual(result["verified_final_distinct_event_ids"], 1100)
        self.assertEqual(result["verified_quarantine_rows"], 11)
        self.assertTrue(result["injected_failure_recovered"])
