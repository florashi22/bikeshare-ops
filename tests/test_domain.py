import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from bikeshare.domain import atomic_json, archive_snapshot, poll_interval, read_json, snapshot_parts, station_event


class DomainTests(unittest.TestCase):
    def test_snapshot_validation(self):
        payload = {"last_updated": 123, "data": {"stations": [{"station_id": "A"}]}}
        self.assertEqual(snapshot_parts(payload), (123, [{"station_id": "A"}]))
        for bad in ({}, {"last_updated": True, "data": {"stations": [{}]}},
                    {"last_updated": 123, "data": {"stations": []}},
                    {"last_updated": 123, "data": {"stations": [1]}}):
            with self.assertRaises(ValueError):
                snapshot_parts(bad)

    def test_event_identity_stable_on_replay(self):
        a = station_event({"station_id": " A ", "num_bikes_available": 0}, 123, "first")
        b = station_event({"station_id": "A", "num_bikes_available": 0}, 123, "second")
        self.assertEqual(a["event_id"], b["event_id"])
        self.assertNotEqual(b["event_id"], station_event({"station_id": "A"}, 124, "second")["event_id"])
        self.assertIsNone(station_event({}, 123, "first")["event_id"])

    def test_poll_interval(self):
        self.assertEqual(poll_interval({"ttl": 10}), 60)
        self.assertEqual(poll_interval({"ttl": 120}), 120)
        self.assertEqual(poll_interval({"ttl": None}), 60)

    def test_atomic_json_replaces_without_temporary_files(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "nested" / "snapshot.json"
            atomic_json(path, {"v": 1})
            atomic_json(path, {"v": 2})
            self.assertEqual(read_json(path), {"v": 2})
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_raw_archive_has_lineage(self):
        with tempfile.TemporaryDirectory() as folder:
            path = archive_snapshot(Path(folder), "station_status", "https://example.test/",
                                    {"last_updated": 123}, datetime(2026, 1, 1, tzinfo=timezone.utc))
            data = read_json(path)
            self.assertEqual(data["source_url"], "https://example.test/")
            self.assertEqual(data["payload"]["last_updated"], 123)
            self.assertIn("collected_at", data)


if __name__ == "__main__":
    unittest.main()
