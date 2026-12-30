import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bikeshare import config as C
from bikeshare.domain import read_json
from bikeshare.ingest import publish_snapshot


class FakeProducer:
    def __init__(self, fail=False):
        self.events = []
        self.fail = fail

    def produce(self, topic, key, value, on_delivery):
        self.events.append((topic, key, value))
        on_delivery("simulated delivery failure" if self.fail else None, None)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        return 0


class IngestionTests(unittest.TestCase):
    def test_archive_and_cursor_only_after_acknowledgment(self):
        payload = {"last_updated": 1767225600, "ttl": 60,
                   "data": {"stations": [{"station_id": "A"}, {"station_id": "B"}]}}
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            marker = directory / "checkpoints" / "producer.json"
            with patch.object(C, "DATA", directory), patch.object(C, "CURSOR", marker), \
                 patch("bikeshare.ingest.fetch_feed", return_value=("https://example.test", payload)):
                failing = FakeProducer(fail=True)
                with self.assertRaises(RuntimeError):
                    publish_snapshot(failing)
                self.assertFalse(marker.exists())
                self.assertEqual(len(list((directory / "raw/station_status").glob("*.json"))), 1)
                good = FakeProducer()
                self.assertEqual(publish_snapshot(good), 60)
                self.assertEqual(len(good.events), 2)
                self.assertEqual(read_json(marker)["source_updated"], 1767225600)
                self.assertEqual(publish_snapshot(good), 60)
                self.assertEqual(len(good.events), 2)
                publish_snapshot(good, force=True)
                self.assertEqual(len(good.events), 4)
