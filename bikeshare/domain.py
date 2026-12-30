"""Small, dependency-free ingestion helpers."""
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path


def utc_now():
    return datetime.now(timezone.utc)


def atomic_json(path: Path, obj):
    """Publish a complete JSON file; readers never see partial writes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(obj, handle, ensure_ascii=False, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def read_json(path: Path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def snapshot_parts(payload):
    """Require a usable feed timestamp and station array before publishing."""
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        raise ValueError("GBFS payload/data must be objects")
    updated = payload.get("last_updated")
    if type(updated) is not int or not 0 < updated <= 253402300799:
        raise ValueError("GBFS last_updated must be a positive Unix timestamp")
    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list) or not stations:
        raise ValueError("GBFS station array is missing or empty")
    if not all(isinstance(station, dict) for station in stations):
        raise ValueError("GBFS station array contains a non-object")
    return updated, stations


def poll_interval(payload):
    ttl = payload.get("ttl", 60)
    return max(60, ttl) if type(ttl) is int else 60


def station_event(station, source_updated, collected_at):
    """Canonical business identity: one snapshot per station and source time."""
    raw_id = station.get("station_id")
    station_id = raw_id.strip() if isinstance(raw_id, str) else None
    return {
        **station, "station_id": station_id,
        "event_id": f"{source_updated}:{station_id}" if station_id else None,
        "source_updated": source_updated,
        "collected_at": collected_at,
    }


def archive_snapshot(root, feed, url, payload, now):
    path = root / "raw" / feed / (now.strftime("%Y%m%d_%H%M%S_%f") + ".json")
    atomic_json(path, {"source_url": url, "collected_at": now.isoformat(), "payload": payload})
    return path
