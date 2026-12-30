"""Shared configuration for the local pipeline."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("BIKESHARE_DATA_DIR", str(ROOT / "data"))).expanduser().resolve()
GBFS_BASE = os.environ.get("GBFS_BASE_URL", "https://gbfs.lyft.com/gbfs/2.3/bkn/en").rstrip("/")
BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "station-status")
FACT = DATA / "silver" / "v2" / "fact_station_status"
DIM = DATA / "silver" / "v2" / "dim_station"
QUARANTINE = DATA / "silver" / "v2" / "quarantine"
CHECKPOINT = DATA / "checkpoints" / "silver_v2"
GOLD = DATA / "gold" / "v2"
DASHBOARD = GOLD / "dashboard.json"
CURSOR = DATA / "checkpoints" / "producer_v2.json"
