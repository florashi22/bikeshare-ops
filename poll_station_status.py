import requests
import json
import time
from datetime import datetime, timezone
from pathlib import Path

url = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"

raw_dir = Path("data/raw/station_status")
raw_dir.mkdir(parents=True, exist_ok=True)

last_seen = None

# Test three collection attempts
for i in range(3):

    wait_seconds = 60

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()

        data = response.json()

        stations = data["data"]["stations"]
        source_updated = data.get("last_updated")
        collected_at = datetime.now(timezone.utc)

        wait_seconds = max(60, int(data.get("ttl", 60)))

        # Avoid saving the same source snapshot twice
        if source_updated is not None and source_updated == last_seen:
            print("No new snapshot. Skipping.")

        else:
            filename = collected_at.strftime(
                "%Y%m%d_%H%M%S_%f"
            ) + ".json"

            with open(raw_dir / filename, "w") as f:
                json.dump({
                    "collected_at": collected_at.isoformat(),
                    "source_url": url,
                    "payload": data
                }, f)

            last_seen = source_updated

            print(f"Collected {len(stations)} station records")
            print(f"Collection time: {collected_at}")
            print(f"Saved: {filename}")

    except (requests.RequestException, ValueError, KeyError) as e:
        print(f"Collection failed: {e}")

    if i < 2:
        print(f"Waiting {wait_seconds} seconds...\n")
        time.sleep(wait_seconds)

print("Collection test completed.")