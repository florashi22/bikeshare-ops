import requests
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "127.0.0.1:9092",
    "enable.idempotence": True
})

url = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"
topic = "station-status"

raw_dir = Path("data/raw/station_status")
raw_dir.mkdir(parents=True, exist_ok=True)

last_seen = None

# Initially test three polling attempts
for attempt in range(3):

    wait_seconds = 60

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()

        data = response.json()
        stations = data["data"]["stations"]

        source_updated = data.get("last_updated")
        now = datetime.now(timezone.utc)
        collected_at = now.isoformat()

        wait_seconds = max(60, int(data.get("ttl", 60)))

        if source_updated is not None and source_updated == last_seen:
            print("Duplicate snapshot. Skipping.")

        else:
            # Save raw API response
            filename = now.strftime("%Y%m%d_%H%M%S_%f") + ".json"

            with open(raw_dir / filename, "w") as f:
                json.dump({
                    "collected_at": collected_at,
                    "source_url": url,
                    "payload": data
                }, f)

            counts = {"delivered": 0, "failed": 0}

            def delivery_report(err, msg):
                if err is not None:
                    counts["failed"] += 1
                    print("Delivery failed:", err)
                else:
                    counts["delivered"] += 1

            # Publish each station observation
            for station in stations:

                snapshot_id = source_updated or collected_at

                event = {
                    **station,
                    "event_id": f"{snapshot_id}:{station['station_id']}",
                    "collected_at": collected_at,
                    "source_updated": source_updated
                }

                producer.produce(
                    topic,
                    key=station["station_id"],
                    value=json.dumps(event),
                    on_delivery=delivery_report
                )

                producer.poll(0)

            remaining = producer.flush(30)

            print("\nCollection time:", collected_at)
            print("Delivered:", counts["delivered"])
            print("Failed:", counts["failed"])
            print("Pending:", remaining)

            if remaining > 0 or counts["failed"] > 0:
                raise RuntimeError("Incomplete Kafka delivery")

            last_seen = source_updated

    except requests.RequestException as e:
        print("API request failed:", e)

    if attempt < 2:
        print(f"Waiting {wait_seconds} seconds...")
        time.sleep(wait_seconds)

print("Streaming test completed.")