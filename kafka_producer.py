import requests
import json
from datetime import datetime, timezone
from confluent_kafka import Producer

# 1. Connect to Kafka
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True
})

topic = "station-status"

# 2. Fetch live data
url = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"

response = requests.get(url, timeout=30)
response.raise_for_status()

data = response.json()
stations = data["data"]["stations"]

collected_at = datetime.now(timezone.utc).isoformat()

# 3. Track delivery results
counts = {"delivered": 0, "failed": 0}
partition_counts = {}

def delivery_report(err, msg):
    if err is not None:
        counts["failed"] += 1
        print("Delivery failed:", err)

    else:
        counts["delivered"] += 1
        partition = msg.partition()

        partition_counts[partition] = (
            partition_counts.get(partition, 0) + 1
        )

# 4. Publish individual station observations
for station in stations:

    event = {
        **station,
        "collected_at": collected_at,
        "source_updated": data.get("last_updated")
    }

    producer.produce(
        topic,
        key=station["station_id"],
        value=json.dumps(event),
        on_delivery=delivery_report
    )

    producer.poll(0)

# 5. Wait for outstanding messages
remaining = producer.flush(30)

# 6. Display results
print("Station records fetched:", len(stations))
print("Messages delivered:", counts["delivered"])
print("Failed deliveries:", counts["failed"])
print("Pending messages:", remaining)
print("Partition distribution:", partition_counts)

if remaining > 0 or counts["failed"] > 0:
    raise RuntimeError("Some messages were not delivered")