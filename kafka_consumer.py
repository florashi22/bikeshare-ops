from confluent_kafka import Consumer
import json

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "group.id": "bikeshare-consumer-v1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["station-status"])


try:
    count = 0

    while count < 5:

        msg = consumer.poll(10.0)

        if msg is None:
            print("No message received.")
            continue

        if msg.error():
            print("Consumer error:", msg.error())
            continue

        event = json.loads(msg.value().decode("utf-8"))

        print("\nStation ID:", event["station_id"])
        print("Available bikes:", event["num_bikes_available"])
        print("Partition:", msg.partition())
        print("Offset:", msg.offset())

        consumer.commit(message=msg, asynchronous=False)

        count += 1

finally:
    consumer.close()