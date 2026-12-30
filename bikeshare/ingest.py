"""GBFS -> immutable Bronze JSON -> Kafka, one event per station."""
import argparse
import json
import logging
import time

from . import config as C
from .domain import archive_snapshot, atomic_json, poll_interval, read_json, snapshot_parts, station_event, utc_now

LOG = logging.getLogger(__name__)


def fetch_feed(feed):
    import requests
    url = f"{C.GBFS_BASE}/{feed}.json"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    payload = response.json()
    snapshot_parts(payload)
    return url, payload


def ensure_topic():
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka import KafkaException, KafkaError
    admin = AdminClient({"bootstrap.servers": C.BROKER})
    metadata = admin.list_topics(timeout=10)
    if C.TOPIC not in metadata.topics:
        try:
            admin.create_topics([NewTopic(C.TOPIC, num_partitions=3, replication_factor=1)])[C.TOPIC].result(timeout=15)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    LOG.info("Kafka topic ready: %s", C.TOPIC)


def make_producer():
    from confluent_kafka import Producer
    return Producer({
        "bootstrap.servers": C.BROKER,
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 30000,
    })


def publish_snapshot(producer, force=False):
    url, payload = fetch_feed("station_status")
    updated, stations = snapshot_parts(payload)
    # Don't publish the same successfully acknowledged snapshot after a restart.
    cursor = read_json(C.CURSOR) if C.CURSOR.exists() else {}
    same_source = cursor.get("topic") == C.TOPIC and cursor.get("broker") == C.BROKER
    if same_source and updated == cursor.get("source_updated") and not force:
        LOG.info("Unchanged snapshot: %s", updated)
        return poll_interval(payload)
    now = utc_now()
    archive = archive_snapshot(C.DATA, "station_status", url, payload, now)
    counts = {"delivered": 0, "failed": 0}

    def report(error, _message):
        if error:
            counts["failed"] += 1
            LOG.error("Kafka delivery: %s", error)
        else:
            counts["delivered"] += 1

    for station in stations:
        event = station_event(station, updated, now.isoformat())
        deadline = time.monotonic() + 30
        while True:
            try:
                producer.produce(C.TOPIC, key=event["station_id"],
                                 value=json.dumps(event), on_delivery=report)
                break
            except BufferError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Kafka producer queue stayed full")
                producer.poll(0.5)
        producer.poll(0)
    pending = producer.flush(40)
    if pending or counts["failed"] or counts["delivered"] != len(stations):
        raise RuntimeError(f"Incomplete delivery: {counts}, pending={pending}; snapshot not checkpointed")
    atomic_json(C.CURSOR, {"source_updated": updated, "collected_at": now.isoformat(),
                           "topic": C.TOPIC, "broker": C.BROKER})
    LOG.info("Archive=%s delivered=%s failed=%s", archive, counts["delivered"], counts["failed"])
    return poll_interval(payload)


def refresh_information():
    url, payload = fetch_feed("station_information")
    return archive_snapshot(C.DATA, "station_information", url, payload, utc_now())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--force", action="store_true", help="Republish one snapshot even if acknowledged")
    args = parser.parse_args()
    if args.force and not args.once:
        parser.error("--force requires --once")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_topic()
    producer = make_producer()
    try:
        while True:
            try:
                delay = publish_snapshot(producer, args.force)
            except Exception:
                if args.once:
                    raise
                LOG.exception("Ingestion failed; retrying in 60 seconds")
                delay = 60
            if args.once:
                break
            time.sleep(delay)
    except KeyboardInterrupt:
        LOG.info("Producer interrupted")
    finally:
        producer.flush(40)


if __name__ == "__main__":
    main()
