"""One command to collect, process, and publish the local dashboard."""
import argparse
import logging
import time

from . import config as C
from .ingest import ensure_topic, make_producer, publish_snapshot, refresh_information

LOG = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--continuous", action="store_true", help="Repeat on the GBFS feed's TTL")
    parser.add_argument("--force", action="store_true", help="Republish the current snapshot (dedup test)")
    args = parser.parse_args()
    if args.force and args.continuous:
        parser.error("--force is for a single run")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    # Wait for the broker started by Docker Compose.
    for attempt in range(5):
        try:
            ensure_topic()
            break
        except Exception:
            if attempt == 4:
                raise
            LOG.warning("Waiting for Kafka (%s/5)", attempt + 1)
            time.sleep(3)

    from .dimension import refresh
    from .gold import build
    from .silver import run
    from .spark_common import session
    producer = make_producer()
    spark = session("BikeSharePipeline", with_kafka=True)
    try:
        while True:
            started = time.monotonic()
            delay = 60
            try:
                delay = publish_snapshot(producer, args.force)
                run(spark, once=True)
                refresh(spark, refresh_information())
                build(spark)
            except Exception:
                LOG.exception("Pipeline cycle failed")
                if not args.continuous:
                    raise
            if not args.continuous:
                break
            time.sleep(max(0, delay - (time.monotonic() - started)))
    except KeyboardInterrupt:
        LOG.info("Stopping pipeline")
    finally:
        producer.flush(40)
        spark.stop()


if __name__ == "__main__":
    main()
