"""Kafka -> parsed data -> quarantine + durable, deduplicated Delta facts."""
import argparse
import logging

from pyspark import StorageLevel
from pyspark.sql import functions as F, types as T, Window
from . import config as C
from .spark_common import insert_new, session

LOG = logging.getLogger(__name__)
# Preserve historical arrivals while rejecting implausible future timestamps.
MAX_CLOCK_SKEW_SECONDS = 300
SCHEMA = T.StructType([
    T.StructField("station_id", T.StringType()),
    *[T.StructField(name, T.IntegerType()) for name in (
        "num_bikes_available", "num_bikes_disabled", "num_docks_available",
        "num_docks_disabled", "num_ebikes_available", "is_installed",
        "is_renting", "is_returning")],
    T.StructField("last_reported", T.LongType()),
    T.StructField("source_updated", T.LongType()),
    T.StructField("collected_at", T.StringType()),
    T.StructField("event_id", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])


def parse(raw):
    parsed = (raw.select(F.col("value").cast("string").alias("raw_json"),
                         "topic", "partition", "offset")
              .withColumn("data", F.from_json("raw_json", SCHEMA,
                         {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}))
              .select("raw_json", "topic", "partition", "offset",
                      (F.col("data").isNotNull() & F.col("data._corrupt_record").isNull()).alias("_json_ok"),
                      "data.*")
              .withColumn("station_id", F.trim("station_id"))
              .withColumn("ingestion_time", F.try_to_timestamp("collected_at")))
    # Limit epoch seconds before conversion to avoid overflowing timestamp arithmetic.
    parsed = (parsed
              .withColumn("event_time", F.timestamp_seconds(F.when(
                  F.col("source_updated").between(1, 253402300799), F.col("source_updated"))))
              .withColumn("station_reported_at", F.timestamp_seconds(F.when(
                  F.col("last_reported").between(1, 253402300799), F.col("last_reported")))))
    def invalid(condition, reason):
        return F.when(~F.coalesce(condition, F.lit(False)), F.lit(reason))
    reasons = [
        invalid(F.col("_json_ok"), "malformed_json"),
        invalid(F.col("station_id").isNotNull() & (F.col("station_id") != ""), "missing_station_id"),
        invalid(F.col("num_bikes_available") >= 0, "invalid_bikes"),
        invalid(F.col("num_docks_available") >= 0, "invalid_docks"),
        invalid(F.col("num_ebikes_available").isNull() |
                ((F.col("num_ebikes_available") >= 0) &
                 (F.col("num_ebikes_available") <= F.col("num_bikes_available"))), "invalid_ebikes"),
        *[invalid(F.col(name).isNull() | (F.col(name) >= 0), "invalid_" + name)
          for name in ("num_bikes_disabled", "num_docks_disabled")],
        *[invalid(F.col(flag).isin(0, 1), "invalid_" + flag)
          for flag in ("is_installed", "is_renting", "is_returning")],
        invalid(F.col("event_time").isNotNull(), "invalid_source_timestamp"),
        invalid(F.col("ingestion_time").isNotNull(), "invalid_collection_timestamp"),
        invalid(F.col("event_time").isNull() | F.col("ingestion_time").isNull() |
                (F.col("event_time").cast("long") <= F.col("ingestion_time").cast("long")
                 + MAX_CLOCK_SKEW_SECONDS), "source_timestamp_after_collection"),
        invalid(F.col("ingestion_time").isNull() |
                (F.col("ingestion_time").cast("long") <= F.current_timestamp().cast("long")
                 + MAX_CLOCK_SKEW_SECONDS), "future_collection_timestamp"),
    ]
    return (parsed.withColumn("rejection_reason", F.concat_ws(";", *reasons))
            .withColumn("ingestion_latency_seconds",
                        F.col("ingestion_time").cast("long") - F.col("event_time").cast("long"))
            .withColumn("processing_time", F.current_timestamp()))


def split_and_deduplicate(batch):
    bad = (batch.filter(F.col("rejection_reason") != "")
           .select("topic", "partition", "offset", "raw_json", "rejection_reason", "processing_time")
           .dropDuplicates(["topic", "partition", "offset"]))
    valid = (batch.filter(F.col("rejection_reason") == "")
             .withColumn("event_id", F.concat_ws(":", F.col("source_updated").cast("string"), F.col("station_id")))
             .drop("raw_json", "_corrupt_record", "_json_ok", "rejection_reason"))
    # Choose the earliest collection for each logical event within this batch.
    order = Window.partitionBy("event_id").orderBy("ingestion_time", "partition", "offset")
    valid = valid.withColumn("_rank", F.row_number().over(order)).filter("_rank = 1").drop("_rank")
    return valid, bad


def process_batch(batch, batch_id, fact_path=C.FACT, quarantine_path=C.QUARANTINE, *, cache_on_disk=False):
    # The live query uses bounded micro-batches. Large synthetic stress batches
    # can explicitly spill the parsed cache to disk to limit JVM heap pressure.
    batch = batch.persist(StorageLevel.DISK_ONLY) if cache_on_disk else batch.persist()
    try:
        valid, bad = split_and_deduplicate(batch)
        # Write both sinks before returning: retries re-run idempotent MERGEs.
        # Even empty first batches establish table schemas.
        insert_new(valid, fact_path, ["event_id"])
        insert_new(bad, quarantine_path, ["topic", "partition", "offset"])
        LOG.info("Committed silver micro-batch %s", batch_id)
    finally:
        batch.unpersist()


def run(spark, once=True):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", C.BROKER)
           .option("subscribe", C.TOPIC)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 50000)
           .option("failOnDataLoss", "true").load())
    writer = (parse(raw).writeStream.outputMode("append")
              .foreachBatch(process_batch)
              .option("checkpointLocation", str(C.CHECKPOINT)))
    query = (writer.trigger(availableNow=True) if once else writer.trigger(processingTime="30 seconds")).start()
    try:
        query.awaitTermination()
        for progress in query.recentProgress:
            LOG.info("Spark batch=%s input_rows=%s duration_ms=%s", progress.get("batchId"),
                     progress.get("numInputRows"), progress.get("durationMs", {}).get("triggerExecution"))
    finally:
        if query.isActive:
            query.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = session("BikeShareSilverV2", with_kafka=True)
    try:
        run(spark, once=not args.continuous)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
