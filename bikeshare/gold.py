"""Build operational metrics, station alerts, and an atomic dashboard snapshot."""
import argparse
import json
import logging

from pyspark.sql import functions as F, Window
from delta import DeltaTable
from . import config as C
from .domain import atomic_json, utc_now
from .spark_common import overwrite_delta, session

LOG = logging.getLogger(__name__)


def operational(df):
    return (df.withColumn("rental_eligible", (F.col("is_installed") == 1) & (F.col("is_renting") == 1))
            .withColumn("return_eligible", (F.col("is_installed") == 1) & (F.col("is_returning") == 1))
            .withColumn("bike_shortage", F.col("rental_eligible") & (F.col("num_bikes_available") == 0))
            .withColumn("dock_shortage", F.col("return_eligible") & (F.col("num_docks_available") == 0)))


def metrics(df, groups):
    def n(condition):
        return F.sum(F.when(condition, 1).otherwise(0))
    result = df.groupBy(*groups).agg(
        F.count("*").alias("stations"),
        n(F.col("rental_eligible")).alias("rental_stations"),
        n(F.col("return_eligible")).alias("return_stations"),
        n(F.col("bike_shortage")).alias("bike_shortages"),
        n(F.col("dock_shortage")).alias("dock_shortages"),
        F.sum(F.when(F.col("rental_eligible"), F.col("num_bikes_available")).otherwise(0)).alias("available_bikes"),
        F.sum(F.when(F.col("return_eligible"), F.col("num_docks_available")).otherwise(0)).alias("available_docks"),
        F.avg("ingestion_latency_seconds").alias("mean_ingestion_latency_seconds"),
    )
    for name, denom, shortage in [("rental_availability_pct", "rental_stations", "bike_shortages"),
                                  ("return_availability_pct", "return_stations", "dock_shortages")]:
        result = result.withColumn(name, F.when(F.col(denom) > 0,
            F.round(100.0 * (F.col(denom) - F.col(shortage)) / F.col(denom), 2)))
    return result


def build(spark):
    if not DeltaTable.isDeltaTable(spark, str(C.FACT)):
        raise RuntimeError("No Silver facts yet; run the Silver pipeline first")
    if not DeltaTable.isDeltaTable(spark, str(C.DIM)):
        raise RuntimeError("No station dimension yet; run the pipeline to refresh metadata")
    version = DeltaTable.forPath(spark, str(C.FACT)).history(1).select("version").first()[0]
    facts = spark.read.format("delta").option("versionAsOf", version).load(str(C.FACT))
    if facts.isEmpty():
        raise RuntimeError("Silver fact table is empty")
    dim = spark.read.format("delta").load(str(C.DIM))
    # Read a consistent fact snapshot for all Gold outputs.
    facts = operational(facts)
    # Keep timestamp comparisons in Spark to avoid Python/local timezone conversion.
    max_time = facts.agg(F.max("event_time").alias("_snapshot_time"))
    latest = (facts.crossJoin(max_time).filter(F.col("event_time") == F.col("_snapshot_time"))
              .drop("_snapshot_time")
              .join(dim, "station_id", "left")
              .withColumn("metadata_matched", F.col("name").isNotNull()))
    latest = latest.persist()
    try:
        latest_metrics = metrics(latest, ["event_time"])
        alerts = (latest.filter(F.col("bike_shortage") | F.col("dock_shortage"))
                  .select("station_id", "name", "latitude", "longitude", "event_time",
                          "num_bikes_available", "num_docks_available", "bike_shortage", "dock_shortage"))
        # For each 15-minute bucket, select the last observation per station;
        # do not double-count repeated polling snapshots.
        bucketed = facts.withColumn("bucket", F.window("event_time", "15 minutes").getField("start"))
        rank = Window.partitionBy("bucket", "station_id").orderBy(F.col("event_time").desc(), F.col("event_id"))
        last_per_bucket = bucketed.withColumn("_rank", F.row_number().over(rank)).filter("_rank = 1").drop("_rank")
        history = metrics(last_per_bucket, ["bucket"])
        overwrite_delta(latest, C.GOLD / "latest_station_status")
        overwrite_delta(alerts, C.GOLD / "station_alerts")
        overwrite_delta(history, C.GOLD / "network_metrics_15m")
        overwrite_delta(latest_metrics, C.GOLD / "network_latest")

        def rows(df):
            # Spark's default JSON generator omits null fields. Keep a stable
            # presentation schema even when every station or bucket has no
            # eligible rentals/returns, or no matching metadata.
            record = F.to_json(F.struct(*[F.col(name) for name in df.columns]),
                               {"ignoreNullFields": "false"}).alias("record")
            return [json.loads(row.record) for row in df.select(record).collect()]

        quarantine_count = (spark.read.format("delta").load(str(C.QUARANTINE)).count()
                            if DeltaTable.isDeltaTable(spark, str(C.QUARANTINE)) else 0)
        document = {
            "generated_at": utc_now().isoformat(),
            "latest": rows(latest_metrics)[0],
            "metadata_match_count": latest.filter("metadata_matched").count(),
            "quarantine_count": quarantine_count,
            "history": list(reversed(rows(history.orderBy(F.col("bucket").desc()).limit(96)))),
            "stations": rows(latest.select("station_id", "name", "latitude", "longitude", "capacity",
                                           "num_bikes_available", "num_docks_available", "num_ebikes_available",
                                           "bike_shortage", "dock_shortage", "metadata_matched")
                             .orderBy("station_id")),
            "alerts": rows(alerts.orderBy("station_id")),
        }
        atomic_json(C.DASHBOARD, document)
        LOG.info("Gold refreshed: %s stations, %s alerts, %s quarantined Kafka events",
                 document["latest"]["stations"], len(document["alerts"]), quarantine_count)
        return document
    finally:
        latest.unpersist()


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = session("BikeShareGold")
    try:
        build(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
