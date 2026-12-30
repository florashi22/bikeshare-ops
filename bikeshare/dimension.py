"""Refresh the type-1 station dimension from a GBFS information snapshot."""
import logging
from datetime import datetime, timezone
from delta import DeltaTable
from pyspark.sql import functions as F, types as T
from . import config as C
from .domain import read_json, snapshot_parts
from .spark_common import overwrite_delta

LOG = logging.getLogger(__name__)

SCHEMA = T.StructType([
    T.StructField("station_id", T.StringType()), T.StructField("name", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
    T.StructField("capacity", T.IntegerType()),
])


def dimension(spark, snapshot_path):
    snapshot = read_json(snapshot_path)
    updated, stations = snapshot_parts(snapshot["payload"])
    # A malformed future feed must not lock out later type-1 refreshes.
    collected_at = datetime.fromisoformat(snapshot["collected_at"])
    if collected_at.tzinfo is None:
        raise ValueError("Metadata collection time must include a timezone")
    if updated > collected_at.timestamp() + 300:
        raise ValueError("Metadata source timestamp is over five minutes after collection")
    if collected_at.timestamp() > datetime.now(timezone.utc).timestamp() + 300:
        raise ValueError("Metadata collection timestamp is over five minutes in the future")
    # Explicit conversions avoid schema inference failures for null-only columns.
    def number(value):
        try:
            return float(value) if type(value) in (int, float) else None
        except OverflowError:
            return None
    rows = [
        (s.get("station_id"), s.get("name"), number(s.get("lat")), number(s.get("lon")),
         s.get("capacity") if type(s.get("capacity")) is int and 0 <= s["capacity"] <= 2**31 - 1 else None)
        for s in stations
        if isinstance(s.get("station_id"), str) and s["station_id"].strip()
        and isinstance(s.get("name"), str) and s["name"].strip()
    ]
    df = (spark.createDataFrame(rows, SCHEMA)
          .withColumn("station_id", F.trim("station_id"))
          .withColumn("name", F.trim("name"))
          .filter(F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180))
          .withColumn("capacity", F.when(F.col("capacity") >= 0, F.col("capacity")))
          .withColumn("metadata_source_updated", F.timestamp_seconds(F.lit(updated))))
    if df.isEmpty():
        raise ValueError("No valid station metadata; refusing to overwrite dimension")
    if df.groupBy("station_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Duplicate station IDs in metadata snapshot")
    return df


def refresh(spark, snapshot_path):
    df = dimension(spark, snapshot_path)
    if DeltaTable.isDeltaTable(spark, str(C.DIM)):
        previous = spark.read.format("delta").load(str(C.DIM))
        old_time = previous.agg(F.max(F.col("metadata_source_updated").cast("long"))).first()[0]
        new_time = df.agg(F.max(F.col("metadata_source_updated").cast("long"))).first()[0]
        if old_time is not None and new_time <= old_time:
            LOG.info("Station metadata unchanged or older; preserving current dimension")
            return previous
    overwrite_delta(df, C.DIM)
    return df
