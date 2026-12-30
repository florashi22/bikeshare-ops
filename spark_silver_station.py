
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)
from pyspark.sql.functions import (
    col,
    from_json,
    coalesce,
    lit,
    trim,
    try_to_timestamp,
    timestamp_seconds,
    current_timestamp,
    concat_ws
)
from delta import configure_spark_with_delta_pip

# 1. Initialize Spark with Delta Lake
builder = (
    SparkSession.builder
    .appName("BikeShareSilver")
    .master("local[*]")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
)

spark = configure_spark_with_delta_pip(
    builder,
    extra_packages=[
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
    ]
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Read raw Kafka messages
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "station-status")
    .option("startingOffsets", "earliest")
    .load()
)

# 3. Define station schema
station_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_bikes_disabled", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("num_docks_disabled", IntegerType(), True),
    StructField("num_ebikes_available", IntegerType(), True),
    StructField("is_installed", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("collected_at", StringType(), True),
    StructField("source_updated", LongType(), True)
])

# 4. Parse JSON
parsed_df = (
    raw_df
    .select(
        from_json(
            col("value").cast("string"),
            station_schema
        ).alias("data"),
        col("partition"),
        col("offset")
    )
    .select("data.*", "partition", "offset")
)

# 5. Define data quality rules
valid_condition = (
    col("station_id").isNotNull()
    & (trim(col("station_id")) != "")
    & (col("num_bikes_available") >= 0)
    & (col("num_docks_available") >= 0)
    & (col("num_ebikes_available") >= 0)
    & (
        col("num_ebikes_available")
        <= col("num_bikes_available")
    )
    & col("is_installed").isin(0, 1)
    & col("collected_at").isNotNull()
)

valid_condition = coalesce(valid_condition, lit(False))

valid_df = parsed_df.filter(valid_condition)
invalid_df = parsed_df.filter(~valid_condition)

# 6. Convert timestamps
transformed_df = (
    valid_df
    .withColumn(
        "event_time",
        timestamp_seconds(col("source_updated"))
    )
    .withColumn(
        "station_reported_at",
        timestamp_seconds(col("last_reported"))
    )
    .withColumn(
        "ingestion_time",
        try_to_timestamp(col("collected_at"))
    )
    .withColumn(
        "processing_time",
        current_timestamp()
    )
)

# 7. Calculate ingestion latency
transformed_df = transformed_df.withColumn(
    "ingestion_latency_seconds",
    col("ingestion_time").cast("long")
    - col("event_time").cast("long")
)

# 8. Remove invalid timestamps
clean_df = transformed_df.filter(
    col("event_time").isNotNull()
    & col("ingestion_time").isNotNull()
)

# 9. Generate missing event IDs
clean_df = clean_df.withColumn(
    "event_id",
    coalesce(
        col("event_id"),
        concat_ws(
            ":",
            col("source_updated").cast("string"),
            col("station_id")
        )
    )
)

# 10. Watermarking and deduplication
silver_df = (
    clean_df
    .withWatermark("event_time", "10 minutes")
    .dropDuplicatesWithinWatermark([
        "station_id",
        "event_time"
    ])
)

# 11. Define storage locations
silver_path = "data/silver/station_status"
checkpoint_path = "data/checkpoints/silver_station_status"

# 12. Write streaming data to Delta Lake
query = (
    silver_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="30 seconds")
    .start(silver_path)
)

print("Silver streaming pipeline started.")
print("Delta table:", silver_path)
print("Checkpoint:", checkpoint_path)

# 13. Keep the streaming application running
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
