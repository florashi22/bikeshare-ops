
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
    current_timestamp
)

# 1. Initialize Spark
spark = (
    SparkSession.builder
    .appName("BikeShareDeduplication")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "4")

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

# 4. Parse JSON into structured columns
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

# 6. Separate valid and invalid records
valid_df = parsed_df.filter(valid_condition)
invalid_df = parsed_df.filter(~valid_condition)

# 7. Convert timestamps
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

# 8. Calculate ingestion latency
transformed_df = transformed_df.withColumn(
    "ingestion_latency_seconds",
    col("ingestion_time").cast("long")
    - col("event_time").cast("long")
)

# 9. Remove records with missing or invalid timestamps
clean_df = transformed_df.filter(
    col("event_time").isNotNull()
    & col("ingestion_time").isNotNull()
)

# 10. Apply watermarking and deduplication
deduplicated_df = (
    clean_df
    .withWatermark("event_time", "10 minutes")
    .dropDuplicatesWithinWatermark([
        "station_id",
        "event_time"
    ])
)

# 11. Display schema
deduplicated_df.printSchema()

# 12. Display deduplicated streaming data
query = (
    deduplicated_df.select(
        "station_id",
        "num_bikes_available",
        "num_docks_available",
        "event_time",
        "ingestion_latency_seconds",
        "partition",
        "offset"
    )
    .writeStream
    .format("console")
    .option("truncate", False)
    .option("numRows", 5)
    .outputMode("append")
    .start()
)

# 13. Keep streaming application running
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
