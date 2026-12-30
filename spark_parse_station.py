
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)
from pyspark.sql.functions import col, from_json

# 1. Initialize Spark
spark = (
    SparkSession.builder
    .appName("BikeShareParsing")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
    )
    .getOrCreate()
)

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

parsed_df.printSchema()

# 5. Display parsed streaming data
query = (
    parsed_df.select(
        "station_id",
        "num_bikes_available",
        "num_docks_available",
        "num_ebikes_available",
        "is_installed",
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

# 6. Keep the streaming application running
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
