from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BikeShareStreaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "station-status")
    .option("startingOffsets", "earliest")
    .load()
)

raw_df.printSchema()

query = (
    raw_df.selectExpr(
        "CAST(key AS STRING)",
        "CAST(value AS STRING)",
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

query.awaitTermination()