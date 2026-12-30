"""Spark 4 / Delta 4 configuration and idempotent Delta writes."""
from delta import configure_spark_with_delta_pip, DeltaTable
from pyspark.sql import SparkSession


def session(name, with_kafka=False):
    builder = (SparkSession.builder.appName(name)
               .master("local[4]")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4"))
    extra = ["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"] if with_kafka else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def overwrite_delta(df, path):
    (df.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").save(str(path)))


def insert_new(df, path, keys):
    """Idempotent insert-only MERGE. Caller must provide unique non-null keys."""
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, str(path)):
        df.write.format("delta").mode("errorifexists").save(str(path))
        return
    condition = " AND ".join(f"target.{key} = source.{key}" for key in keys)
    (DeltaTable.forPath(spark, str(path)).alias("target")
     .merge(df.alias("source"), condition)
     .whenNotMatchedInsertAll().execute())
