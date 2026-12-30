from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BikeShareOps")
    .master("local[*]")
    .getOrCreate()
)

print("Spark version:", spark.version)

df = spark.range(5)
df.show()

spark.stop()