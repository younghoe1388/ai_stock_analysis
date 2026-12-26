from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("smoke-test") \
    .getOrCreate()
print("Spark version:", spark.version)
spark.stop()