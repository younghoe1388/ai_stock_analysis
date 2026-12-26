from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("tick-stream") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("volume", IntegerType(), True),
    StructField("timestamp", TimestampType(), True)
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "market-tick") \
    .option("startingOffsets", "latest") \
    .load()

from pyspark.sql.functions import col, from_json, window, avg, min, max, sum, count
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

agg_stream = parsed_stream \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(window(col("timestamp"), "1 minute"), col("symbol")) \
    .agg(
        avg("price").alias("avg_price"),
        max("price").alias("max_price"),
        min("price").alias("min_price"),
        sum("volume").alias("total_volume"),
        count("*").alias("tick-count")
    )

query = agg_stream.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "streaming/checkpoints/tick") \
    .trigger(processingTime = "5 seconds") \
    .start()
query.awaitTermination()