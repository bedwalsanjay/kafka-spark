from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

schema = StructType() \
    .add("order_id",   IntegerType()) \
    .add("user_id",    StringType()) \
    .add("product_id", StringType()) \
    .add("price",      DoubleType()) \
    .add("timestamp",  StringType())

spark = SparkSession.builder \
    .appName("OrderStreaming") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.eventLog.enabled",   "true") \
    .config("spark.eventLog.dir",       "/spark-events") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "orders") \
    .option("startingOffsets", "latest") \
    .load()

orders = raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

query = orders.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "/output/parquet/orders") \
    .option("checkpointLocation", "/output/parquet/checkpoint") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Streaming query started. Writing to /output/parquet/orders ...")
query.awaitTermination()
