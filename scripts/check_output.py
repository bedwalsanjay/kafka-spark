from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum

spark = SparkSession.builder.appName("CheckOutput").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("/output/parquet/orders/")
df.groupBy("product_id") \
  .agg(_sum("price").alias("total_sales")) \
  .orderBy("total_sales", ascending=False) \
  .show()