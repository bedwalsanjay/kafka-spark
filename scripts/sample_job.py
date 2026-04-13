
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("SampleWordCount") \
    .config("spark.eventLog.enabled", "true") \
    .config("spark.eventLog.dir",     "/spark-events") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

data = [
    "the quick brown fox",
    "the fox jumped over",
    "the lazy brown dog",
    "quick lazy dog"
]

df = spark.createDataFrame(data, "string").toDF("line")

from pyspark.sql.functions import explode, split, lower

words = df.select(
    explode(split(lower("line"), " ")).alias("word")
)

words.groupBy("word") \
     .count() \
     .orderBy("count", ascending=False) \
     .show()

spark.stop()
