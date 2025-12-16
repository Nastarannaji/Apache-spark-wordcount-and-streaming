from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StructField, TimestampType, IntegerType

spark = SparkSession.builder.appName("StructuredStreamingAvg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1️⃣ تعریف Schema
schema = StructType([
    StructField("event_timestamp", TimestampType(), True),
    StructField("number", IntegerType(), True)
])

# 2️⃣ خواندن داده از Socket (مثال localhost:9999)
lines = spark.readStream.format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# 3️⃣ تبدیل خطوط به JSON
json_df = lines.select(from_json(col("value"), schema).alias("data")).select("data.*")

# 4️⃣ محاسبه میانگین number در هر پنجره 1 دقیقه‌ای
agg_df = json_df.groupBy(window(col("event_timestamp"), "1 minute")) \
    .avg("number") \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg(number)").alias("avg_number")
    )

# 5️⃣ نوشتن خروجی روی کنسول
query = agg_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="1 minute") \
    .start()

query.awaitTermination()
