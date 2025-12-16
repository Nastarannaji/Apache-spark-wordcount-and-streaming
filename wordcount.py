from pyspark.sql import SparkSession

# 1️⃣ ایجاد SparkSession
spark = SparkSession.builder \
    .appName("WordCountHDFS") \
    .getOrCreate()

sc = spark.sparkContext

# 2️⃣ خواندن فایل از HDFS
rdd = sc.textFile("hdfs://172.19.0.6:9000/tmp/words.txt")


# 3️⃣ محاسبه تعداد تکرار هر کلمه
counts = rdd.map(lambda word: (word, 1)) \
            .reduceByKey(lambda a, b: a + b)

# 4️⃣ چاپ خروجی
for word, count in counts.collect():
    print(f"{word}: {count}")

# 5️⃣ ذخیره خروجی در HDFS (اختیاری)
counts.saveAsTextFile("hdfs://172.19.0.6:9000/tmp/words_count_output1")

# پایان برنامه
spark.stop()
