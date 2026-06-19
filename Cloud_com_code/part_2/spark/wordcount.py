
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WordCount").getOrCreate()

lines = spark.sparkContext.parallelize([
    "hello world",
    "hello spark",
    "hello kubernetes",
    "spark is fast",
    "kubernetes is powerful",
    "cloud computing with spark"
])

counts = lines.flatMap(lambda line: line.split()) \
              .map(lambda word: (word, 1)) \
              .reduceByKey(lambda a, b: a + b) \
              .sortBy(lambda x: x[1], ascending=False)

print("=== WordCount Results ===")
for word, count in counts.collect():
    print(f"{word}: {count}")
print("=========================")

spark.stop()
