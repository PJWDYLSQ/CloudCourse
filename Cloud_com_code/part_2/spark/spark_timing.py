import time
from pyspark.sql import SparkSession

# 创建 SparkSession，master 通过master 参数传入
spark = SparkSession.builder.appName("TimeQuery").getOrCreate()

df = spark.read.option("header", "true").csv("/data/douban_movies.csv")
df_clean = df.dropna(subset=["rating_score"])
df_clean = df_clean.fillna({"genres": "Unknown", "year": "0"})
df_clean = df_clean.withColumn("year", df_clean["year"].cast("int"))
df_clean = df_clean.withColumn("rating_score", df_clean["rating_score"].cast("float"))
df_clean = df_clean.withColumn("rating_count", df_clean["rating_count"].cast("int"))
df_clean.createOrReplaceTempView("movies")

query = """
SELECT 
    year,
    COUNT(*) AS movie_count,
    ROUND(AVG(rating_score), 2) AS avg_rating,
    SUM(rating_count) AS total_rating_count
FROM movies
WHERE year > 0
GROUP BY year
ORDER BY year DESC
LIMIT 15
"""

start = time.time()
spark.sql(query).collect()   # 触发执行
end = time.time()
print(f"Spark execution time: {end - start:.3f} seconds")
spark.stop()
