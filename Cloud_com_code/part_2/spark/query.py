from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum, count, desc, rank, year, month
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("MovieSQLAnalysis").getOrCreate()

df = spark.read.option("header", "true").csv("/data/douban_movies.csv")

df_clean = df.dropna(subset=["rating_score"])
df_clean = df_clean.fillna({"genres": "Unknown", "year": "0"})

df_clean = df_clean.withColumn("year", col("year").cast("int"))
df_clean = df_clean.withColumn("rating_score", col("rating_score").cast("float"))
df_clean = df_clean.withColumn("rating_count", col("rating_count").cast("int"))
df_clean = df_clean.withColumn("collect_count", col("collect_count").cast("int"))

# 注册临时视图
df_clean.createOrReplaceTempView("movies")

print("=" * 80)
print("Query 1: GROUP BY 聚合 —— 按年份统计电影数量、平均评分、总评分人数")
print("=" * 80)
query1 = """
SELECT 
    year,
    COUNT(*) AS movie_count,
    ROUND(AVG(rating_score), 2) AS avg_rating,
    SUM(rating_count) AS total_rating_count
FROM movies
WHERE year > 0   -- 排除无效年份
GROUP BY year
ORDER BY year DESC
LIMIT 15
"""
spark.sql(query1).show(truncate=False)

print("\n" + "=" * 80)
print("Query 2: ORDER BY Top-N —— 评分人数最多的 10 部电影")
print("=" * 80)
query2 = """
SELECT 
    title,
    original_title,
    year,
    rating_score,
    rating_count,
    genres
FROM movies
WHERE rating_count IS NOT NULL
ORDER BY rating_count DESC
LIMIT 10
"""
spark.sql(query2).show(truncate=False)

print("\n" + "=" * 80)
print("Query 3: 时间维度趋势分析 —— 每年电影数量变化（近10年）")
print("=" * 80)
query3 = """
SELECT 
    year,
    COUNT(*) AS movie_count
FROM movies
WHERE year > 0
GROUP BY year
ORDER BY year DESC
LIMIT 10
"""
spark.sql(query3).show(truncate=False)

print("\n" + "=" * 80)
print("Query 4: 窗口函数 —— 每部电影在所属年份内的评分排名（按评分降序）")
print("=" * 80)
query4 = """
WITH ranked_movies AS (
    SELECT 
        title,
        year,
        rating_score,
        RANK() OVER (PARTITION BY year ORDER BY rating_score DESC) AS rank_in_year
    FROM movies
    WHERE year > 0 AND rating_score IS NOT NULL
)
SELECT 
    year,
    title,
    rating_score,
    rank_in_year
FROM ranked_movies
WHERE rank_in_year <= 3   -- 只显示每年排名前3的电影
ORDER BY year DESC, rank_in_year
LIMIT 30
"""
spark.sql(query4).show(truncate=False)

spark.stop()