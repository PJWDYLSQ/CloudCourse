from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan, isnull, mean, stddev, min, max, round

spark = SparkSession.builder.appName("MovieDataCleaning").getOrCreate()

df = spark.read.option("header", "true").csv("s3a://panyq-data/douban_movies.csv")

print("=== Columns ===")
print(df.columns)

print("\n=== Schema ===")
df.printSchema()
print("\n=== First 5 rows ===")
df.show(5, truncate=False)

total_count = df.count()
print(f"\nTotal rows: {total_count}")

null_counts = df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns])
null_ratio = null_counts.select([(col(c)/total_count).alias(c+"_missing_ratio") for c in df.columns])
print("\n=== Missing value ratios ===")
null_ratio.show(truncate=False)

df_clean = df.dropna(subset=["rating_score"])

df_clean = df_clean.fillna({"genres": "Unknown"})

df_clean = df_clean.fillna({"year": "0"})


print(f"\n=== Rows comparison ===")
print(f"Before cleaning: {total_count} rows")
print(f"After cleaning: {df_clean.count()} rows")

numeric_cols = ["year", "rating_score", "rating_count", "collect_count"]
for c in numeric_cols:
    if c in df_clean.columns:
        df_clean = df_clean.withColumn(c, col(c).cast("double"))

stats = df_clean.select([
    mean("year").alias("year_mean"),
    stddev("year").alias("year_std"),
    min("year").alias("year_min"),
    max("year").alias("year_max"),
    mean("rating_score").alias("rating_mean"),
    stddev("rating_score").alias("rating_std"),
    min("rating_score").alias("rating_min"),
    max("rating_score").alias("rating_max"),
    mean("rating_count").alias("rating_count_mean"),
    stddev("rating_count").alias("rating_count_std"),
    min("rating_count").alias("rating_count_min"),
    max("rating_count").alias("rating_count_max")
])

print("\n=== Basic statistics ===")
stats.show(truncate=False)

spark.stop()