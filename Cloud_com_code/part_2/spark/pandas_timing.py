import pandas as pd
import time

# 读取数据
df = pd.read_csv("/data/douban_movies.csv")

# 清洗：删除评分缺失，填充其他缺失
df_clean = df.dropna(subset=["rating_score"])
df_clean["year"] = pd.to_numeric(df_clean["year"], errors="coerce")
df_clean["rating_score"] = pd.to_numeric(df_clean["rating_score"], errors="coerce")
df_clean["rating_count"] = pd.to_numeric(df_clean["rating_count"], errors="coerce").fillna(0)
df_clean = df_clean[df_clean["year"] > 0]

# 执行 GROUP BY 聚合
start = time.time()
result = (
    df_clean.groupby("year")
    .agg(
        movie_count=("title", "count"),
        avg_rating=("rating_score", "mean"),
        total_rating_count=("rating_count", "sum")
    )
    .sort_index(ascending=False)
    .head(15)
)
end = time.time()
print(f"Pandas execution time: {end - start:.3f} seconds")
print(result)
