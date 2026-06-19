import time
import pandas as pd
from pyspark.sql import SparkSession
import matplotlib.pyplot as plt
import numpy as np

DATA_PATH = r"E:\CloudCourse\douban_movies.csv"

def pandas_query():
    df = pd.read_csv(DATA_PATH)
    df_clean = df.dropna(subset=["rating_score"])
    df_clean["year"] = pd.to_numeric(df_clean["year"], errors="coerce")
    df_clean["rating_score"] = pd.to_numeric(df_clean["rating_score"], errors="coerce")
    df_clean["rating_count"] = pd.to_numeric(df_clean["rating_count"], errors="coerce").fillna(0)
    df_clean = df_clean[df_clean["year"] > 0]
    start = time.time()
    df_clean.groupby("year").agg(
        movie_count=("title", "count"),
        avg_rating=("rating_score", "mean"),
        total_rating_count=("rating_count", "sum")
    ).sort_index(ascending=False).head(15)
    return time.time() - start

def spark_query(master="local[1]"):
    spark = SparkSession.builder.appName("PerfTest").master(master).getOrCreate()
    df = spark.read.option("header", "true").csv(DATA_PATH)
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
    spark.sql(query).collect()
    elapsed = time.time() - start
    spark.stop()
    return elapsed

if __name__ == "__main__":
    print("\n" + "="*60)
    print("          A-3 性能对比与 Amdahl 分析")
    print("="*60)

    print("\n正在运行性能测试...")
    t_pandas = pandas_query()
    t_spark1 = spark_query("local[1]")
    t_spark2 = spark_query("local[2]")

    times = {"Pandas (单机)": t_pandas, "Spark local[1]": t_spark1, "Spark local[2]": t_spark2}
    speedup = t_spark1 / t_spark2
    f_estimated = (1 - 1/speedup) / (1 - 1/2) if speedup > 1 else 0.0
    f_display = min(f_estimated, 1.0)

    print("\n" + "="*60)
    print("(1) 各方法执行时间（单位：秒）")
    print("  方法              时间")
    print("  " + "-"*25)
    for name, val in times.items():
        print(f"  {name:16s}  {val:8.3f}")

    print("\n(2) 加速比与可并行比例")
    print(f"  Spark local[1] / Spark local[2] 加速比 = {speedup:.3f}x")
    print(f"  由 Amdahl 定律反推的可并行比例 f = {f_estimated:.3f}")
    print("="*60)

    plt.rcParams['font.sans-serif'] = ['SimHei', 'Microsoft YaHei', 'DejaVu Sans']
    plt.rcParams['axes.unicode_minus'] = False

    fig1, ax1 = plt.subplots(figsize=(8, 5))
    bars = ax1.bar(times.keys(), times.values(),
                   color=['#2E86AB', '#A23B72', '#F18F01'],
                   edgecolor='black', linewidth=0.8)
    ax1.set_ylabel("Execution Time (seconds)")
    ax1.set_title("Performance Comparison: Pandas vs PySpark")
    ax1.grid(axis='y', linestyle='--', alpha=0.6)
    for bar, val in zip(bars, times.values()):
        ax1.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.05,
                 f"{val:.3f}s", ha='center', va='bottom')
    ax1.set_ylim(0, max(times.values()) * 1.25)
    fig1.tight_layout()
    fig1.savefig('performance_plot.png', dpi=150)

    p = 2
    f_values = np.linspace(0, 1, 200)
    def amdahl(f, p):
        return 1 / ((1 - f) + f / p)
    fig2, ax2 = plt.subplots(figsize=(8, 5))
    ax2.plot(f_values, amdahl(f_values, p), 'b-', linewidth=2, label=f'Theoretical (p={p})')
    ax2.scatter([f_display], [speedup], color='red', s=120,
                label=f'Measured (speedup={speedup:.2f}x, f≈{f_display:.2f})')
    ax2.set_xlabel('Parallel fraction f')
    ax2.set_ylabel('Speedup')
    ax2.set_title("Amdahl's Law: Theoretical vs Measured Speedup")
    ax2.grid(True, linestyle='--', alpha=0.5)
    ax2.legend()
    ax2.set_xlim(0, 1)
    ax2.set_ylim(0, p + 0.5)
    fig2.tight_layout()
    fig2.savefig('amdahl_plot.png', dpi=150)

    print("\n图1已保存：performance_plot.png")
    print("图2已保存：amdahl_plot.png")

    print("\n" + "="*60)
    print(f"性能数据：Pandas 单机 {t_pandas:.3f}s，Spark local[1] {t_spark1:.3f}s，Spark local[2] {t_spark2:.3f}s。")
    print(f"加速比：local[1]/local[2] = {speedup:.2f}x，f_estimated = {f_estimated:.3f}")
    print("="*60)
    print("运行完成！")