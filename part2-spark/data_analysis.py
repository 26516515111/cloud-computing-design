#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, desc, rank, avg, count, sum as spark_sum, max as spark_max
from pyspark.sql.window import Window

# 初始化 SparkSession
spark = SparkSession.builder \
    .appName("DoubanMoviesAnalysis") \
    .getOrCreate()

# 读取清洗后的数据（假设为 Parquet 格式，如果清洗时保存为 CSV 请修改）
# 如果您清洗后保存为 CSV：df = spark.read.csv("/data/cleaned_douban.csv", header=True, inferSchema=True)
# 这里假设清洗后的数据已通过 data_cleaning.py 保存为 Parquet
# 如果您尚未保存，可以使用原始 CSV 但需处理缺失值。下面以原始 CSV 为例（但需要确保已清洗部分字段）
df = spark.read.csv("/data/douban_movies.csv", header=True, inferSchema=True)

# 必要的数据类型转换和缺失值填充（简单处理，以保证查询正常）
df = df.withColumn("year", col("year").cast("int")) \
       .withColumn("rating_score", col("rating_score").cast("float")) \
       .withColumn("rating_count", col("rating_count").cast("int")) \
       .withColumn("collect_count", col("collect_count").cast("int"))

# 填充缺失值（示例策略）
df = df.fillna({"rating_score": df.agg(avg("rating_score")).first()[0], 
                "summary": "无简介",
                "year": 0})

# 注册临时视图
df.createOrReplaceTempView("movies")

print("=" * 80)
print("豆瓣电影数据分析报告")
print("=" * 80)

# ----------------------------------------------
# 查询 1：GROUP BY 聚合 - 按年份统计电影数量和平均评分
# ----------------------------------------------
print("\n【查询 1】GROUP BY 聚合：按年份统计电影数量和平均评分（只显示有10部以上电影的年份）")
query1 = """
    SELECT 
        year,
        COUNT(*) AS movie_count,
        ROUND(AVG(rating_score), 2) AS avg_rating,
        SUM(rating_count) AS total_ratings
    FROM movies
    WHERE year > 0
    GROUP BY year
    HAVING COUNT(*) >= 10
    ORDER BY year
"""
df1 = spark.sql(query1)
df1.show(20, truncate=False)

# ----------------------------------------------
# 查询 2：ORDER BY Top-N - 评分最高的10部电影（考虑评分人数>1000）
# ----------------------------------------------
print("\n【查询 2】ORDER BY Top-N：评分最高的10部电影（评分人数 > 1000）")
query2 = """
    SELECT 
        title, 
        year, 
        rating_score, 
        rating_count,
        collect_count
    FROM movies
    WHERE rating_count > 1000 AND rating_score IS NOT NULL
    ORDER BY rating_score DESC, rating_count DESC
    LIMIT 10
"""
df2 = spark.sql(query2)
df2.show(10, truncate=False)

# ----------------------------------------------
# 查询 3：时间维度趋势分析（按年） - 每年平均评分变化趋势（只显示1990年以后）
# ----------------------------------------------
print("\n【查询 3】时间维度趋势分析：1990-2021年电影平均评分变化趋势")
query3 = """
    SELECT 
        year,
        COUNT(*) AS movie_count,
        ROUND(AVG(rating_score), 2) AS avg_rating
    FROM movies
    WHERE year >= 1990 AND year <= 2021
    GROUP BY year
    ORDER BY year
"""
df3 = spark.sql(query3)
df3.show(30, truncate=False)

# ----------------------------------------------
# 查询 4：窗口函数 - 按年份分组，计算每年评分排名（Rank）
# ----------------------------------------------
print("\n【查询 4】窗口函数：每年评分前5的电影（使用 RANK 窗口函数）")
window_spec = Window.partitionBy("year").orderBy(desc("rating_score"), desc("rating_count"))
df4 = df.filter(col("year") >= 1990) \
       .withColumn("rank", rank().over(window_spec)) \
       .filter(col("rank") <= 5) \
       .select("year", "title", "rating_score", "rating_count", "rank")
df4.orderBy("year", "rank").show(100, truncate=False)

# 也可以使用 SQL 版本演示 JOIN（可选，但题目要求 JOIN 或窗口函数至少一个，窗口函数已满足）
# 如果需要额外展示 JOIN，可以准备一个简单的类型字典表进行 JOIN 演示
print("\n【额外演示】JOIN 操作：关联电影类型统计（作为 JOIN 示例）")
# 创建一个临时类型映射表
type_mapping = spark.createDataFrame([
    ("剧情", "Drama"),
    ("喜剧", "Comedy"),
    ("爱情", "Romance"),
    ("动作", "Action"),
    ("犯罪", "Crime"),
    ("科幻", "Sci-Fi")
], ["genre_cn", "genre_en"])
type_mapping.createOrReplaceTempView("genres_en")

query_join = """
    SELECT 
        m.title,
        m.genres,
        g.genre_en
    FROM movies m
    LEFT JOIN genres_en g ON m.genres LIKE CONCAT('%', g.genre_cn, '%')
    WHERE m.genres IS NOT NULL
    LIMIT 10
"""
spark.sql(query_join).show(10, truncate=False)

print("\n分析完成！Spark作业即将停止。")
spark.stop()