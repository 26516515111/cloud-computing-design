"""
豆瓣电影评分数据集 - 数据清洗 PySpark 作业
任务：20-22 数据清洗与统计
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, count, sum as spark_sum, mean, stddev, min as spark_min, max as spark_max
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType

def main():
    # 创建 SparkSession
    spark = SparkSession.builder \
        .appName("DoubanMoviesDataCleaning") \
        .getOrCreate()
    
    print("\n" + "="*70)
    print("豆瓣电影评分数据集 - 数据清洗任务")
    print("="*70)
    
    # ============================================
    # 任务 20: 加载数据到 DataFrame，打印 Schema 和前 5 行
    # ============================================
    print("\n" + "-"*70)
    print("任务 20: 加载数据，打印 Schema 和前 5 行")
    print("-"*70)
    
    # 定义 schema
    schema = StructType([
        StructField("movie_id", StringType(), True),
        StructField("title", StringType(), True),
        StructField("original_title", StringType(), True),
        StructField("year", StringType(), True),
        StructField("rating_score", StringType(), True),
        StructField("rating_count", StringType(), True),
        StructField("genres", StringType(), True),
        StructField("countries", StringType(), True),
        StructField("directors", StringType(), True),
        StructField("collect_count", StringType(), True),
        StructField("summary", StringType(), True)
    ])
    
    # 读取 CSV 文件（使用本地挂载路径）
    df = spark.read.csv("/data/douban_movies.csv", 
                        header=True, 
                        schema=schema,
                        multiLine=True,
                        escape='"')
    
    # 打印 Schema
    print("\n1. DataFrame Schema:")
    df.printSchema()
    
    # 打印前 5 行
    print("\n2. 前 5 行数据:")
    df.show(5, truncate=False)
    
    # 数据类型转换
    df = df.withColumn("year", col("year").cast(IntegerType())) \
           .withColumn("rating_score", col("rating_score").cast(FloatType())) \
           .withColumn("rating_count", col("rating_count").cast(IntegerType())) \
           .withColumn("collect_count", col("collect_count").cast(IntegerType()))
    
    # 统计各字段缺失值比例
    print("\n3. 各字段缺失值统计:")
    total_rows = df.count()
    print(f"   总行数: {total_rows}")
    
    missing_stats = []
    for column in df.columns:
        missing_count = df.filter(
            col(column).isNull() | 
            isnan(col(column)) | 
            (col(column) == "")
        ).count()
        missing_ratio = (missing_count / total_rows) * 100
        missing_stats.append((column, missing_count, missing_ratio))
    
    print("\n   字段名\t\t缺失数量\t缺失比例")
    print("   " + "-"*50)
    for col_name, count, ratio in missing_stats:
        print(f"   {col_name:<20}\t{count}\t\t{ratio:.2f}%")
    
    # ============================================
    # 任务 21: 对有缺失值的字段采用不同处理策略
    # ============================================
    print("\n" + "-"*70)
    print("任务 21: 缺失值处理策略")
    print("-"*70)
    
    # 策略 1: 对 summary 字段使用 dropna（删除缺失行）
    # 原因：summary 是电影简介，缺失会影响分析完整性，且缺失比例较低
    print("\n策略 1: 对 summary 字段使用 dropna（删除缺失行）")
    print("原因：summary 是电影简介，缺失会影响分析完整性，且缺失比例较低")
    
    df_cleaned = df.dropna(subset=["summary"])
    rows_after_drop = df_cleaned.count()
    print(f"处理前行数: {total_rows}")
    print(f"处理后行数: {rows_after_drop}")
    print(f"删除行数: {total_rows - rows_after_drop}")
    
    # 策略 2: 对 rating_score 字段使用 fillna（填充缺失值）
    # 原因：评分是数值型字段，使用平均值填充可以保留数据，不影响统计分析
    print("\n策略 2: 对 rating_score 字段使用 fillna（填充缺失值）")
    print("原因：评分是数值型字段，使用平均值填充可以保留数据，不影响统计分析")
    
    # 计算平均评分（排除空值）
    avg_rating = df_cleaned.select(mean("rating_score")).collect()[0][0]
    print(f"平均评分: {avg_rating:.2f}")
    
    # 使用平均值填充
    df_cleaned = df_cleaned.fillna({"rating_score": avg_rating})
    
    # 策略 3: 对 year 字段使用 fillna（填充缺失值）
    # 原因：年份是重要字段，使用众数（最常见年份）填充更合理
    print("\n策略 3: 对 year 字段使用 fillna（填充缺失值）")
    print("原因：年份是重要字段，使用众数（最常见年份）填充更合理")
    
    # 找出众数（最常见年份）
    mode_year = df_cleaned.filter(col("year").isNotNull()) \
                          .groupBy("year") \
                          .count() \
                          .orderBy("count", ascending=False) \
                          .first()[0]
    print(f"众数年份: {mode_year}")
    
    # 使用众数填充
    df_cleaned = df_cleaned.fillna({"year": mode_year})
    
    # ============================================
    # 任务 22: 输出清洗前后行数对比及各字段基本统计信息
    # ============================================
    print("\n" + "-"*70)
    print("任务 22: 清洗前后行数对比及统计信息")
    print("-"*70)
    
    # 清洗前后行数对比
    print("\n1. 清洗前后行数对比:")
    print(f"   清洗前行数: {total_rows}")
    print(f"   清洗后行数: {df_cleaned.count()}")
    print(f"   删除行数: {total_rows - df_cleaned.count()}")
    print(f"   保留比例: {(df_cleaned.count() / total_rows) * 100:.2f}%")
    
    # 各字段基本统计信息
    print("\n2. 数值字段基本统计信息:")
    numeric_columns = ["year", "rating_score", "rating_count", "collect_count"]
    
    stats_df = df_cleaned.select(numeric_columns).describe()
    stats_df.show(truncate=False)
    
    # 详细统计信息
    print("\n3. 详细统计信息:")
    for col_name in numeric_columns:
        print(f"\n   {col_name}:")
        stats = df_cleaned.select(
            mean(col_name).alias("mean"),
            stddev(col_name).alias("std"),
            spark_min(col_name).alias("min"),
            spark_max(col_name).alias("max")
        ).collect()[0]
        
        print(f"     平均值 (mean): {stats['mean']:.2f}")
        print(f"     标准差 (std):  {stats['std']:.2f}")
        print(f"     最小值 (min):  {stats['min']}")
        print(f"     最大值 (max):  {stats['max']}")
    
    # 清洗后的数据 Schema
    print("\n4. 清洗后的 DataFrame Schema:")
    df_cleaned.printSchema()
    
    # 清洗后的前 5 行
    print("\n5. 清洗后的前 5 行数据:")
    df_cleaned.show(5, truncate=False)
    
    print("\n" + "="*70)
    print("数据清洗任务完成！")
    print("="*70)
    
    # 停止 SparkSession
    spark.stop()

if __name__ == "__main__":
    main()
