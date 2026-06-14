"""
PySpark WordCount 示例
云计算课程设计 - 第二部分 Spark 大数据分析
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, lower, col, count, desc

def main():
    # 创建 SparkSession
    spark = SparkSession.builder \
        .appName("Cloud Computing WordCount") \
        .getOrCreate()

    # 读取输入文件（使用本地路径或 OBS 路径）
    # 本地测试路径
    input_path = "/opt/spark/data/input/text.txt"
    output_path = "/opt/spark/data/output/wordcount"

    # OBS 路径（在华为云上运行时使用）
    # input_path = "s3a://your-bucket/input/text.txt"
    # output_path = "s3a://your-bucket/output/wordcount"

    try:
        # 读取文本文件
        text_df = spark.read.text(input_path)

        # 统计单词频率
        word_counts = text_df \
            .select(explode(split(col("value"), "\\s+")).alias("word")) \
            .filter(col("word") != "") \
            .groupBy("word") \
            .agg(count("*").alias("count")) \
            .orderBy(desc("count"))

        # 显示前 20 个高频词
        print("\n=== Top 20 高频词 ===")
        word_counts.show(20, truncate=False)

        # 保存结果
        word_counts.write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(output_path)

        print(f"\n结果已保存到: {output_path}")

    except Exception as e:
        print(f"处理出错: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
