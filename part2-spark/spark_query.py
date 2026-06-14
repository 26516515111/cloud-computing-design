cat > spark_query.py << 'EOF'
from pyspark.sql import SparkSession
import time

spark = SparkSession.builder.appName("PerfTest").getOrCreate()
start = time.time()

df = spark.read.csv("/data/douban_movies.csv", header=True, inferSchema=True)
df = df.filter(df.year > 0) \
       .withColumn("year", df.year.cast("int")) \
       .withColumn("rating_score", df.rating_score.cast("float"))

df.createOrReplaceTempView("movies")
query = """
    SELECT year, COUNT(*) AS movie_count, ROUND(AVG(rating_score), 2) AS avg_rating
    FROM movies
    WHERE year > 0
    GROUP BY year
    HAVING COUNT(*) >= 10
    ORDER BY year
"""
result = spark.sql(query)
result.show(20, truncate=False)

end = time.time()
instances = spark.conf.get("spark.executor.instances", "unknown")
print(f"PySpark (executor.instances={instances}) 执行时间: {end - start:.4f} 秒")
spark.stop()
EOF