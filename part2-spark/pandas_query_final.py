import time
import pandas as pd

start = time.time()
df = pd.read_csv("./douban_movies.csv", encoding='utf-8', low_memory=False)

df['year'] = pd.to_numeric(df['year'], errors='coerce')
df['rating_score'] = pd.to_numeric(df['rating_score'], errors='coerce')
df['rating_count'] = pd.to_numeric(df['rating_count'], errors='coerce')
df = df[(df['year'] > 0) & (df['year'] <= 2022)]

result = df.groupby('year').agg(
    movie_count=('title', 'count'),
    avg_rating=('rating_score', 'mean')
).reset_index()
result = result[result['movie_count'] >= 10]
result = result.sort_values('year')

print("Pandas 查询结果（按年份统计）:")
print(result.to_string(index=False))

end = time.time()
print(f"\nPandas 执行时间: {end - start:.4f} 秒")
