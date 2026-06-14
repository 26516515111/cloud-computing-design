import matplotlib.pyplot as plt

labels = ['Pandas (single node)', 'PySpark (1 executor)', 'PySpark (2 executors)']
times = [0.3071, 7.3693, 9.1361]

plt.figure(figsize=(8,5))
bars = plt.bar(labels, times, color=['green', 'blue', 'orange'])
plt.ylabel('Execution Time (seconds)')
plt.title('Performance Comparison: Pandas vs PySpark (Douban Movies Query)')
plt.yscale('log')
for bar, t in zip(bars, times):
    plt.text(bar.get_x() + bar.get_width()/2, t + 0.2, f"{t:.4f}s", ha='center')
plt.savefig('performance_comparison.png')
print("Chart saved as performance_comparison.png")