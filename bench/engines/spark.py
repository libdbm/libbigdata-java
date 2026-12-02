# The dataset workloads of bench/Datasets.java in Spark, for the engine comparison in BENCHMARKS.md.
#
#   python3 bench/engines/spark.py <master> <dir>        # master local[1] or local[*]
#
# <dir> holds hive10 and hive100 (bench/Datasets.java layout). Each workload runs 9 times in one session; the median
# and the best of the last 7. An execute writes the rows to Spark's noop sink.
import statistics
import sys
import time

from pyspark.sql import SparkSession

MASTER = sys.argv[1]
DIR = sys.argv[2]
spark = (SparkSession.builder.master(MASTER).config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def timed(run, count=9):
    times = []
    result = None
    for _ in range(count):
        start = time.perf_counter()
        result = run()
        times.append((time.perf_counter() - start) * 1000)
    return statistics.median(times[2:]), min(times[2:]), result


for layout in ("hive10", "hive100"):
    path = f"{DIR}/{layout}"
    for name, run in (
            ("execute", lambda: spark.read.parquet(path).write.format("noop").mode("overwrite").save()),
            ("k = 3, execute",
             lambda: spark.read.parquet(path).where("k = 3").write.format("noop").mode("overwrite").save()),
            ("count", lambda: spark.read.parquet(path).count())):
        median, best, result = timed(run)
        print(f"spark {MASTER:9} {layout}: {name:16} median {median:7.1f} ms  best {best:7.1f}"
              f"  {result if result is not None else ''}", flush=True)
spark.stop()
