# bench/queries.sql in DuckDB or Spark, for the engine comparison in BENCHMARKS.md, timed as bench/Bench.java times
# it: the tables read into memory first, each query 7 times, the median of the last 5, the result materialized (DuckDB:
# a temp table; Spark: the noop sink). Output lines are Bench.java's: <ms> ms  <answer>  | <query>.
#
#   python3 bench/engines/sql.py duckdb <threads> target/bench/data bench/queries.sql
#   python3 bench/engines/sql.py spark <master> target/bench/data bench/queries.sql
import glob
import os
import statistics
import sys
import time

ENGINE, SETTING, DIR, QUERIES = sys.argv[1:5]
queries = [q.strip() for q in open(QUERIES).read().split(";")
           if q.strip() and not all(l.startswith("--") for l in q.strip().splitlines())]
queries = ["\n".join(l for l in q.splitlines() if not l.startswith("--")).strip() for q in queries]
tables = {os.path.basename(p)[:-8]: p for p in glob.glob(f"{DIR}/*.parquet")}

if ENGINE == "duckdb":
    import duckdb
    con = duckdb.connect()
    con.execute(f"SET threads={SETTING}")
    for name, path in tables.items():
        con.execute(f"CREATE TABLE {name} AS SELECT * FROM read_parquet('{path}')")

    def run(q):
        con.execute(f"CREATE OR REPLACE TEMP TABLE r AS {q}")

    def answer(q):
        rows = con.execute("SELECT * FROM r").fetchall() if con.execute("SELECT count(*) FROM r").fetchone()[0] == 1 \
            else None
        return "[" + ",".join(map(str, rows[0])) + "]" if rows else "rows=" + str(con.execute(
            "SELECT count(*) FROM r").fetchone()[0])
else:
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master(SETTING).config("spark.ui.enabled", "false")
             .config("spark.driver.memory", "8g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for name, path in tables.items():
        frame = spark.read.parquet(path).cache()
        frame.count()
        frame.createOrReplaceTempView(name)

    def run(q):
        spark.sql(q).write.format("noop").mode("overwrite").save()

    def answer(q):
        frame = spark.sql(q)
        count = frame.count()
        return "[" + ",".join(map(str, frame.first())) + "]" if count == 1 else f"rows={count}"

for q in queries:
    times = []
    for _ in range(7):
        start = time.perf_counter()
        run(q)
        times.append((time.perf_counter() - start) * 1000)
    print(f"{statistics.median(times[2:]):9.1f} ms  {answer(q)}  | {' '.join(q.split())}", flush=True)
