# The dataset workloads of bench/Datasets.java in the DuckDB CLI, for the engine comparison in BENCHMARKS.md.
#
#   python3 bench/engines/duck.py <dir>
#
# <dir> holds hive10 and hive100 (bench/Datasets.java layout). Each workload runs 7 times at 18 threads and at 1;
# the median and the best of the last 5, from the CLI's own timer. An execute materializes the rows in a temporary
# table.
import re
import statistics
import subprocess
import sys

DIR = sys.argv[1]


def run(threads):
    sql = [f"SET threads={threads};", ".timer on"]
    names = []
    for layout in ("hive10", "hive100"):
        source = f"read_parquet('{DIR}/{layout}/**/*.parquet', hive_partitioning=true)"
        for name, query in (("execute", f"CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM {source};"),
                            ("k = 3, execute", f"CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM {source} WHERE k = 3;"),
                            ("count", f"SELECT count(*) FROM {source};")):
            for _ in range(7):
                sql.append(query)
                names.append(f"{layout}: {name}")
    out = subprocess.run(["duckdb", ":memory:"], input="\n".join(sql), capture_output=True, text=True).stdout
    times = [float(x) * 1000 for x in re.findall(r"Run Time \(s\): real ([0-9.]+)", out)]
    times = times[1:] if len(times) == len(names) + 1 else times
    results = {}
    for name, time in zip(names, times):
        results.setdefault(name, []).append(time)
    for name, values in results.items():
        print(f"duckdb threads={threads:>2} {name:24} median {statistics.median(values[2:]):7.1f} ms"
              f"  best {min(values[2:]):7.1f}")


for count in (18, 1):
    run(count)
