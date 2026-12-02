# Benchmarks

How fast the library is, measured with the scripts in `bench/`, on an Apple M5 Max (18 cores) with JDK 25.0.4.1, on
2026-12-01, at a machine load of about 4 to 6. Times are in milliseconds; each is the median of the last 5 of 7 runs
in one JVM, the best of two passes, unless a section says otherwise.

## Running them

All need `JAVA_HOME` set to a JDK 25. `bench/run.sh` comes first: it builds the class path and writes the inputs.

| Script | What it measures |
|---|---|
| `bench/run.sh [rows] [passes]` | The SQL workloads of `bench/queries.sql` over in-memory tables, and the spilled ones of `bench/spill.sql`; the inputs come from `bench/Data.java` (1,000,000 rows by default) |
| `bench/dataset.sh [passes]` | Hive-partitioned datasets (10 and 100 files) read whole, pruned to one partition, and counted |
| `bench/s3.sh [passes]` | The S3 workloads against a throwaway SeaweedFS container, with every request counted by a proxy |
| `bench/cli.sh [runs]` | The command-line tool as a process, plain and with a JDK 25 AOT cache |
| `bench/memory.sh <before> <after> [runs]` | Peak memory and the smallest heap each workload completes in, for two builds |
| `bench/engines/sql.py` | `bench/queries.sql` in DuckDB or Spark, timed the same way, for the comparison below |

`python3 bench/compare.py <results> [<earlier results>]` summarizes a results file, and given an earlier one, the
ratio of each workload's time to its time there.

## SQL, compared with DuckDB and Spark

The 42 queries of `bench/queries.sql` over the same in-memory tables: `big` (1,000,000 rows of six columns), `mid`
and `dup` (100,000 rows), `dim` (1,000 rows). DuckDB 1.5.5 through its Python module, the tables loaded and each
result kept in a temporary table; Spark 4.1.1 (PySpark, JDK 21) with the tables cached and each result written to
the `noop` sink. Every engine gives the same answer to every query.

| Query | libbigdata | DuckDB, 18 threads | DuckDB, 1 thread | Spark `local[*]` | Spark `local[1]` |
|---|--:|--:|--:|--:|--:|
| `SELECT COUNT(*) AS c FROM big WHERE g < 500 AND id > 10` | 5.5 | 0.4 | 0.6 | 40.3 | 44.9 |
| `SELECT COUNT(*) AS c FROM big WHERE v > 500.0e0 AND g < 500` | 3.9 | 0.5 | 1.7 | 39.4 | 39.3 |
| `SELECT COUNT(*) AS c FROM big WHERE s = 'n17'` | 4.3 | 0.6 | 2.5 | 27.8 | 38.3 |
| `SELECT COUNT(*) AS c FROM big WHERE s LIKE 'n1%'` | 3.5 | 0.7 | 3.4 | 32.5 | 42.8 |
| `SELECT SUM(v * 2 + g) AS x FROM big` | 4.8 | 0.4 | 1.3 | 25.8 | 27.6 |
| `SELECT SUM(id + g * 3 - h) AS x FROM big` | 5.8 | 0.5 | 1.3 | 24.6 | 31.8 |
| `SELECT COUNT(*) AS c FROM (SELECT UPPER(s) AS u FROM big) q WHERE u LIKE 'N1%'` | 8.7 | 1.3 | 12.0 | 41.4 | 49.0 |
| `SELECT SUM(LENGTH(s \|\| t)) AS x FROM big` | 17.9 | 2.0 | 13.2 | 45.3 | 73.1 |
| `SELECT g, COUNT(*) AS c, SUM(v) AS s, AVG(v) AS a FROM big GROUP BY g` | 6.7 | 0.7 | 2.3 | 92.2 | 69.9 |
| `SELECT h, COUNT(*) AS c, SUM(v) AS s FROM big GROUP BY h` | 8.3 | 4.7 | 7.6 | 111.7 | 97.1 |
| `SELECT id, COUNT(*) AS c FROM big GROUP BY id` | 7.2 | 6.8 | 24.3 | 199.8 | 367.8 |
| `SELECT s, COUNT(*) AS c FROM big GROUP BY s` | 11.6 | 2.2 | 7.7 | 86.7 | 75.7 |
| `SELECT t, COUNT(*) AS c FROM big GROUP BY t` | 16.1 | 8.0 | 15.1 | 153.7 | 201.1 |
| `SELECT g, s, COUNT(*) AS c FROM big GROUP BY g, s` | 9.6 | 2.7 | 9.1 | 92.8 | 89.0 |
| `SELECT g, h, SUM(v) AS c FROM big GROUP BY g, h` | 12.2 | 4.7 | 8.0 | 129.5 | 111.9 |
| `SELECT COUNT(DISTINCT g) AS c FROM big` | 4.5 | 1.2 | 3.9 | 65.7 | 54.0 |
| `SELECT COUNT(DISTINCT h) AS c FROM big` | 2.8 | 3.2 | 5.4 | 86.6 | 76.0 |
| `SELECT COUNT(DISTINCT t) AS c FROM big` | 14.1 | 3.7 | 11.3 | 145.3 | 175.7 |
| `SELECT COUNT(*) AS c FROM (SELECT DISTINCT h FROM big) q` | 2.8 | 2.9 | 5.2 | 82.7 | 75.0 |
| `SELECT COUNT(*) AS c FROM (SELECT DISTINCT g, s FROM big) q` | 9.1 | 2.1 | 8.9 | 70.4 | 75.6 |
| `SELECT id FROM big ORDER BY v` | 15.5 | 6.7 | 37.3 | 168.7 | 289.8 |
| `SELECT id FROM big ORDER BY v, id` | 22.0 | 6.6 | 48.2 | 194.4 | 357.7 |
| `SELECT id FROM big ORDER BY s, id` | 19.3 | 8.3 | 50.9 | 207.4 | 466.7 |
| `SELECT id FROM big ORDER BY t` | 15.3 | 9.0 | 56.1 | 186.8 | 391.3 |
| `SELECT id, v FROM big ORDER BY v DESC, id LIMIT 10` | 5.6 | 0.9 | 4.1 | 22.5 | 31.2 |
| `SELECT id, t FROM big ORDER BY t LIMIT 100` | 8.8 | 0.8 | 3.6 | 23.1 | 38.0 |
| `SELECT COUNT(*) AS c FROM big a JOIN dim b ON a.g = b.g` | 6.8 | 0.4 | 0.6 | 30.6 | 30.1 |
| `SELECT SUM(b.w) AS c FROM big a JOIN dim b ON a.g = b.g` | 7.5 | 0.5 | 1.1 | 24.2 | 30.5 |
| `SELECT SUM(b.x) AS c FROM big a JOIN mid b ON a.h = b.h` | 11.3 | 1.6 | 2.6 | 40.2 | 46.9 |
| `SELECT SUM(b.x) AS c FROM mid b JOIN big a ON a.h = b.h` | 12.0 | 1.6 | 2.6 | 39.9 | 51.7 |
| `SELECT COUNT(*) AS c FROM big a JOIN big b ON a.id = b.id` | 20.1 | 5.1 | 9.9 | 167.2 | 168.8 |
| `SELECT COUNT(*) AS c FROM big a JOIN big b ON a.id = b.id AND a.g = b.g` | 36.4 | 10.4 | 23.9 | 189.5 | 625.5 |
| `SELECT COUNT(*) AS c FROM big a JOIN dup b ON a.h = b.h` | 9.0 | 2.3 | 6.0 | 39.4 | 43.2 |
| `SELECT COUNT(*) AS c FROM big a WHERE a.h IN (SELECT h FROM mid WHERE x = 3)` | 2.4 | 1.0 | 2.3 | 34.0 | 36.6 |
| `SELECT COUNT(*) AS c FROM big a WHERE EXISTS (SELECT 1 FROM mid m WHERE m.h = a.h AND m.x = 3)` | 2.1 | 4.1 | 13.8 | 30.5 | 38.9 |
| `SELECT COUNT(*) AS c FROM big a WHERE NOT EXISTS (SELECT 1 FROM mid m WHERE m.h = a.h AND m.x = 3)` | 3.2 | 4.0 | 13.6 | 30.3 | 39.1 |
| `SELECT COUNT(*) AS c FROM (SELECT h FROM big UNION SELECT h FROM mid) q` | 3.7 | 3.3 | 8.4 | 95.7 | 122.6 |
| `SELECT COUNT(*) AS c FROM (SELECT h FROM big UNION ALL SELECT h FROM mid) q` | 0.9 | 0.2 | 0.2 | 13.1 | 17.3 |
| `SELECT COUNT(*) AS c FROM (SELECT h FROM big EXCEPT SELECT h FROM mid WHERE x = 3) q` | 5.2 | 4.3 | 13.3 | 119.0 | 120.8 |
| `SELECT COUNT(*) AS c FROM (SELECT h FROM big INTERSECT SELECT h FROM mid WHERE x = 3) q` | 4.4 | 2.4 | 8.3 | 89.7 | 87.6 |
| `SELECT COUNT(*) AS c FROM (SELECT id FROM big UNION SELECT id FROM big) s` | 8.8 | 6.5 | 75.4 | 141.0 | 337.8 |
| `SELECT COUNT(*) AS c FROM big WHERE v > 500.0` | 2.1 | 0.5 | 2.1 | 12.7 | 15.3 |

Over the 42 queries (geometric mean of the ratio of libbigdata's time to the other engine's):

| Against | libbigdata / other | libbigdata faster on |
|---|--:|--:|
| DuckDB, 18 threads | 3.6x slower | 4 of 42 |
| DuckDB, 1 thread | 1.2x slower | 14 of 42 |
| Spark `local[*]` | 9x faster | 42 of 42 |
| Spark `local[1]` | 11x faster | 42 of 42 |

- DuckDB runs a query on every core; libbigdata runs one on one thread (TODO.md, R-5). Against DuckDB on one thread
  it is level overall: faster on the large sorts, `GROUP BY id`, the `id` UNION and the semi joins, slower on the
  simple filters and small joins.
- Those simple queries take libbigdata 2 to 8 ms where DuckDB takes under 1 ms: a fixed cost a query, planning and
  batch setup more than the scan (TODO.md, R-52).
- Spark spends 13 to 40 ms planning a job for every query whatever its size; at a million rows that cost dominates.

## Spilled workloads

The set operations and the sort of `bench/spill.sql` over `small` (25,000 rows), under a spill threshold of 4,096
bytes, so every operator spills.

| Query (4,096-byte spill threshold) | libbigdata |
|---|--:|
| `SELECT COUNT(*) AS c FROM (SELECT h FROM small UNION SELECT id FROM small) q` | 7.2 |
| `SELECT COUNT(*) AS c FROM (SELECT id FROM small EXCEPT SELECT h FROM small) q` | 11.4 |
| `SELECT COUNT(*) AS c FROM (SELECT id FROM small INTERSECT SELECT h FROM small) q` | 10.4 |
| `SELECT id FROM small ORDER BY h, id` | 8.1 |

## The command-line tool

`bench/cli.sh`: the wall time of each run as a process, the median of 10 after two untimed runs, `java -jar` plain
and with a JDK 25 AOT cache trained once on the session `bench/cli.sql`, over `big.parquet` and `big.csv` (1,000,000
rows).

| Workload | java -jar | java -jar, AOT cache | AOT cache / plain | Answers |
|---|--:|--:|--:|---|
| `--version` | 66 | 57 | 0.86 | agree |
| `-e "SELECT 1"` | 125 | 71 | 0.57 | agree |
| `COUNT(*) big` | 156 | 80 | 0.51 | agree |
| `AVG, MAX big` | 252 | 132 | 0.52 | agree |
| `GROUP BY big` | 255 | 135 | 0.53 | agree |
| `-c big.csv, COUNT, AVG` | 604 | 478 | 0.79 | agree |
| `SELECT * 1M rows, table` | 616 | 518 | 0.84 | agree |
| `SELECT * 1M rows, json` | 861 | 779 | 0.91 | agree |
| `SELECT * 1M rows, csv` | 599 | 558 | 0.93 | agree |
| `REPL, 20 statements` | 796 | 560 | 0.70 | agree |

The AOT cache halves short runs, which are mostly the JVM starting and running the engine's code cold; it matters
less as a run's work grows. README.md shows how to train one.
