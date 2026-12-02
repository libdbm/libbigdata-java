# libbigdata 1.0.0 (Java)

`com.libdbm:libbigdata:1.0.0`, JDK 25, the JPMS module `com.libdbm.bigdata`; depends on `slf4j-api` 2.0.17 and
`com.libdbm:libcompress` 1.1.0. The command-line tool is the shaded `libbigdata-1.0.0-cli.jar`.

The first release: a pure-Java library for analytical data work, with no native code. CAPABILITIES.md describes it in
full.

## What it has

- **A DataFrame API and an embedded SQL engine**: joins (inner, outer, semi, anti, lateral), subqueries, CTEs and
  recursive queries, window functions, grouping sets, set operations, views, parameters, EXPLAIN, and INSERT, UPDATE,
  DELETE and MERGE on in-memory, Delta and Iceberg tables. Operators spill to disk past a memory threshold, every
  statement has a deadline and can be cancelled, and results are capped unless streamed.
- **Formats**: CSV, JSON and JSON Lines, Parquet, Arrow IPC (file and stream), Avro, Delta Lake and Apache Iceberg
  (format versions 1 to 3 read, 2 written), each read and written; directory, glob and Hive-partitioned datasets.
- **Storage**: local files (durable commits, a sandbox of mounts), memory, and S3 (SigV4, multipart uploads,
  retries with a budget and an overall deadline, rotating credentials).
- **The `libbigdata` command-line tool**: one statement, a script or an interactive session, with table, CSV and JSON
  output streamed as it arrives.

## Highlights

- Parquet bloom filters and page indexes, read to prune row groups and pages, and written.
- Runtime join filters: a hash join's build keys narrow its probe side's file scan, for integer, text, date,
  timestamp, decimal and float keys.
- Cost-based join ordering from HyperLogLog and file-metadata profiles and filter selectivity.
- Zero-copy column slices and selection vectors.
- Delta deletion vectors and V2 checkpoints with sidecars, read and written; commits over a concurrent append their
  predicate cannot read.
- Interval columns in Parquet, Delta and Iceberg; subqueries in ON, ORDER BY and GROUP BY.
- Hardened against untrusted input: every decoder reads within caps, a malformed file is CORRUPT rather than a
  crash, globs and SQL text are matched and parsed in linear time, and paths in table metadata are confined to the
  table.

## Known limits

- One thread per query, and one statement at a time per engine: operators run in turn, not in parallel (R-5, R-53).
- `APPROX_COUNT_DISTINCT` is exact.
- Iceberg tables are written in format version 2; there is no REST catalog.
- delta-rs 1.6.0 cannot read tables with a V2 checkpoint; Spark and DuckDB do.
- No JDBC driver and no user-defined functions yet.

