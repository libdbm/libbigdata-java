# Capabilities

libbigdata is a single JPMS module, `com.libdbm.bigdata`, on JDK 25. Its runtime dependencies are `slf4j-api` and
`com.libdbm:libcompress`; the command-line tool adds picocli. Every call that can fail returns a
`Result<T, ErrorDetails>` whose `Kind` names the failure (INVALID, MISSING, CORRUPT, LIMIT, DENIED, TIMEOUT, IO,
CONFLICT, INDETERMINATE, UNSUPPORTED); no public method declares a checked exception. What remains to be done is in
[TODO.md](TODO.md).

## Packages

| Package | Responsibility |
|---|---|
| `core`, `util` | `Result`, data types, decimals, intervals, schemas, columns and tables (zero-copy slices), row filters, limits |
| `storage` | `Location`, the `Storage` interface, local and in-memory storage, mounts, the local catalog |
| `storage.s3` | S3 storage: SigV4 signing, multipart uploads, retries under a budget and a deadline |
| `scan` | The format registry (`ServiceLoader`), the `Scan` contract, mutations, sources and sinks |
| `format.csv`, `format.json` | CSV, JSON and JSON Lines readers and writers, whole and in batches |
| `format.parquet` | Parquet reader and writer, with statistics, bloom filters and page indexes; `ParquetFile` for random access to row groups |
| `format.arrow` | Arrow IPC file and stream reader and writer, and an incremental sink |
| `format.avro` | Avro object container files, read and written |
| `format.delta` | Delta Lake tables: log replay, reads, writes, mutations, checkpoints, vacuum |
| `format.iceberg` | Apache Iceberg tables: metadata, reads, writes, mutations, snapshot expiry, catalogs |
| `format.dataset` | Directory, glob and Hive-partitioned datasets of any format |
| `sql.parser` | The SQL grammar and syntax tree, with nesting and size limits |
| `sql` | `SQLEngine`: planning, optimization and vectorized, spilling execution |
| `dataframe` | `DataFrame`: lazy operations lowered to the SQL planner, and I/O for every format |
| `cli` | The `libbigdata` command-line tool |

## SQL

- **Queries**: inner, outer, cross, natural and USING joins; semi and anti joins from IN and EXISTS; LATERAL; scalar,
  correlated, IN, EXISTS and `ANY`/`ALL` subqueries, also in ON, ORDER BY and GROUP BY; WITH and WITH RECURSIVE;
  UNION, INTERSECT and EXCEPT, with ALL and BY NAME; window functions with ROWS and RANGE frames, named windows and
  QUALIFY; GROUPING SETS, ROLLUP, CUBE and GROUP BY ALL; DISTINCT ON; `* EXCLUDE`, `* REPLACE` and `COLUMNS(...)`;
  LIMIT, OFFSET, FETCH and `LIMIT p%`; TABLESAMPLE; VALUES lists; statement parameters `$n` and `?`.
- **Statements**: INSERT, UPDATE (with FROM), DELETE and MERGE on registered tables and on Delta and Iceberg tables;
  CREATE TABLE, CREATE TABLE AS (also `CREATE TABLE 'path' AS`, a Delta table at an empty or missing path), DROP
  TABLE, CREATE VIEW; EXPLAIN, which shows the logical and physical plans with
  row estimates.
- **Functions**: string, numeric, conditional, date and time, and interval functions; regular expressions in a
  linear-time engine (no catastrophic backtracking); LIKE, ILIKE, GLOB and SIMILAR TO; statistical, ordered-set and
  string and list aggregates, with DISTINCT, FILTER and ORDER BY inside the call.
- **Types**: integers of 8 to 64 bits, floats, decimals to 38 digits, booleans, strings, binary, UUIDs, dates,
  times, timestamps, intervals, and lists, structs and maps. A UUID is a `java.util.UUID`, ordered by its 16 bytes
  unsigned (the order of its canonical text); `CAST(u AS VARCHAR)` gives the text.
- **Nested values in SQL**: LIST, STRUCT and MAP literals (`[1, 2]`, `{'a': 1}`, `MAP {'k': 1}`) and column types
  (`INTEGER[]`, `STRUCT(a INTEGER)`, `MAP(VARCHAR, INTEGER)`); casts between nested types and to and from text, as
  DuckDB 1.5.5 writes and reads it; indexing and slicing (`l[1]`, `l[1:2:1]`, `s.a`, `s['a']`, `m['k']`), a MAP key
  of a LIST, STRUCT or BLOB found by value; and comparison, DISTINCT, grouping, joins and IN by value, a map's
  entries in order. The functions `LIST`/`ARRAY_AGG` (an aggregate and a window function), `list_extract`,
  `struct_extract`, `map_extract`/`element_at`, `map_contains`, `map_keys`, `map_values`, `list_value`,
  `struct_pack`, `MAP(keys, values)`, `map_from_entries`, and `LENGTH`/`LEN`/`ARRAY_LENGTH` of a LIST. `unnest` of
  a LIST, in `FROM` (also of an earlier entry's list) and in the SELECT list, two calls zipped.
- **Transactions**: sessions (`SQLEngine.session()`) run `BEGIN`, `COMMIT` and `ROLLBACK` over the engine's tables
  and views and, with a transaction log (`EngineOptions.transactions`), over Delta and Iceberg tables and the files
  `COPY ... TO` writes: each table pinned at its first read, writes staged over the pin, each file staged beside it,
  and one commit per table or file by two-phase commit, all or nothing,
  with recovery of a stopped engine's transactions (`SQLEngine.recover`) and resolution of a table a writer outside
  the log blocked (`SQLEngine.resolve`).
- **Files in SQL**: `FROM 'path.parquet'` and the other formats, read through the mounted storage; a directory
  (`FROM 'events/'`) or a glob (`FROM 'logs/*.csv'`) as one dataset table; `SQLEngine.attach` registers each file
  and subdirectory of a directory as its own table; a path outside every mount is refused unless external paths are
  allowed.
- **Table functions**: `range` and `generate_series` over BIGINT, or TIMESTAMP with an INTERVAL step, and `unnest` of a
  LIST, also of an earlier `FROM` entry's columns (`FROM t, range(t.n)`, `FROM t, unnest(t.l)`); `read_parquet`,
  `read_csv`, `read_json`, `read_avro` and `read_arrow` (and `read_csv_auto`, `read_json_auto`) of a path, glob,
  directory or list of paths, each file read in the function's format, with DuckDB 1.5.5's options: `hive_partitioning`,
  `union_by_name` and `filename` for every one, and each format's own (`read_csv`'s `delim`, `header`, `nullstr`,
  `columns`, `dateformat` and the rest; `read_json`'s `format`, `sample_size`, `ignore_errors`, `maximum_object_size`;
  `read_avro`'s `timestamps`). A call plans as a quoted path does: pruning, projection and `COUNT(*)` from footers.
- **CSV detection**: SQL reads a CSV file (a path, glob, directory, `register`, `attach` or `read_csv`) under the
  delimiter, quote, escape and header detected from a sample, as DuckDB 1.5.5 does; `CSVReader.sniff` detects for a
  Java caller.
- **`COPY ... TO`**: a query, a registered table or a path written to a CSV, Parquet, JSON, Arrow or Avro file,
  with DuckDB 1.5.5's options for each, streamed batch by batch and published at once; a file in a Delta or Iceberg
  table is refused.
- **`COPY ... FROM`**: a CSV, Parquet, JSON, Arrow or Avro file appended to a Delta, Iceberg or registered table, as
  the `INSERT ... SELECT * FROM read_<format>(...)` it stands for, its options the read function's.
- **`ALTER TABLE`**: ADD, DROP and RENAME COLUMN and RENAME TO of an engine table; ADD, DROP and RENAME COLUMN and
  SET and UNSET TBLPROPERTIES of a Delta table (DROP and RENAME under column mapping by name, which SET turns on) and
  of an Iceberg table, each a metadata-only commit, conflicting with a concurrent schema change alone.

## Execution

- Columnar batches of 8,192 rows, with selection vectors and typed kernels for the common types.
- Hash joins with runtime filters that narrow the probe side's file scan; cost-based join ordering from HyperLogLog
  and file-metadata profiles, by dynamic programming up to eight tables.
- Radix sorting on normalized keys; top-N for ORDER BY with LIMIT; prefix sums, segment trees and monotonic queues for
  window frames.
- Sorts, aggregates, joins, windows, set operations and recursive queries spill to disk past a memory threshold, under
  an optional memory budget and a cap on spilled bytes.
- Every statement has a deadline, checked while it is parsed, planned and run, and can be cancelled; results are
  capped in rows and bytes unless streamed.
- A CTE or view read more than once is held in the spill store, and window value functions read a spilled partition
  through cursors rather than whole.
- Projection and filter pushdown into every format; `COUNT(*)` answered from file metadata where it can be.

## Formats

| Format | Read | Write | Notes |
|---|---|---|---|
| CSV | yes | yes | Delimiters, quoting, comments, ragged rows, locale number grouping, type inference, custom line terminators read whole or in batches |
| JSON, JSON Lines | yes | yes | Arrays, one object a line, or objects in sequence; nested values |
| Parquet | yes | yes | Data page V1 and V2, dictionary and delta encodings, nested types; statistics, bloom filters and page indexes prune row groups and pages |
| Arrow IPC | yes | yes | File and stream formats, LZ4 and ZSTD bodies, dictionaries, UTC and local timestamps |
| Avro | yes | yes | Object container files: null, deflate, snappy and zstandard codecs |
| Delta Lake | yes | yes | Deletion vectors, classic and V2 checkpoints, time travel, vacuum, UPDATE, DELETE and MERGE, commit coordinators, column mapping by name, schema and property changes |
| Apache Iceberg | v1 to v3 | v2 | Position and equality deletes, v3 deletion vectors, partition transforms, time travel, snapshot expiry, copy-on-write and merge-on-read mutations, schema and property changes |
| Datasets | yes | - | Directories, globs and Hive partitions of any format above, pruned by partition and by statistics |

`ParquetFile` opens a Parquet file once and reads its row groups by index: each group's first row, row count and
column bounds, the groups a `RowFilter` can match, and the named columns of a group, or of chosen rows of it through
the page index. It is safe to read from many threads. Every Parquet read reads a row group's column chunks in merged ranges:
chunks at most `ParquetOptions.gap` apart (64 KiB by default; -1 reads each by itself), and together at most
`ParquetOptions.span` (64 MiB) and the page cap, are one storage read, so a row group of adjacent columns costs one
request on object storage. `ParquetOptions.metadata` writes the caller's key/value pairs into the
footer, after the writer's own; `ParquetFile.metadata()` reads them back.

`IcebergWriter.append` registers Parquet files that already exist in an Iceberg table, where they are: each file's
footer gives its manifest entry (rows, size, value and NULL counts, bounds). The files' columns must match the table's
by name and type, and their field ids, when they carry them, must be the table's; a table given files with no ids
keeps a name mapping. A partitioned table takes each file's identity partition values. `IcebergWriter.replace` is
the commit of a compaction: it replaces live data files with Parquet files the caller wrote holding their rows, in one
`replace` snapshot, dropping the position delete files that apply only to the removed files. It is decided against
the snapshot the caller read the files at: built on a newer head when only appends landed since, CONFLICT otherwise,
so a concurrent delete is never undone. Spark, pyiceberg and DuckDB read the result. `IcebergOptions.summary` adds
the caller's properties, such as a watermark, to the summary of every snapshot the writer commits.
`IcebergOptions.sort` records the table's sort order (identity transforms on top-level columns, each ascending or
descending with its NULL order) as the default at every commit, reusing an equal order the table has; rows are written
in the order given, not sorted.

`DeltaLog.commit` commits `txn` actions (`DeltaLog.Transaction`), which an idempotent writer reads to skip a batch it
already wrote, and `domainMetadata` actions (`DeltaLog.Domain`), which keep an application's state apart from the
table's properties. Both read back through `Snapshot` and are kept by checkpoints. A domain needs the
`domainMetadata` writer feature in the table's protocol (UNSUPPORTED without it), and a domain starting `delta.` is
INVALID. The writer appends to and mutates a table with that feature, and keeps its domains.

A UUID column is stored as each format has it:

| Format | Written as | Read as UUID from |
|---|---|---|
| Parquet | `FIXED_LEN_BYTE_ARRAY(16)` with the UUID logical type, also from a string field marked `ParquetWriter.UUID` | that |
| Iceberg | `uuid` | `uuid` |
| Delta | `binary` marked `libbigdata.uuid` in its field metadata | that field; a partition by a UUID is refused |
| Arrow | `FixedSizeBinary(16)` of the `arrow.uuid` extension type | that |
| Avro | `fixed` of 16 bytes with `logicalType: uuid` | that, and a `string` with `logicalType: uuid` |
| CSV | canonical text | text, where the caller's schema says UUID |
| JSON | canonical text | never: a JSON read infers its schema, and keeps the text as a string |

A fixed-width column (`FixedColumn`) holds UUIDs and other fixed-size binary values in one array, and a `RowFilter`
on raw bytes (`byte[]`) prunes Parquet row groups through statistics and bloom filters, compared unsigned.

Compression comes from libcompress: Snappy, ZSTD, GZIP, deflate and LZ4; Brotli and LZO are refused as unsupported.

## Storage

- Local files, with commits made durable and a sandbox of mounts; in-memory storage for tests and staging.
- A cap on the file channels local storage holds open, 256 unless `new LocalStorage(durable, handles)` names
  another: past it, the least recently used idle channel is closed and its input opens the file again at its next
  read, refusing a file renamed over since (CONFLICT) or deleted (MISSING). With no cap (0), an input keeps its
  channel until closed.
- S3 and compatible stores: SigV4 signing, virtual-hosted and path-style addressing, multipart uploads, retries under a
  budget and an overall deadline, and rotating credentials.
- Staged writes on every storage (`Storage.prepare`, `resume`): content staged durably beside its target and
  committed whole later, by rename on local storage and `CopyObject` on S3, and picked up again after a restart.
- A transaction log on any storage (`StorageTransactionLog`) and table reservations in the local catalog registry,
  which the SQL engine's multi-table transactions commit through.
- Prepared Delta and Iceberg commits (`DeltaCoordinator.prepare`, `IcebergBackend.prepare`, and `resume`) through
  every built-in coordinator and backend: the next version staged, then published or discarded.

## Safety

- Untrusted files are read within caps: decompressed sizes and ratios, page and footer sizes, nesting depths and
  record sizes are checked before memory is allocated, and a malformed file is CORRUPT, never a crash.
- Paths in table metadata are confined to the table, through symlinks, unless external paths are allowed.
- SQL text is bounded in size and nesting; parameters are bound into the syntax tree, never into the text.
- A statement's parse is bounded in work (`maxParseWork`, a factor of its length) and its plan in query bodies
  (`maxPlannedBodies`), so a short statement cannot take exponential time or memory to parse or plan.

## Interoperability

The test suite reads files written by DuckDB, Spark (with Delta and Iceberg), pyarrow, pyiceberg, delta-rs and
fastavro, and checks that they read the files written here. Those tests skip when their tool is absent.

Spark 4.1 refuses a Parquet UUID column when it infers the schema (`PARQUET_TYPE_ILLEGAL`); given a schema that
declares the column `binary`, it reads the 16 bytes. Spark reads the UUID columns of Delta tables written here as
`binary`, and those of Iceberg tables through the Iceberg runtime as UUIDs.

## The command-line tool

`libbigdata` runs one statement (`-e`), a script (`-f`) or an interactive session, over CSV, Parquet and the other
formats, with table, CSV or JSON output streamed as it arrives. Its statements run through one session, so a script
or the REPL may run `BEGIN`, `COMMIT` and `ROLLBACK`; a transaction left open when it ends is rolled back. README.md
shows how to build and run it.
