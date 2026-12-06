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
  string aggregates, with DISTINCT, FILTER and ORDER BY inside the call.
- **Types**: integers of 8 to 64 bits, floats, decimals to 38 digits, booleans, strings, binary, UUIDs, dates,
  times, timestamps, intervals, and lists, structs and maps. A UUID is a `java.util.UUID`, ordered by its 16 bytes
  unsigned (the order of its canonical text); `CAST(u AS VARCHAR)` gives the text.
- **Files in SQL**: `FROM 'path.parquet'` and the other formats, read through the mounted storage; a directory
  (`FROM 'events/'`) or a glob (`FROM 'logs/*.csv'`) as one dataset table; `SQLEngine.attach` registers each file
  and subdirectory of a directory as its own table; a path outside every mount is refused unless external paths are
  allowed.

## Execution

- Columnar batches of 8,192 rows, with selection vectors and typed kernels for the common types.
- Hash joins with runtime filters that narrow the probe side's file scan; cost-based join ordering from HyperLogLog
  and file-metadata profiles, by dynamic programming up to eight tables.
- Radix sorting on normalized keys; top-N for ORDER BY with LIMIT; prefix sums, segment trees and monotonic queues for
  window frames.
- Sorts, aggregates, joins, windows, set operations and recursive queries spill to disk past a memory threshold, under
  an optional memory budget and a cap on spilled bytes.
- Every statement has a deadline and can be cancelled; results are capped in rows and bytes unless streamed.
- Projection and filter pushdown into every format; `COUNT(*)` answered from file metadata where it can be.

## Formats

| Format | Read | Write | Notes |
|---|---|---|---|
| CSV | yes | yes | Delimiters, quoting, comments, ragged rows, locale number grouping, type inference |
| JSON, JSON Lines | yes | yes | Arrays, one object a line, or objects in sequence; nested values |
| Parquet | yes | yes | Data page V1 and V2, dictionary and delta encodings, nested types; statistics, bloom filters and page indexes prune row groups and pages |
| Arrow IPC | yes | yes | File and stream formats, LZ4 and ZSTD bodies, dictionaries |
| Avro | yes | yes | Object container files: null, deflate, snappy and zstandard codecs |
| Delta Lake | yes | yes | Deletion vectors, classic and V2 checkpoints, time travel, vacuum, UPDATE, DELETE and MERGE, commit coordinators |
| Apache Iceberg | v1 to v3 | v2 | Position and equality deletes, v3 deletion vectors, partition transforms, time travel, snapshot expiry, copy-on-write and merge-on-read mutations |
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

## Safety

- Untrusted files are read within caps: decompressed sizes and ratios, page and footer sizes, nesting depths and
  record sizes are checked before memory is allocated, and a malformed file is CORRUPT, never a crash.
- Paths in table metadata are confined to the table, through symlinks, unless external paths are allowed.
- SQL text is bounded in size and nesting; parameters are bound into the syntax tree, never into the text.

## Interoperability

The test suite reads files written by DuckDB, Spark (with Delta and Iceberg), pyarrow, pyiceberg, delta-rs and
fastavro, and checks that they read the files written here. Those tests skip when their tool is absent.

Spark 4.1 refuses a Parquet UUID column when it infers the schema (`PARQUET_TYPE_ILLEGAL`); given a schema that
declares the column `binary`, it reads the 16 bytes. Spark reads the UUID columns of Delta tables written here as
`binary`, and those of Iceberg tables through the Iceberg runtime as UUIDs.

## The command-line tool

`libbigdata` runs one statement (`-e`), a script (`-f`) or an interactive session, over CSV, Parquet and the other
formats, with table, CSV or JSON output streamed as it arrives. README.md shows how to build and run it.
