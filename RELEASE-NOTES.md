# libbigdata 1.0.6 (Java)

`com.libdbm:libbigdata:1.0.6`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.5. The
command-line tool is the shaded `libbigdata-1.0.6-cli.jar`.

## New

- **An Iceberg table at a named metadata file**: `IcebergBackend.file(location)` is a read-only backend whose current
  metadata is the file named, as an Iceberg REST catalog's `loadTable` gives it in `metadata-location`, rather than
  the highest-versioned file a listing finds. The file is read confined to the table root, its version taken from its
  name (`v<n>` or `<n>-<uuid>`); a name of neither form is INVALID. A pinned snapshot or time is looked up in that
  file. A commit through it is UNSUPPORTED.

# libbigdata 1.0.5 (Java)

`com.libdbm:libbigdata:1.0.5`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.4. The
command-line tool is the shaded `libbigdata-1.0.5-cli.jar`.

## New

- **Directories and globs in SQL**: `FROM 'events/'` reads a directory that no table format holds as one table, and
  `FROM 'logs/*.csv'` the files a glob matches, through the dataset reader: the files' schemas unified by name,
  `key=value` directories as columns, files pruned by partition. `SQLEngine.register` takes a directory or a glob
  too, and keeps the listing and schema it found: a file added later is seen once the directory is registered
  again, while a path in SQL lists it at each statement. A glob may hold no `..` segment.
- **Creating a table at a path**: `CREATE TABLE [IF NOT EXISTS] 'path' AS query` creates a Delta table of the
  query's rows at a missing path or an empty directory. `EngineOptions.create(true)` lets an INSERT do the same,
  its columns named by its column list, else by its query; it is off by default, so a mistyped INSERT path still
  makes no table. A directory holding files is never written over.
- **A table for each file of a directory**: `SQLEngine.attach(location)` registers each top-level file a format
  reads as a table named by its stem (`orders.csv` as `orders`), and each subdirectory as a table named as it is:
  the Delta or Iceberg table there, or else the dataset of its files. `key=value` subdirectories, and names
  starting with `.` or with `_` and no `=`, are skipped. All of them or none are registered: two entries of one name
  (compared without case), a name already registered, or an entry that cannot be read fails the call.
- **CLI**: `-d, --dataset name:path` and the REPL's `.load dataset name:path` load a directory, a glob or a file as
  one table; `--files path` and `.files path` register each entry of a directory as a table, as `attach` does;
  `--create` sets `EngineOptions.create`.
- **S3 endpoints with a path**: `S3Options.endpoint` may have a path, such as `http://host/s3`, with path-style
  addressing; the path starts every request's path and is signed with it. Virtual-hosted addressing still refuses
  an endpoint with a path, now with "S3Options.endpoint with a path needs path-style addressing" where it said
  "must have no path".

### Changed behaviour

- `DeltaMutations.insert` into a location with no Delta log creates the table as version 0, as `DeltaFormat`
  documents for the fallback writer, where it failed with MISSING. SQL's INSERT still refuses a missing table unless
  `EngineOptions.create` is set.
- `Statement.CreateTable` has a `registered` component, false for a `'...'` path; `EngineOptions` has a `create`
  component.
- A glob is refused as the target of INSERT, UPDATE, DELETE, MERGE and CREATE TABLE with INVALID.

# libbigdata 1.0.4 (Java)

`com.libdbm:libbigdata:1.0.4`, JDK 25, the JPMS module `com.libdbm.bigdata`; `com.libdbm:libcompress` is 1.1.1, for its
performance improvements, and the other dependencies are those of 1.0.3. The command-line tool is the shaded
`libbigdata-1.0.4-cli.jar`.

# libbigdata 1.0.3 (Java)

`com.libdbm:libbigdata:1.0.3`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.2. The
command-line tool is the shaded `libbigdata-1.0.3-cli.jar`.

## New

- **Parquet page size**: `ParquetOptions.split` sets the estimated bytes at which the writer starts a new data page,
  1 MiB by default, as before. A smaller split writes more pages a column chunk, each in the offset index, so a
  filtered read skips more of a row group. A dictionary-encoded column's indices are now split into pages too,
  measured by their packed bytes, where they were always one page.
- **Local timestamps**: a Parquet timestamp column not adjusted to UTC, and a Delta `timestamp_ntz` column, read
  back with `ParquetWriter.LOCAL` set to true in the field's metadata. A TIMESTAMP field so marked is written to
  Delta as `timestamp_ntz`: the table's protocol lists the `timestampNtz` reader and writer feature, at reader
  version 3 and writer version 7, and its data files hold the column not adjusted to UTC. delta-rs reads the table.
- **Ending a Parquet row group early**: `ParquetWriter.Sink.flush()` writes the buffered rows as a row group and
  keeps the sink open, so a caller can end each group where its key changes: each key's rows, and its group's
  statistics, are then in one group, and a lookup of the key keeps that group alone. Groups are still cut every
  `ParquetOptions.rows` rows between flushes.
- **Footer metadata at close**: `ParquetWriter.Sink.close(Map<String, String>)` writes pairs known only once the rows
  are written, such as the range of keys the file holds, after `ParquetOptions.metadata`'s, each replacing the one of
  the same key there. A key the writer sets itself is INVALID, and the file is abandoned.

### Changed behaviour

- A dictionary-encoded column chunk whose packed indices pass 1 MiB is written as more than one data page, where it
  was one. That takes at least 699,051 values, NULLs included, at the writer's largest dictionary of 4,096 keys, so
  a row group of the default 100,000 rows is written as before unless a list column in it holds that many elements.
  Readers see the same values.
- A table read from a Parquet file whose timestamps are not adjusted to UTC, or from a Delta table of a
  `timestamp_ntz` column, writes them back as they were read, where they were written adjusted to UTC; its schema
  carries the `ParquetWriter.LOCAL` mark, so it no longer equals one built without it. The timestamp values are
  unchanged.
- An append to a Delta table writes each timestamp column as the table declares it, `timestamp_ntz` not adjusted
  to UTC and `timestamp` adjusted, whatever the rows' mark; an overwrite that adds a `timestamp_ntz` column raises
  the table's protocol to list `timestampNtz`. A table of a `timestamp_ntz` column is written to, where the writer
  refused its `timestampNtz` feature.
- A DELETE that first gives a Delta table deletion vectors keeps the features its protocol lists or implies (column
  mapping, `timestampNtz`, V2 checkpoints), where it replaced them with `deletionVectors` alone.

# libbigdata 1.0.2 (Java)

`com.libdbm:libbigdata:1.0.2`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.1. The
command-line tool is the shaded `libbigdata-1.0.2-cli.jar`.

## New

- **A cap on open file channels**: local storage keeps at most 256 channels open besides those a read holds
  (`new LocalStorage(durable, handles)` sets another cap, 0 for none). An input whose channel was closed opens its
  file again at its next read, and fails with CONFLICT for a file renamed over since or MISSING for a deleted one.
- **Coalesced Parquet reads**: a row group's column chunks are read in merged ranges, chunks at most
  `ParquetOptions.gap` apart (64 KiB by default) and together at most `ParquetOptions.span` (64 MiB) in one storage
  read: one request for a row group of adjacent columns on object storage, where each chunk was a request of its own.
  `gap(-1)` reads each chunk by itself, as before.
- **Iceberg replace commits**: `IcebergWriter.replace(storage, root, snapshot, added, removed)` commits a
  compaction: the removed data files and their position delete files out, the caller's files that hold their rows
  in, as one `replace` snapshot with its summary counts. `snapshot` is the one the caller read the removed files at;
  appends since it are kept and the replace is built on them, and any other commit since is CONFLICT.
- **Iceberg sort order**: `IcebergOptions.sort(List<SortField>)` records the table's sort order at every commit,
  as a new order or an equal one the table has, made the default, as pyiceberg reads it. The order is recorded
  only: rows are written as given.
- **Reads after an interrupt**: a local input whose channel an interrupted read closed opens it again at its next
  read, where every later read failed before.
- **CREATE TABLE on an interrupted worker**: a CREATE TABLE whose worker thread was interrupted while its query ran
  registers its table; before, it answered success and registered nothing.
- **Concatenating past an array**: joining columns into more rows, or more bytes of a fixed-width column, than an
  array holds is INVALID, where it threw.
- **Long file names on local storage**: a file whose name is up to 255 bytes long is written, published and
  recovered; a name over 228 bytes failed, its temp file's name being too long.
- **Regular expressions under a deadline**: `REGEXP_MATCHES`, `REGEXP_REPLACE`, `REGEXP_EXTRACT` and
  `COLUMNS('regex')` stop at the statement's deadline or cancellation. A long match ran on past the timeout the
  caller was answered with, holding the engine, so the next statement waited for it.
- **Faster regular expressions**: over a million rows, `REGEXP_MATCHES` runs in about half the time and
  `REGEXP_EXTRACT` in about 60% of it; `REGEXP_REPLACE` shares the change, unmeasured.
- **Iceberg DML beside appends**: a DELETE, UPDATE or MERGE whose snapshot an append moved on reads only the appended
  files to check them, where it read every file its filter had pruned.
- **Local reads under the handle cap**: opening a file again, and closing channels past the cap, happen outside the
  pool's lock, so a slow open holds up no other read.
- **`ArrowReader.read(byte[], ScanOptions)`**: an in-memory Arrow file or stream read under the projection and caps
  a read from storage takes.

### Changed behaviour

- With more than 256 local inputs open, an input whose channel was closed opens its file again by name: a file
  deleted or renamed over since it was opened is MISSING or CONFLICT, where before it was read through the open
  channel. `new LocalStorage(durable, 0)` keeps the old behaviour.
- `ArrowReader.read(byte[])` reads under `ScanOptions.defaults()`, as a read from storage does: a batch past 1 GiB,
  or more than 10 million rows or 1 GiB of columns, is LIMIT, and a body that decompresses past 1 GiB is CORRUPT,
  where before no cap applied. `read(bytes, ScanOptions.builder().maxRows(null).maxBytes(null).build())` reads as
  before.
- A LIMIT message names the Java call that lifts its cap, such as `ScanOptions.builder().maxBytes(null)` or
  `IcebergOptions.builder().entries(null)`, where it named the Dart library's options (`maxBytes: null`,
  `maxPlanEntries`, `maxBlockBytes`, `readBatches`). A caller matching the old text needs the new.
- An S3 response that declares a DOCTYPE fails with "S3 response is not XML: DOCTYPE is disallowed", the XML
  parser's own refusal, where it failed with "S3 response has a DTD". The kind is unchanged.

### Internal

- The SQL engine and the DataFrame internals pass a failure up by throwing it, caught at each public method and
  returned there as the Err it was, its kind and text kept; the public API still returns `Result`. A window whose
  call fails mid-partition returns the partition's memory, as before.
- The hash join and the mark join share one task loop and one Grace partitioner, and Delta's DELETE, UPDATE and
  MERGE run on the same file driver as Iceberg's. Their results, files and protocol changes are as before.
- The build checks formatting: `./mvnw verify` runs `spotless:check` (the Eclipse formatter with
  `eclipse-formatter.xml`, imports ordered, no wildcard imports), and `./mvnw spotless:apply` fixes it.
  `./mvnw rewrite:run` writes out wildcard imports (`rewrite.yml`). The sources are formatted to match.

# libbigdata 1.0.1 (Java)

`com.libdbm:libbigdata:1.0.1`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.0. The
command-line tool is the shaded `libbigdata-1.0.1-cli.jar`.

## New

- **`ParquetFile`**: random access to a Parquet file's row groups. Open it once, list its groups with their first
  row, row count and column bounds, find the groups a filter can match, and read a group's columns, or chosen rows of
  it through the page index, from many threads.
- **`FixedColumn`**: fixed-width binary values in one array, for UUIDs and other fixed-size keys, filtered, joined and
  grouped as other columns are.
- **Raw-byte filters**: a `RowFilter` on a `byte[]` prunes Parquet row groups by statistics and bloom filters,
  compared as unsigned bytes.
- **A UUID type**: UUID columns are `java.util.UUID`, written in each format's UUID form (CAPABILITIES.md has the
  table).
- **Parquet footer metadata**: `ParquetOptions.metadata` writes key/value pairs into the footer; a key the writer
  sets itself is INVALID.
- **Iceberg `append` of existing files**: `IcebergWriter.append` registers Parquet files in a table without copying
  them, with their statistics from the footer, identity partition values, and a name mapping for files with no field
  ids. A file outside the table needs `external`; a file already in the table is not detected, and its rows would be
  counted twice.
- **Iceberg snapshot summary properties**: `IcebergOptions.summary` adds properties to every snapshot committed by a
  write, an append or a mutation.
- **Iceberg write summaries**: a write's snapshot summary now records `added-data-files` and `added-records`, as an
  append and a mutation do.
- **Delta `txn` and `domainMetadata` actions**: `DeltaLog.commit` takes a `DeltaLog.Transaction` and a new
  `DeltaLog.Domain`, read back through `Snapshot` and kept by checkpoints. A domain needs the `domainMetadata` writer
  feature; a table with that feature is no longer refused by the writer.

### Changed behaviour

- A UUID column of Parquet, Iceberg, Arrow or Avro now reads as `java.util.UUID`, where it read as its canonical
  text. `CAST(u AS VARCHAR)` in SQL, or `UUID.toString()`, gives the text back. A UUID value of an Iceberg column must
  be a UUID: text is INVALID on a mutation and CORRUPT in a data file.
- Spark 4.1 refuses a Parquet UUID column written here when it infers the schema; pass a schema declaring the column
  `binary`.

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

