# libbigdata 1.1.0 (Java)

`com.libdbm:libbigdata:1.1.0`, JDK 25, the JPMS module `com.libdbm.bigdata`; the dependencies are those of 1.0.6. The
command-line tool is the shaded `libbigdata-1.1.0-cli.jar`. This release brings the query bounds of the Dart library's
4.0.0 across: every statement's work is bounded, and its deadline reaches every phase. It also brings across 4.0.0's
query correctness fixes, its hardening of the Parquet, Arrow, Avro and CSV readers and writers, its hardening of
local storage, S3 storage and dataset listings, its handling of statements piped into the CLI, its Delta and
Iceberg table fixes, and its result types, which now agree with DuckDB 1.5.5's wherever 4.0.0's do. It adds 4.0.0's
sessions and multi-table transactions: `BEGIN`, `COMMIT` and `ROLLBACK` over the engine's tables and over Delta and
Iceberg tables, committed all or nothing by two-phase commit through a transaction log, with recovery.

## New

- **Nested values in SQL**, as DuckDB 1.5.5 has them:
  - **Literals and types**: `[1, 2]`, `{'a': 1, 'b': 'x'}` and `MAP {'k': 1}`, and the column types `T[]`,
    `STRUCT(a T, ...)` and `MAP(K, V)` (also `LIST(T)`, which DuckDB refuses). A list's elements, a CASE's branches,
    a COALESCE's arguments, a set operation's columns and the two sides of a comparison take their common shape,
    INVALID when they have none.
  - **Casts**: between nested types, a struct's members matched by name regardless of case; to VARCHAR as DuckDB
    writes a nested value (`[1, 2]`, `{'a': 1}`, `{k=1}`, text quoted where its reader would split it), and from
    text read back the same way. TRY_CAST gives NULL at the level that does not convert. INSERT, UPDATE and MERGE
    cast a value to a nested column's shape.
  - **Indexing**: `l[i]` (1-based, negative from the end), `l[a:b]` and `l[a:b:step]`, of a list and of text;
    `s.a`, `s['a']` and `(expr).a` of a struct, regardless of case; `m[k]` of a map, a LIST, STRUCT or BLOB key found
    by value. `s.a` names the column `a` of the table `s` when there is one, and the member otherwise, in a query
    and in an UPDATE's or DELETE's expressions.
  - **Comparing and grouping**: `=`, ordering, DISTINCT, GROUP BY, joins and IN compare nested values by value, a
    map's entries in order (`MAP {1: 'a', 2: 'b'}` is not `MAP {2: 'b', 1: 'a'}`), in memory and spilled.
  - **Writers**: every writer (Parquet, Arrow, Avro, CSV, JSON, Delta, Iceberg) refuses a malformed nested field, or
    a value its field does not describe, before it writes anything: INVALID `<format> cannot write column "<path>":
    <rule>`. A decimal inside a nested value is given at its scale by `Table.rows()`, `toString` and `describe`.
- **Table functions in `FROM`**, as DuckDB 1.5.5 has them:
  - **Series**: `range(stop)`, `range(start, stop[, step])` and `generate_series`, which keeps the stop, over BIGINT,
    or TIMESTAMP (and DATE) with an INTERVAL step, each value the previous shifted, so a month from January 31 gives
    February 29 and then March 29. A series may read an earlier `FROM` entry's columns (`FROM t, range(t.n)`, or an
    inner `JOIN ... ON`); an outer join to one is UNSUPPORTED. A zero step is INVALID, an INTERVAL of mixed signs
    UNSUPPORTED, a NULL argument an empty series; `maxOutputRows` and the deadline bound it.
  - **Files**: `read_parquet`, `read_csv`, `read_csv_auto`, `read_json`, `read_json_auto` and `read_avro` of a path,
    glob, directory or list of paths, resolved as a quoted path is (mounts, `external`, a Delta or Iceberg table
    refused). A file is read in the function's format; a directory or glob lists the function's files. The options
    `hive_partitioning`, `union_by_name` (taken; the files' schemas are always united by name) and `filename` (a
    column of each row's file) apply to every one; `read_csv` takes its delimiter, quote, escape, header, null
    strings, skip, sample size, `all_varchar`, date and timestamp formats (`%Y %m %d %H %M %S`), decimal separator,
    `columns`, `names`, `ignore_errors`, `max_line_size`, `null_padding`, `comment` and `encoding`; `read_json` its
    `format`, `sample_size`, `ignore_errors` and `maximum_object_size`; `read_avro` its `timestamps`, checked and with
    no effect on values. `read_arrow`, which DuckDB 1.5.5's core does not have, reads Arrow IPC files (the file and the
    stream form, `.arrow`, `.feather`, `.arrows` and `.ipc` listed) and takes the three dataset options alone. An
    option DuckDB has and this engine does not take is UNSUPPORTED, naming those it takes; another is INVALID.
    Arguments and options are constants, folded from expressions.
  - **API**: the parser's `Relation.Call`, and `DatasetScan.Builder`'s `files`, `hive` and `filename`.
- **CSV detection**, as DuckDB 1.5.5 detects it: SQL reads a CSV file under the delimiter (`,` `|` `;` tab),
  quote and escape (`"` doubled, `"` or `'` with `\`, or none) and header detected from a sample of the file, the
  first 1,000 records or 8 MiB, under the statement's deadline. A plain path, a glob, a directory, `register`,
  `attach` and `read_csv` detect; a glob, directory or list reads every file under its first CSV file's dialect.
  `read_csv`'s `delim`/`sep`, `quote`, `escape` and `header` fix their part, and `auto_detect = false` reads with
  the options given. A header-less file is named `column0`, `column1`, ...
  - **API**: `CSVReader.sniff(storage, location, options, hints)` detects for a Java caller, with
    `format.csv.Dialect` fixing parts; nothing else in the Java API detects. `Formats.with(format)` puts a format in
    place of the one of its name.
- **`COPY ... TO`**, as DuckDB 1.5.5 writes it: `COPY (query) TO 'file' [(options)]`, `COPY name TO ...` for a
  registered table or view, and `COPY 'path' TO ...` for a path read as `FROM 'path'` reads it, answered with the
  one-row `Count` (BIGINT) of the rows written. The format is `FORMAT csv|parquet|json|arrow|avro`, else the
  extension's (`.parquet`; `.json`, `.jsonl`, `.ndjson`, an object a line; `.arrow`, `.feather`, `.ipc`, an Arrow
  file; `.avro`), else CSV. Each format takes its own options: CSV `HEADER`, `DELIMITER`/`SEP`, `QUOTE`, `ESCAPE`,
  `NULL`/`NULLSTR`, `DATEFORMAT`, `TIMESTAMPFORMAT`; Parquet `COMPRESSION`/`CODEC` (snappy by default) and
  `ROW_GROUP_SIZE`; JSON `ARRAY`; Arrow `COMPRESSION` (`lz4`, `zstd`); Avro `COMPRESSION` (uncompressed by default,
  `deflate`, `snappy`) and `TIMESTAMPS`, checked with no effect. An option the format does not take is INVALID;
  `PARTITION_BY`, `PER_THREAD_OUTPUT`, `FILE_SIZE_BYTES`, `FORCE_QUOTE`, `ROOT_NAME` and Parquet's `lz4_raw` are
  UNSUPPORTED; every option is checked before the query runs. The rows stream batch by batch into the writer, which
  publishes the whole file at once, so a failure leaves the file as it was. The file resolves as a quoted path does;
  a read-only engine, a path outside the mounts and a file in (or that is) a Delta or Iceberg table are DENIED, a
  directory INVALID. In a session's transaction the file is staged (see Sessions and transactions).
  - **API**: the parser's `Statement.CopyTo`.
- **`COPY ... FROM`**, as DuckDB 1.5.5 reads it: `COPY target [(columns)] FROM 'file' [(options)]` appends a file's
  rows to a Delta, Iceberg or registered table as `INSERT INTO target [(columns)] SELECT * FROM
  read_<format>('file', options)` does, answered with the one-row `Count` of the rows appended. The format is chosen
  as for `COPY ... TO`; each option but `FORMAT` is the read function's named parameter, and `DELIMITER` is read as
  `delim`, as DuckDB's COPY reads it. INSERT's rules hold: columns by position, values cast, one commit or snapshot,
  `create`, the table's lock in the transaction log, and staging in a session's transaction, where a file inside the
  target's directory makes the append no blind one. A read-only engine and a path outside the mounts are DENIED.
  - **API**: the parser's `Statement.CopyFrom`.
- **Nested functions**, as DuckDB 1.5.5 has them:
  - **Aggregates**: `LIST(x)` and `ARRAY_AGG(x)`, a group's values as a `T[]`, NULLs kept, in input order or by an
    `ORDER BY` inside the call; NULL of no rows; with `FILTER`, and `DISTINCT` keeping each value where it is first
    met. As a window function over its partition and frames, under grouping sets, and spilled. The values are charged
    to the aggregate's budget, as STRING_AGG's are.
  - **Reading**: `list_extract(l, i)` and `struct_extract(s, 'k')`, which are `l[i]` and `s['k']`;
    `map_extract(m, k)` and `element_at(m, k)`, a LIST of the value at the key, empty when there is none;
    `map_contains(m, k)`, NULL of a NULL key; `map_keys(m)` and `map_values(m)`. A key is found by value, as an index
    finds it, and a string literal key is read as the map's key type.
  - **Building**: `list_value(...)` and `struct_pack(a := x, ...)`, which are the literals `[...]` and
    `{'a': x, ...}`; `MAP(keys, values)` of two lists, `MAP()`, and `map_from_entries(l)` of a list of two-member
    STRUCTs, whatever their names. Lists of other lengths, a NULL key and a key given twice are INVALID with DuckDB's
    messages. Any call takes a named argument `name := value`; only `struct_pack` reads the name.
  - **Lengths**: `LENGTH`, `CHAR_LENGTH` and `LEN` of a LIST count its elements, as `ARRAY_LENGTH(l[, 1])` does;
    `LEN` of text is `LENGTH`. Another dimension than 1 is UNSUPPORTED, and a STRUCT or a MAP is no argument
    (INVALID, `No function matches length(struct)`).
  - A function of another argument type is INVALID, `No function matches name(types)`. An unaliased call is named by
    its function (`list_extract`), as every call is, where DuckDB writes the call.
- **`unnest`**, as DuckDB 1.5.5 has it:
  - **In `FROM`**: `unnest(l)` gives a row per element of the LIST `l`, NULLs kept, and none of an empty or NULL list;
    a LIST of LISTs unnests one level. The column is `unnest`, renamed by a column list (`AS u(x)`). Of an earlier
    entry's list (`FROM t, unnest(t.l)`, `CROSS JOIN` or an inner `JOIN ... ON`) it is lateral, the entry's columns
    first; an outer join to it is UNSUPPORTED, as for a series. `maxOutputRows` and the deadline bound it.
  - **In the SELECT list**: a row per element of each row's list, with the row's other columns, inside an expression
    too; two calls zip, the shorter padded with NULL. It runs after HAVING, the window functions and QUALIFY, and
    before DISTINCT, ORDER BY and LIMIT, and may unnest an aggregate (`unnest(list(x))`); `*` beside it does not list
    its columns. Anywhere else (WHERE, GROUP BY, HAVING, a join condition, an aggregate's or a window's argument) it
    is INVALID, `UNNEST not supported here`.
  - The argument is one LIST: any other, an untyped NULL included, is INVALID, `unnest requires a single list as
    input`, where DuckDB gives no rows of `unnest(NULL)` in the SELECT list. A STRUCT or a MAP is UNSUPPORTED, where
    DuckDB expands a STRUCT into columns in the SELECT list. In `FROM`, `recursive := false` is taken, `recursive :=
    true` is UNSUPPORTED and another option is INVALID; in the SELECT list a named argument is a second argument.
- **`ALTER TABLE`**, as Dart 4.0 has it, answered with the one-row `version` (BIGINT) of the commit made, -1 when
  nothing changed:
  - **Forms**: `ADD [COLUMN] [IF NOT EXISTS] name type`, `DROP [COLUMN] [IF EXISTS] name`, `RENAME [COLUMN] old TO
    new`, `RENAME TO name`, and Spark's `SET TBLPROPERTIES ('k' = 'v', ...)` and `UNSET TBLPROPERTIES [IF EXISTS]
    ('k', ...)`. An added column is nullable and NULL in every row; `NOT NULL`, `DEFAULT` (which DuckDB 1.5.5 takes),
    a nested field (`ADD COLUMN a.b`) and `ALTER COLUMN` are UNSUPPORTED.
  - **An engine table** (registered or made by CREATE TABLE) takes every form but the properties, which are
    UNSUPPORTED; a view is INVALID, and a table's last column is not dropped. A name registered from a lake table
    takes RENAME TO alone, which renames the registration; its other forms are UNSUPPORTED, "write the table by its
    path instead", as its DML is.
  - **A Delta table**, by path, in one commit of a `metaData` action (and a `protocol` one when a feature is added)
    that adds and removes no file. ADD takes a new physical name and column id under column mapping. DROP and RENAME
    COLUMN need `delta.columnMapping.mode=name`, keep the data files, and refuse a partition column; a re-added name
    never reads a dropped column's data. SET takes `delta.appendOnly`, `delta.enableDeletionVectors` and
    `delta.enableExpiredLogCleanup` (true or false, the first two adding their feature), the two retention intervals,
    `delta.isolationLevel`, `delta.minReaderVersion` and `delta.minWriterVersion` (an upgrade), `delta.feature.<name>
    = 'supported'`, and `delta.columnMapping.mode = 'name'`, which turns mapping on, each column its own physical name;
    `none` once on, and `id`, are UNSUPPORTED. Another `delta.` key is INVALID; a key outside `delta.` is kept.
  - **An Iceberg table** (format 1 or 2), by path, in one metadata file and no snapshot. ADD gives a new field id
    (`last-column-id` never goes down); DROP refuses a column a partition spec, the sort order or the identifier
    fields use, and the last one; RENAME keeps the id, and the old name in the name mapping. SET checks the write
    modes, the manifest-merge settings and the manifest sizes; `schema.name-mapping.default` and `format-version` are
    INVALID.
  - **Conflicts**: a commit won since the change read the table that changed its protocol or metadata (Delta), or its
    schema or partition spec (Iceberg), is CONFLICT; an append or a delete leaves the change valid.
  - Of a lake table in a session's transaction ALTER TABLE is UNSUPPORTED; RENAME TO of a lake table by path is
    UNSUPPORTED, as storage has no rename. delta-rs 1.6.0, DuckDB 1.5.5, pyiceberg 0.11.1 and Spark read the tables
    changed.
  - **API**: the parser's `Statement.AlterTable`; `DeltaWriter` and `IcebergWriter`'s `addColumn`, `dropColumn`,
    `renameColumn`, `set` and `unset`; `DeltaMutations.options(Context)` and `IcebergMutations.options(Context)`.
- **Writes to Delta tables that map their columns by name** (`delta.columnMapping.mode=name`, under the
  table-features protocol listing `columnMapping`, as Spark writes them): an append, an overwrite, UPDATE, DELETE,
  MERGE, `COPY ... FROM` and a session transaction write each data file by physical name, each column carrying its
  column id as its Parquet field id, and key each file's partition values and stats by physical name, as Spark does.
  The mutations and the conflict checks read and prune the files by those names, and a DELETE that turns deletion
  vectors on keeps `columnMapping` among the features. delta-rs 1.6.0 and DuckDB 1.5.5 read the tables written
  (DuckDB reads a mapped partition column as NULL). An overwrite with another schema is UNSUPPORTED (a new column
  would need a physical name), and so are `id` mode and the legacy writer version 5.
- **Sessions and transactions**: `SQLEngine.session()` gives a `Session`, which alone runs `BEGIN`, `COMMIT` and
  `ROLLBACK` (`SQLEngine.execute` refuses them, INVALID). Outside a transaction a session runs each statement as the
  engine does. Inside one, its statements see their own changes, which no other session sees until `COMMIT`; a
  failed statement aborts the transaction ("Current transaction is aborted (please ROLLBACK)"), and `COMMIT` of an
  aborted one rolls it back. A session's calls run one at a time in the order they arrive, from any thread; `close()`
  rolls back an open transaction, and `SQLEngine.dispose` closes every session first.
  - **Engine tables and views**: a transaction's CREATE, DROP, INSERT, UPDATE, DELETE and MERGE on them are its own
    until `COMMIT`. A table it reads is pinned at its first read; `COMMIT` fails with CONFLICT, "Another session
    changed N after this transaction read it; the transaction was rolled back", when another session changed a name
    it read or wrote since.
  - **Delta and Iceberg tables**: on an engine with a transaction log (`EngineOptions.transactions`), a
    transaction's writes to a lake table are staged over the table's pin, taken at its first read, and `COMMIT`
    writes one commit per table (one Delta version, one Iceberg metadata file) through the table's coordinator or
    backend, by two-phase commit: every table commits, or none does. A table whose commit another writer outside the
    log took after the decision is blocked (INDETERMINATE), and `SQLEngine.resolve(id, key, Resolution)` commits
    the transaction's change over it or abandons it. A transaction's Delta commit records `isBlindAppend` false when
    one of its INSERTs read the target, directly, through a view or through a CTE. Without a log, a transaction's
    write to a lake table is UNSUPPORTED; so is CREATE TABLE of a lake table, and DROP TABLE of an attached one.
  - **Files**: on an engine with a transaction log, a transaction's `COPY ... TO` writes the file to a staged object
    beside it, `.<name>.<transaction>.staged`, which the transaction alone reads as the file (by path, glob,
    directory and `read_*`); a later COPY of the file replaces it. At `COMMIT` the file is one more participant of
    the two-phase commit, moved into place, replacing what was there, with the tables or not at all; `ROLLBACK`, a
    no vote and `Session.close()` delete it, and recovery moves or deletes it as it finishes the transaction. A read
    on an engine with the log, of a file a committed transaction has not yet moved into place, reads the staged
    object. Without a log a transaction's COPY TO is UNSUPPORTED, as its write to a lake table is.
  - **Deadlines**: `COMMIT` runs under the call's deadline and `SQLEngine.cancel()`; one stopped before the decision
    rolls back, and one past it commits.
  - **Streams**: a stream opened in a transaction belongs to it: a failed batch aborts that transaction alone, and
    once it has committed or rolled back the stream gives one INVALID Err and ends.
- **Recovery**: an engine with a log finishes or undoes what a stopped engine left in it: a committed transaction is
  rolled forward, one undecided past its lease is aborted, and an aborted one is undone, through the coordinator or
  backend its record names. It runs when the engine opens, in the background, before each lake commit, and when
  `SQLEngine.recover()` is called. A read of a lake table on such an engine sees a committed transaction's commit
  that is not yet applied.
- **`Kind.CANCELLED`**: a statement stopped by `SQLEngine.cancel()` fails with CANCELLED, "Query was cancelled".
- **A parse work budget**: `EngineOptions.maxParseWork` (default `EngineOptions.WORK`, 16) bounds the expressions and
  tables a statement's parse reads to that many for each character of its text, plus 64; past it the parse is
  INVALID, "SQL takes too much work to parse: more than N expressions and tables read". `SQLParser(Long work)` takes
  the factor, null for no budget. `unbounded(true)` lifts it.
- **A planned-bodies budget**: `EngineOptions.maxPlannedBodies` (default 100,000) bounds the query bodies a statement
  plans, views and CTEs expanded at each reference included; past it the statement is LIMIT, "The statement plans
  more than N query bodies". `unbounded(true)` lifts it.
- **Shared CTEs and views spill**: with spilling on, a CTE or view read more than once is held in the spill store,
  its memory reserved from the budget and spilled past it, and released when the statement ends (on a stream, when
  it is closed).
- **Window value functions over a spilled partition by cursor**: LAG and LEAD of a constant offset, FIRST_VALUE,
  LAST_VALUE, NTH_VALUE of a constant position, and aggregates over a moving frame read a spilled partition through
  cursors at their offsets or frame bounds, so the partition is never read back whole. A LAG or LEAD whose offset is
  computed, an NTH_VALUE whose position is computed, and a RANGE frame with an offset over a TIME key still read it
  whole, within the materialization caps.
- **`DatasetScan.Builder.root(Location)`**: the location above which a dataset's listing looks for no table (see
  below). SQL sets it to the mount's root.
- **A differential test against DuckDB** (for maintainers): with `duckdb` 1.5.5 on the path, the test run compares
  the engine's answers and column types over the SQL corpora with DuckDB's, as the Dart library's
  `tool/sql_differential.dart` does, and fails on any difference the corpora do not list.

- **Staged writes**: `Storage.prepare(location, id, exclusive)` gives a `Pending` write, whose `stage()` makes the
  content durable beside the target (`.<name>.<id>.staged`, which a leading dot keeps out of table and dataset
  listings) and gives a `Prepared` write. Nothing is visible at the target until `Prepared.commit()`, which moves the
  content into place whole or not at all, and `abort()` discards it. `Prepared.token()` is a JSON-ready map that
  `Storage.resume(token)` turns back into the write after a restart, and `committed()` tells, by the content's
  SHA-256, whether a commit landed, as after a lost reply. An exclusive write creates the target only if it is absent
  (CONFLICT otherwise). Local storage commits by an atomic rename, S3 by a `CopyObject` (an upload above 5 GiB), and
  any other storage by copying, through the interface's default methods.
- **A transaction log**: `TransactionLog` and `StorageTransactionLog`, kept under a root on any storage, record each
  step of a two-phase commit once: a transaction's intent and lease, its prepared record, its decision (the first
  one written holds), the keys applied, and the keys a commit made outside the log blocked and how they were
  resolved. `lock` takes keys' locks in sorted order, aborting a holder past its lease that never decided and passing
  one that committed to a callback that finishes it; `pending()` lists what recovery has to finish, and `compact()`
  removes finished transactions after a grace period. The layout on storage is the Dart library's, so either library
  reads a log the other wrote.
- **Catalog reservations**: `CatalogTransaction.reserve`, `unreserve`, `reservation` and `version`. A reservation
  holds a table for a prepared transaction, recorded in the registry beside the table's version as Dart records it;
  registries written by 1.0 read unchanged. `DeltaCoordinator.catalog(catalog, inner, timeout)` and
  `IcebergBackend.catalog(catalog, retries, timeout)` set how long a commit waits for another transaction's
  reservation.
- **Prepared table commits**: `DeltaCoordinator.prepare(log, version, info, actions, id)` and
  `IcebergBackend.prepare(storage, root, version, json, id)` stage the commit of a table's next version without
  publishing it, and give the `Prepared` write that publishes it; `resume` turns its token back into it after a
  restart. A version that is not the table's next is CONFLICT. The filesystem coordinator and backend stage the
  commit file exclusively; the locked ones hold the table's lock until the commit or abort; the catalog ones reserve
  the table in the registry. A custom coordinator or backend refuses both with UNSUPPORTED unless it implements
  them. Under them, internally, are the Dart library's table participants: a transaction's statements staged over a
  pinned snapshot, the conflict rule run against what each statement read, and one commit per table that Delta
  readers and pyiceberg read as they read any other. Transactions commit through them.

- **Parquet row-group choice by the caller**: `ParquetFile.groups(filter, candidates)` judges only the row groups
  named, in any order, a repeat judged once, and gives the kept ones in file order. No other group's statistics or
  bloom filter is read, so a damaged filter in a group not named is never seen. A candidate out of range is INVALID.
- **Parquet sort order**: `ParquetOptions.sorting(List<ParquetSort>)` records the order the rows are written in as
  each row group's `sorting_columns`, which pyarrow reads. A `ParquetSort` names a leaf by its dotted path, as
  `blooms` does, with its direction and where NULLs go. The writer records the order as given and does not sort or
  check the rows. A column that is not a leaf of the file is INVALID, before anything is written.
- **Parquet ZSTD level**: `ParquetOptions.level(int)` sets the level ZSTD pages are written at, 1 to 22 (INVALID
  otherwise), 3 by default as before. Other codecs ignore it. The 1.0 constructor of `ParquetOptions` still compiles
  and takes the default level and no sort order.

### Changed behaviour

- A name followed by `(` in `FROM` is a table function call, as DuckDB 1.5.5 reads it: `FROM read_parquet('x')`
  parses, and an unknown name is INVALID, naming the table functions there are.
- A dataset's own columns, a `filename` column and then the partition keys, follow every file's columns in its
  schema, as DuckDB places them, where a key came before a column only a later file holds.
- SQL reads a CSV file under its detected dialect and header, where it read every file with a comma, a doubled `"`
  and a header: a `;`, `|` or tab file splits into its columns, a file that quotes with `'` reads its quotes, and a
  file of numbers alone (`1,2`) keeps its first row, with columns `column0`, `column1`.
- `CSVOptions` takes an empty `quote` or `escape` as none, which a read takes and a write refuses (INVALID), where an
  empty one was INVALID; the sniffer detects no quote for a file that never quotes.
- A keyword names a call's argument (`unnest(l, recursive := true)`), as DuckDB reads it, where it was a parse error.
- `LENGTH` and `CHAR_LENGTH` of a LIST count its elements, where they were INVALID ("cannot read a LIST as text");
  of a STRUCT or a MAP they are INVALID, `No function matches length(struct)`.
- An aggregate past its budget names LIST among the aggregates that hold values: "(DISTINCT, STRING_AGG, LIST,
  MEDIAN, a quantile or MODE)".
- `Statement` has three new cases, `Statement.CopyTo`, `Statement.CopyFrom` and `Statement.AlterTable`: code
  switching over it exhaustively needs three more cases.
- `ALTER TABLE` parses, where it was a parse error.
- INSERT, UPDATE, DELETE and MERGE of a name registered from a file or a lake table (`register(name, location)`,
  `attach`) and read through it are UNSUPPORTED, naming the path to write instead. They reported success and changed
  a table the file hid, so the rows written were never read.
- A Delta table that maps its columns by name is written, where every write was UNSUPPORTED ("column mapping ... is
  read, never written"). A table declaring a mode its protocol cannot hold (writer version 5, or 7 without the
  `columnMapping` feature) is UNSUPPORTED, "it declares delta.columnMapping.mode=M, which its protocol (r,w) cannot
  hold".
- A CAST of a nested value to VARCHAR gives its text (`[1, 2]`), where it was refused.
- `TYPEOF` names a binary value `BLOB`, alone and inside a nested type, as DuckDB does, where it gave `BINARY`.
- Two maps of the same entries in another order are two values for DISTINCT, GROUP BY, joins, MERGE and equality
  deletes, as `=` and DuckDB compare them, where they were one.
- A writer's message for a malformed nested field is `<format> cannot write column "<path>": <rule>`, the same in
  every writer, where each had its own.
- A decimal inside a nested value is a `Decimal` at its scale in `Table.rows()` and `Table.row(i)`, where it was the
  unscaled integer, and is written by the JSON writer at its scale (`[1.0, 2.5]`).
- A Delta or Iceberg commit through a `LocalCatalog` registry waits while another transaction holds the table's
  reservation, and after 30 seconds (or the factory's `timeout`) fails with TIMEOUT "The table K is reserved by
  transaction T, which neither committed nor aborted within D: recovery of that transaction clears its
  reservation". A transaction reserves the table it commits through such a registry.
- A registry entry holding a reservation and no version reads as an unregistered table, where it was CORRUPT.
- `SQLEngine.cancel()` gives CANCELLED where it gave TIMEOUT.
- A TIMEOUT names the phase the statement was in: "Query exceeded its deadline while parsing", "while planning",
  "while running" or "reading a batch", where every one said "during setup" or named no phase. The deadline is
  checked while parsing, while planning and while matching a regular expression, so a statement stuck in any of them
  stops at its deadline and frees the engine.
- With spilling on, a CTE or view read more than once is no longer bounded by `maxMaterializedRows` and
  `maxMaterializedBytes`; with spilling off (`threshold(0)`) the caps stand, LIMIT past them as before. EXPLAIN plans
  such a definition as before.
- `x BETWEEN lo AND hi`, `NULLIF(x, y)` and `x IS [NOT] TRUE/FALSE` evaluate x once. Of a column, a literal or a
  parameter they are planned as before, which scan pruning reads; of any other expression they are planned as one
  call, which EXPLAIN shows as `BETWEEN(...)`, `NULLIF(...)` or `IS TRUE(...)`. Nesting one in another no longer
  doubles the plan at each level. `between(x, lo, hi)` may now be written as a call too.
- The SQL nesting limit counts `END` as closing a level only when it closes a `CASE`: a column named `end`, or
  `t.end`, no longer closes one.
- `EngineOptions` has three new components, `maxParseWork` and `maxPlannedBodies` after `maxRecursion`, and
  `transactions` last; code calling its canonical constructor passes them (null for the defaults and for no log).
  The builder and `toBuilder` carry them.
- On an engine with a transaction log, an INSERT, UPDATE, DELETE or MERGE of a lake table outside a transaction holds
  the table's lock in the log while it commits, so it never lands between a transaction's prepare and its commit; it
  waits for a transaction holding the lock up to its deadline, TIMEOUT "... while waiting for the lock of K".
- `SQLEngine.dispose` closes every open session first, rolling back its transaction, and stops recovery after the
  transaction it is on, waiting for it within the same timeout.
- The CLI runs its statements through one session, so a script and the REPL may run `BEGIN`, `COMMIT` and
  `ROLLBACK`; a transaction left open when the run ends is rolled back. `Shell` has a new `session` component, and a
  constructor that opens one.
- A number below 1e-4 in magnitude is written with an exponent by CAST to VARCHAR and the CSV writer: `1e-05` where
  it was `0.00001`. The JSON writer is unchanged.
- `ILIKE ... ESCAPE` is planned as `ILIKE_ESCAPE(text, pattern, escape)`, which EXPLAIN shows; it reads the escape
  character as written, so an upper-case escape no longer lowers to another character.
- A CAST or column type of other than DECIMAL or NUMERIC with two numbers is INVALID, "Invalid VARCHAR(3,1): VARCHAR
  takes one precision"; TIMESTAMP's message is now this one.
- A quoted name holding a NUL character is a parse error, "A name cannot hold a NUL character".
- EXPLAIN writes the key of a file scan with `__` where it held a NUL character.
- Two FROM entries under one alias are INVALID, `Ambiguous reference to table "t" (duplicate alias "t", explicitly
  alias one of the tables using "AS my_alias")`, which a self-join without aliases now gives too.
- UPDATE of a column the table does not have is INVALID, `UPDATE sets "c", which is not a column of t`.
- A MERGE whose target and source names differ only in case is INVALID, "MERGE target and source are both named T;
  alias one to tell their columns apart".
- INSERT, UPDATE and MERGE of a finite value past the float32 range into a float32 column are INVALID, "CAST value
  1e+300 is out of range for float32", where it was stored as an infinity. An infinity or NaN is stored as before.
- The Arrow writer writes a timestamp with the zone `"UTC"`, so DuckDB and pyarrow read it as a timestamp with time
  zone; a field marked `ParquetWriter.LOCAL` is written with no zone. The Arrow reader marks a timestamp with no zone
  `ParquetWriter.LOCAL`, so a local timestamp stays local through Arrow and Parquet. Any zone still reads as the UTC
  instant.
- An Arrow string, binary, list or map column checks the offsets of a null row too: offsets that fall or pass the
  buffer are CORRUPT, "Arrow s: invalid byte offsets [2, -7)", and rows sharing data through a null row are CORRUPT
  where they were LIMIT.
- A Parquet page CRC mismatch names the offset where the page starts, "Parquet page CRC mismatch at offset 4", where
  it named the offset past the page.
- Parquet TIME(MILLIS), by its converted or its logical type, on a physical type other than INT32 is CORRUPT,
  `Parquet column "t": a TIME(MILLIS) annotation on INT64`, as the specification annotates INT32 only.
- A Parquet BYTE_ARRAY dictionary that is not text is charged as it will be held before it is decoded: past
  `ParquetOptions.page` it is LIMIT, "Parquet dictionary of N entries exceeds maxPageBytes=M once decoded; raise
  ParquetOptions.page".
- A table read of an Avro schema that expands to more than 65,536 fields is LIMIT, "Avro schema expands to more than
  the 65536 fields a table read allows"; a record read is not capped. An Avro fixed of negative size is CORRUPT when
  the schema is read.
- CSV `batches` takes a custom line terminator, where it was UNSUPPORTED, and `read` streams one as it streams `\n`:
  its caps apply as the table is read, so the two LIMIT messages for a whole-file read ("exceeding maxBytes=...",
  "past the ... one read can hold") are gone.
- The CSV writer quotes a value or header name holding `CSVOptions.comment`, so the file reads back whole with the same
  options. A `sentinel` holding the comment text is INVALID, and the sentinel message now reads "must be non-empty and
  contain no delimiter, quote, escape, comment, or newline character".
- A CSV NULL in a non-nullable string column is INVALID where it was CORRUPT, with the same message.
- A dataset whose glob root or directory is a Delta or Iceberg table, or lies inside one (`t/*.parquet`,
  `t/k=1/*.parquet`, `t/data`, `Dataset(t/k=1)`), is UNSUPPORTED "Dataset <location> holds the table <table>; read the
  table directly or list it as its own source" once it matches a file, where it read the table's data files directly,
  removed ones included. Each ancestor is asked, up to the mount's root in SQL (the top of the storage with
  `external`, and through `DatasetReader`, `DatasetScan` without a root, and the DataFrame API); a table above the
  mount's root is never named. On storage other than local, an ancestor is listed once for its children, and asked
  further only when a `_delta_log` or `metadata` directory is among them.
- A recursive local listing lists each real directory once. A directory a link inside the listed directory leads to
  is listed under the first such link in sorted order and not again under its own path or another link, where it was
  listed under each.
- A path holding a NUL character: `Location.file` throws `IllegalArgumentException` "The path holds a NUL character";
  `Location.parse` is INVALID "A location cannot hold a NUL character"; a path given to the engine (`attach`,
  `register`) is INVALID "A path cannot hold a NUL character"; and `LocalStorage` gives INVALID for any path the file
  system refuses, where an `InvalidPathException` escaped and SQL logged its stack trace.
- `Location.parse` refuses an authority made only of dots (`s3://../k`) as INVALID "Invalid authority in location
  ...", and S3 storage refuses such a bucket: as a path-style bucket it climbed out of the endpoint's prefix.
- S3 `stat` of an object whose HEAD has no readable `Last-Modified` is IO "S3 stat of <location> returned no readable
  Last-Modified", where its time was the epoch.
- Every S3 operation on a location whose bucket is not a bucket name is INVALID "Invalid S3 bucket name ..." before
  any request: `create` fails at once, where the write went ahead and its `commit` was INDETERMINATE (IO for a
  multipart upload).
- The CLI prints no banner and no prompts when stdin is not a terminal, so piped statements give only their results
  (`echo "SELECT 1;" | java -jar libbigdata-1.1.0-cli.jar -o json` is valid JSON), where the banner and `sql> `
  prompts were mixed into the output.
- Statements piped into the CLI exit 1 when any of them failed, after every statement has run, where the run exited
  0. A failed dot command does not count, and a session at a terminal still exits 0 after a failed statement.
- A Delta partition column's name is escaped in its partition directory as its value is, so a column named `../x`
  writes its files under the table. The name went into the path unescaped, and the files were written outside the
  table root.
- The Delta `_last_checkpoint` pointer and the Iceberg `version-hint.text` only move forward: an older checkpoint, or
  a commit of an older version, leaves a pointer that names a later one. One that cannot be read is overwritten.
  Neither is relied on for correctness; a writer racing another on storage with no conditional overwrite can still
  move one back.
- Iceberg writes no longer reuse partition field ids of removed specs: a new spec takes ids above the table's
  `last-partition-id`, which never decreases.
- An Iceberg merge-on-read UPDATE whose partition-only WHERE matches every row of a data file replaces the file, as
  copy-on-write does: the commit removes it and its position delete files and adds its live rows' new values, where
  it marked every row in a new position delete file and kept the file.
- A Delta or Iceberg UPDATE whose partition-only WHERE covers a data file with no live row left removes the file,
  where it was kept.
- Delta pruning keeps a file whose decimal statistic another writer rounded through a double. delta-rs 1.6.0 writes a
  decimal's statistics as the shortest form of a double near it (`12345678901234568` for 12345678901234567), a bound
  on the far side of the row, so `WHERE m < 12345678901234567.00` skipped the file. A bound that is a double's form,
  where that double's neighbours lie within one unit of the column's scale, or that has digits past the scale, is
  widened by eight doubles; any other bound still prunes exactly.
- An Iceberg Puffin footer that fits its file but is over the 128 MiB metadata cap is LIMIT "Iceberg Puffin file F
  declares a N-byte footer, over the C-byte cap", where it was CORRUPT with a message saying it did not fit.
- Result types follow DuckDB 1.5.5 and the Dart library's 4.0.0. A query's values are unchanged; the column types
  of these results differ:
  - ROUND, FLOOR, CEIL, TRUNC and ABS of a decimal keep its precision: `ROUND(1.005, 2)` is a DECIMAL(4,2) where
    it was a DECIMAL(38,2).
  - A decimal literal's precision counts its leading zeros: `0.5` is a DECIMAL(2,1) and `0.000` a DECIMAL(4,3).
  - A negated literal keeps its type: `-1.5` is a DECIMAL(2,1) where it was a DECIMAL(38,1), and `-2147483648` a
    BIGINT, the type of 2147483648, where it was an INTEGER.
  - ABS and ROUND of an integer keep its type, where ABS gave a BIGINT and ROUND a DOUBLE; of NULL, both are a
    BIGINT. A result past its type is INVALID "integer overflow in "ABS" of -128: the result exceeds the signed
    8-bit range", so `ABS(CAST(-2147483648 AS INTEGER))` fails where it gave 2147483648.
  - An arithmetic operand that is the NULL literal takes the other side's integer type: `NULL + 1` and
    `MOD(x, NULL)` of an INTEGER x are INTEGER, where they were BIGINT.
  - A decimal VALUES column holds an integer cell at its type's digits (an INTEGER 10, a TINYINT 3), where every
    integer took 19: `VALUES (1), (2.5)` is a DECIMAL(11,1) where it was a DECIMAL(20,1).

- A COMMIT whose decision is lost (the transaction log took no answer to COMMITTED nor to the fallback ABORTED) is
  INDETERMINATE naming the transaction, where it was IO. The tables it changed are held: a statement that reads or
  writes one, or registers its name, is INDETERMINATE naming the transaction until `SQLEngine.recover` (or the
  recovery pass before the next commit) learns the decision, then installs the changes if it was COMMITTED or drops
  them if not. A decision still unknown keeps them held.
- A COMMIT past its deadline before its decision is TIMEOUT and decides nothing. Once its decision has started, the
  caller waits for it up to five seconds past the deadline, then is answered INDETERMINATE, and recovery finishes the
  transaction.
- A COMMIT, and an autocommit write to a Delta or Iceberg table, take the engine lock before the tables' locks, as
  autocommit writes already did, so the two no longer wait on each other. While a COMMIT waits for a table's lock,
  other statements of the engine wait too.
- A failed recovery listing stops a COMMIT, or an autocommit write to a lake table, before it writes its intent: the
  write returns the listing's error, where it went on.
- `SQLEngine.dispose(timeout)` holds one deadline across the sessions' calls in flight, the recovery thread and the
  running statements, and is TIMEOUT when any of them outlasts it, leaving the spill directory in place; a later
  `dispose` finishes the cleanup. A session opened while the engine is being disposed is refused or closed with it.
- A session's call waiting for an earlier call of the same session counts that wait against its own deadline: past it
  the call is TIMEOUT and never runs. An interrupt while waiting is CANCELLED.
- A DataFrame's `execute` and `stream` run under one deadline, counted from the call, and one start instant, read
  from `EngineOptions.clock`, for planning, opening and every pull of a stream: `current_timestamp` in a frame reads
  the engine's clock, a stream's later pulls share the deadline of the call, and a pull that outlasts it is TIMEOUT
  while the stream's thread finishes the step and closes the stream. A standalone frame spills under the default
  memory budget, as an engine's statements do.
- Under a strict memory budget a Top-N (`ORDER BY ... LIMIT`) whose kept rows do not fit is LIMIT, where it held them
  uncounted; it reserves rows, their sort keys and its sort's scratch before it holds them. A sort reserves each
  batch before it holds it, and writes a batch larger than the budget as a run of its own.
- A read with a limit of 0 reads one row to learn the columns, so its columns are those of a read of rows, in the
  same order, through a reader and through its scan alike. A limited read through the Arrow, Avro, Parquet, Delta or
  Iceberg reader gives the first rows in file order, as its scan does, and stops reading once it has them; the
  Arrow `byte[]` overload honours the limit, and a limited Parquet read shares the reader's read budget.

### Fixed

- Nested TRIM, SUBSTRING, POSITION, CAST and the other keyword functions parse in time linear in their nesting, where
  each level doubled the parse.
- A query stacking several windows (one for each distinct window specification) read its schema 2^depth times; a
  query of ten such windows did not finish in ten minutes, and now runs in seconds.
- A filter pushed below a projection, an alias, an aggregate or a window follows each column to the table it is bound
  to: a conjunct on `b.x` is no longer pushed into a scan of `a` that has its own `x`.
- A hash join of an integer key and a floating key compares them as DOUBLE, as `=` does: 2^53 + 1 matches 2^53.0.
- AVG of a DECIMAL divides its exact sum once, by the count and the scale together, so AVG of 100.1 is 100.1; over a
  window and a spilled partition too.
- INTERVAL text takes any number of hours (`'25:00:00'`, `'-100:30'`), where it took 0 to 23.
- A keyword run into a non-ASCII letter (`noté`, `isé`, `nullé`) is read as one name.
- A regular expression ignoring case folds by Unicode case folding, so `(?i)k` matches the Kelvin sign and `ſ` matches
  `s`.
- A CASE expression in GROUP BY, ROLLUP or CUBE matches the same CASE in the select list.
- A column named as the planner's own names (`__agg$0`, `__d$0`) no longer collides with them.
- A MERGE qualifier matches its table's name in any case.
- A Parquet filter on a leaf under a list or map no longer skips row groups that hold matching rows: a repeated
  leaf's statistics count elements, not rows, so neither they nor the page index prune.
- Parquet bounds checks on offsets and lengths read from a file cannot wrap: an offset index page or a text length
  near 2^63 is CORRUPT, where it passed the check or escaped as an internal error.
- An Avro schema of records that each name the next twice reads in linear time, where its minimum record size took
  time exponential in the depth.
- A recursive local listing of a tree of links to shared directories takes time linear in its directories, where 14
  levels of two links each took 37.6 s.
- A local stream read after a failed one reads from the offset asked for: a failed read left a stale position that a
  later read at that position trusted.
- `ParquetFile.read` of a selection of no rows gives each column the class a selection of rows gives it (an
  `IntegerColumn`, a `FixedColumn` for a UUID), where it gave `ListColumn`s; it decodes the group's first row to
  learn them.
- A statement whose planning runs past its deadline stops at the next query body it plans, where it could plan on
  for half a second or more, holding the engine from the statements after it.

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

