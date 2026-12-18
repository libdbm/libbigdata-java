package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.dataframe.internal.Batches;
import com.libdbm.bigdata.dataframe.internal.Context;
import com.libdbm.bigdata.dataframe.internal.Operation;
import com.libdbm.bigdata.dataframe.internal.Readers;
import com.libdbm.bigdata.dataframe.internal.Views;
import com.libdbm.bigdata.dataframe.internal.Writers;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Execution;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Materializer;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Runner;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalCount;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * A lazy, immutable chain of operations over an in-memory table or a file. The operations are lowered into one logical
 * plan and run by the SQL engine's planner and operators, so a frame and the equivalent query give the same rows,
 * names, types and failures.
 *
 * <p>The terminals return a {@link Result}: a failure while planning or running is an Err, never thrown, reported as
 * {@code SQLEngine.execute} reports it.
 */
public final class DataFrame {

    // The rows of each batch a frame with no operations streams.
    private static final int BATCH = 8192;
    // The rows show and print describe by default.
    private static final int SHOW = 20;

    static {
        // The engine registers a frame through its plan, which this class keeps to itself.
        Views.install((frame, caps) -> frame.view(caps));
    }

    private final Table table;
    private final List<Operation> operations;
    // The schema the plan produces, its fields still qualified by join side, or null when it cannot be derived.
    private final Schema schema;

    private DataFrame(final Table table, final List<Operation> operations, final Schema schema) {
        this.table = table;
        this.operations = List.copyOf(operations);
        this.schema = schema;
    }

    /**
     * A frame over {@code table}.
     *
     * @param table the table
     * @return the frame
     */
    public static DataFrame of(final Table table) {
        Objects.requireNonNull(table, "table");
        return new DataFrame(table, List.of(), table.schema());
    }

    /**
     * A frame over a table named {@code dataframe} built from row maps, its schema inferred from every row.
     *
     * @param rows one map per row, column name to value
     * @return the frame, or an Err as {@link Table#rows(String, List)} gives
     */
    public static Result<DataFrame, ErrorDetails> rows(final List<? extends Map<String, ?>> rows) {
        Objects.requireNonNull(rows, "rows");
        return Table.rows("dataframe", rows).map(DataFrame::of);
    }

    /**
     * A frame over a table named {@code dataframe} built from row maps under an explicit {@code schema}, strictly.
     *
     * @param rows   one map per row, column name to value
     * @param schema the fields every row must conform to
     * @return the frame, or an Err as {@link Table#rows(String, List, Schema)} gives
     */
    public static Result<DataFrame, ErrorDetails> rows(final List<? extends Map<String, ?>> rows,
            final Schema schema) {
        Objects.requireNonNull(rows, "rows");
        Objects.requireNonNull(schema, "schema");
        return Table.rows("dataframe", rows, schema).map(DataFrame::of);
    }

    /**
     * A lazy frame over the file at {@code location} in {@code storage}, in any format the installed formats read.
     * Nothing is read until a terminal runs; the plan is then rooted at a streaming scan of the file, so a filter, a
     * projection and a limit reach the scan and a read can stop early.
     *
     * @param storage  where the file is
     * @param location the file
     * @param schema   the file's schema, as its format reads it
     * @return the frame
     */
    public static DataFrame scan(final Storage storage, final Location location, final Schema schema) {
        Objects.requireNonNull(schema, "schema");
        return new DataFrame(Table.empty("scan", schema), List.of(Operation.Scan.of(storage, location, schema)),
                schema);
    }

    /**
     * The frame rooted at {@code scan}, whose schema is its source's.
     */
    private static DataFrame lazy(final Operation.Scan scan) {
        final var schema = scan.source().schema();
        return new DataFrame(Table.empty("scan", schema), List.of(scan), schema);
    }

    /**
     * The local file at {@code location}, as {@link #read(Storage, Location)} reads it from a {@link LocalStorage}.
     *
     * @param location the file or table root
     * @return the frame, or an Err
     */
    public static Result<DataFrame, ErrorDetails> read(final Location location) {
        return read(new LocalStorage(), location);
    }

    /**
     * A lazy frame over the file at {@code location} in {@code storage}, in the format the installed formats choose
     * for it ({@link Formats#open}), with each format's default options. The schema is read now, so a missing file or
     * an unsupported extension is an Err here, and the file is scanned when a terminal runs, a later filter,
     * projection and limit pushed into the scan. A materialized result is bounded by the library's caps, as
     * {@link ScanOptions#defaults} sets them, as well as by the terminal's. A source with no schema to read (an
     * empty file) is read now, under the same caps.
     *
     * @param storage  where the file is
     * @param location the file or table root
     * @return the frame, or an Err as {@link Formats#open} or the scan's schema read gives
     */
    public static Result<DataFrame, ErrorDetails> read(final Storage storage, final Location location) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        return Malformed.caught(() -> Readers.read(storage, location, DataFrame::lazy));
    }

    /**
     * The local file or table at {@code location}, as {@link #read(Storage, Location, Source, ScanOptions)} reads it
     * from a {@link LocalStorage} under {@link ScanOptions#defaults}.
     *
     * @param location the file, table root or dataset
     * @param options  the format's options, which choose the format
     * @return the frame, or an Err
     */
    public static Result<DataFrame, ErrorDetails> read(final Location location, final Source options) {
        return read(new LocalStorage(), location, options, ScanOptions.defaults());
    }

    /**
     * A frame over the file or table at {@code location}, read as the format {@code options} belong to reads it: the
     * options record is the format. The frame is lazy where the format's scan can stream it: what the format needs to
     * know the schema (a header, a footer, a log, a listing) is read now, so a missing or malformed source, or an
     * unknown column in {@code scan}'s projection, is an Err here, and the rows are read when a terminal runs, with
     * {@code scan}'s filter, projection and limit and every later filter, projection and limit pushed into the scan as
     * far as the format allows. A materialized result fails with {@code Kind.LIMIT} past {@code scan}'s
     * {@code maxRows} or {@code maxBytes} (null opts out), as well as past the terminal's caps, and so does the result
     * of every frame built on this one. What each format reads now, prunes and pins is in the javadoc of its options:
     * {@code CSVOptions}, {@code JSONOptions}, {@code ParquetOptions}, {@code AvroOptions}, {@code ArrowOptions},
     * {@code DeltaOptions}, {@code IcebergOptions} and {@code DatasetOptions}.
     *
     * @param storage  where the file or table is
     * @param location the file, table root or dataset
     * @param options  the format's options, which choose the format
     * @param scan     the rows to keep, the columns, the limit and the caps
     * @return the frame, or INVALID for options that fail their {@code check}, before the source is read, or an Err
     * of the reader's kind (MISSING, CORRUPT, LIMIT, INVALID, UNSUPPORTED, ...), or UNSUPPORTED for options of
     * no format this library reads
     */
    public static Result<DataFrame, ErrorDetails> read(final Storage storage, final Location location,
            final Source options, final ScanOptions scan) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(scan, "scan");
        return Malformed.caught(() -> Readers.read(storage, location, options, scan, DataFrame::lazy));
    }

    /**
     * The local file or table at {@code location} in batches, as
     * {@link #batches(Storage, Location, Source, int, ScanOptions)} reads it from a {@link LocalStorage} with every
     * row and column.
     *
     * @param location the file, table root or dataset
     * @param options  the format's options, which choose the format
     * @param size     the most rows in a batch
     * @return the frames; close the stream
     */
    public static Stream<Result<DataFrame, ErrorDetails>> batches(final Location location, final Source options,
            final int size) {
        return batches(new LocalStorage(), location, options, size, ScanOptions.defaults());
    }

    /**
     * The file or table at {@code location} as one frame per batch of up to {@code size} rows, read as the format
     * {@code options} belong to reads it, holding about one batch in memory. {@code scan}'s filter keeps or prunes as
     * the format allows (a format that prunes by statistics may give rows that do not match), its projection is the
     * columns read and its limit the first rows; its caps are not applied, since a stream is bounded by what its
     * consumer keeps. How each format reads in batches is in the javadoc of its options. Options that fail their
     * {@code check} and a size below 1 are an Err of kind INVALID, the stream's only element.
     *
     * @param storage  where the file or table is
     * @param location the file, table root or dataset
     * @param options  the format's options, which choose the format
     * @param size     the most rows in a batch
     * @param scan     the rows to keep, the columns and the limit
     * @return the frames, a failure ending the stream with an Err, or UNSUPPORTED as its only element for options of
     * no format this library reads; close the stream
     */
    public static Stream<Result<DataFrame, ErrorDetails>> batches(final Storage storage, final Location location,
            final Source options, final int size, final ScanOptions scan) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(scan, "scan");
        return Readers.batches(storage, location, options, size, scan).map(batch -> batch.map(DataFrame::of));
    }

    /**
     * A frame over the CSV {@code text}, read now under the library's caps: the text is in memory already, so it is
     * parsed whole, as {@code CSVReader.read(text, ScanOptions.defaults())} parses it. A filter, projection or limit
     * is a later operation on the frame.
     *
     * @param text    the CSV text
     * @param options how to read
     * @return the frame, or INVALID for options that fail {@link CSVOptions#check}, or an Err of the reader's kind
     * (CORRUPT, LIMIT, ...)
     */
    public static Result<DataFrame, ErrorDetails> csv(final String text, final CSVOptions options) {
        Objects.requireNonNull(text, "text");
        Objects.requireNonNull(options, "options");
        return Malformed.caught(() -> Readers.csv(text, options));
    }

    /**
     * A frame over the JSON or JSON Lines {@code text}, its layout read from the content, read now under the
     * library's caps, as {@code JSONReader.read(text, ScanOptions.defaults())} parses it; the schema is inferred from
     * every record. A filter, projection or limit is a later operation on the frame.
     *
     * @param text    the JSON or JSON Lines text
     * @param options how to read
     * @return the frame, or INVALID for options that fail {@link JSONOptions#check}, or an Err of the reader's kind
     * (CORRUPT, LIMIT, ...)
     */
    public static Result<DataFrame, ErrorDetails> json(final String text, final JSONOptions options) {
        Objects.requireNonNull(text, "text");
        Objects.requireNonNull(options, "options");
        return Malformed.caught(() -> Readers.json(text, options));
    }

    /**
     * Write {@code frames} to the local file or table at {@code location}, as
     * {@link #write(Storage, Location, Stream, Sink)} does to a {@link LocalStorage}.
     *
     * @param location the file or table root
     * @param frames   the frames, in order
     * @param options  the format's options, which choose the format
     * @param <T>      what the write gives: nothing for a file, the committed version for a table
     * @return what the write gives, or an Err
     */
    public static <T> Result<T, ErrorDetails> write(final Location location,
            final Stream<Result<DataFrame, ErrorDetails>> frames, final Sink<T> options) {
        return write(new LocalStorage(), location, frames, options);
    }

    /**
     * Write {@code frames} to one file or table at {@code location}, each executed with no cap in turn, as the format
     * {@code options} belong to writes them, without holding more than one frame's result. The first frame's result
     * fixes the schema. The stream is closed.
     *
     * @param storage  where to write
     * @param location the file or table root
     * @param frames   the frames, in order, such as {@link #batches(Storage, Location, Source, int, ScanOptions)} gives
     * @param options  the format's options, which choose the format
     * @param <T>      what the write gives: nothing for a file, the committed version for a table
     * @return what the write gives once it is published, or the failure (INVALID for options that fail their
     * {@code check} or for a table given no frame, an Err of {@code frames}, a frame's execution, or as the
     * writer gives), with nothing published; UNSUPPORTED for options of no format this library writes
     */
    public static <T> Result<T, ErrorDetails> write(final Storage storage, final Location location,
            final Stream<Result<DataFrame, ErrorDetails>> frames, final Sink<T> options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(frames, "frames");
        Objects.requireNonNull(options, "options");
        final var none = new ScanOptions(null, null, null, null, null);
        try (var tables = frames.map(frame -> frame.then(found -> found.execute(none, EngineOptions.defaults())))) {
            return Malformed.caught(() -> Writers.write(storage, location, tables, options));
        }
    }

    /**
     * {@code name}, or {@code name} with the first number suffix that makes it, a key {@code catalog} does not hold
     * yet, so two frames over different tables of one name each get a key of their own.
     */
    private static String free(final Catalog catalog, final String name) {
        var key = name;
        for (var i = 1; catalog.table(key).isPresent() || catalog.source(key).isPresent(); i++) {
            key = name + i;
        }
        return key;
    }

    /**
     * The schema, named as a result names it: a name more than one side of a join has is numbered from its second,
     * {@code name} and {@code name_1}.
     *
     * @return the schema, or empty when it cannot be derived ahead of execution (the terminal then reports why)
     */
    public Optional<Schema> schema() {
        if (schema == null) {
            return Optional.empty();
        }
        return Kernels.number(Table.empty("schema", schema)) instanceof Ok<Table, ErrorDetails>(var value)
                ? Optional.of(value.schema()) : Optional.empty();
    }

    /**
     * The columns {@code columns}, in that order. Every operation that takes column names takes them as
     * {@link #columns} reports them: {@code name} and {@code name_1} after a join where both sides have
     * {@code name}; a side-qualified {@code p.name} is no column.
     *
     * @param columns the names
     * @return the frame with the selection pending
     */
    public DataFrame select(final List<String> columns) {
        return add(new Operation.Select(columns));
    }

    /**
     * The rows for which {@code predicate} is true: a SQL expression as in a WHERE clause, such as
     * {@code "First Name" = 'Alice' AND (age > 30 OR dept IS NULL)}. Strings take single quotes, names that need
     * quoting take double quotes, and {@code ==} is accepted as {@code =}. A row for which it is NULL is dropped. A
     * malformed or non-boolean predicate, an aggregate or a subquery fails at the terminal. The schema is kept.
     *
     * @param predicate the predicate's text
     * @return the frame with the filter pending
     */
    public DataFrame filter(final String predicate) {
        return add(new Operation.Filter(predicate));
    }

    /**
     * At most the first {@code count} rows. A negative count is INVALID at the terminal.
     *
     * @param count the most rows to keep
     * @return the frame with the limit pending
     */
    public DataFrame limit(final long count) {
        return limit(count, 0);
    }

    /**
     * At most {@code count} rows after skipping the first {@code offset}. A negative count or offset is INVALID at
     * the terminal.
     *
     * @param count  the most rows to keep
     * @param offset the rows to skip first
     * @return the frame with the limit pending
     */
    public DataFrame limit(final long count, final long offset) {
        return add(new Operation.Limit(count, offset));
    }

    /**
     * The rows ordered by {@code column} ascending: {@code orderBy(column, true)}.
     *
     * @param column the column's name
     * @return the frame with the order pending
     */
    public DataFrame orderBy(final String column) {
        return orderBy(column, true);
    }

    /**
     * The rows ordered by {@code column}, a name as {@link #columns} reports it. NULLs sort last in both
     * directions, as in DuckDB.
     *
     * @param column    the column's name
     * @param ascending true for ascending order, false for descending
     * @return the frame with the order pending
     */
    public DataFrame orderBy(final String column, final boolean ascending) {
        return add(new Operation.Sort(column, ascending));
    }

    /**
     * The distinct rows over every column, as SQL's DISTINCT, each kept at its first occurrence and in that order.
     *
     * @return the frame with the deduplication pending
     */
    public DataFrame distinct() {
        return add(new Operation.Distinct());
    }

    /**
     * Exactly {@code round(n * fraction)} of the frame's n rows, chosen uniformly, from an unpredictable seed; as
     * {@link #sample(double, Long)} with no seed.
     *
     * @param fraction the fraction to keep, from 0 to 1
     * @return the frame with the sample pending
     */
    public DataFrame sample(final double fraction) {
        return sample(fraction, null);
    }

    /**
     * Exactly {@code round(n * fraction)} of the frame's n rows, chosen uniformly, in a random order. With a seed the
     * rows and their order are reproducible. The input is held
     * whole, under the memory budget and the byte cap on an intermediate. A fraction outside {@code [0, 1]} is INVALID
     * {@code sample fraction must be between 0 and 1, got 1.5} at the terminal.
     *
     * @param fraction the fraction to keep, from 0 to 1
     * @param seed     the seed, or null for an unpredictable one
     * @return the frame with the sample pending
     */
    public DataFrame sample(final double fraction, final Long seed) {
        return add(new Operation.Sample(fraction, seed));
    }

    /**
     * Every column but {@code columns}, the others keeping the names they report; a name the frame does not have is
     * INVALID {@code Unknown column: name} at the terminal, as it is to {@link #select}.
     *
     * @param columns the names to drop
     * @return the frame with the drop pending
     */
    public DataFrame drop(final List<String> columns) {
        return add(new Operation.Drop(columns));
    }

    /**
     * Every column, those named in {@code renames} under their new names, in place; a name the frame does not have is
     * INVALID {@code Unknown column: name} at the terminal, as it is to {@link #select}.
     *
     * @param renames each old name to its new name
     * @return the frame with the rename pending
     */
    public DataFrame rename(final Map<String, String> renames) {
        return add(new Operation.Rename(renames));
    }

    /**
     * Add the column {@code name} computed by {@code expression}, a SQL scalar expression with standard precedence
     * ({@code a + 10 * 2} is {@code a + 20}); a column already named {@code name} is replaced in place. A malformed
     * expression, an aggregate or a subquery fails at the terminal.
     *
     * @param name       the column's name
     * @param expression the expression's text
     * @return the frame with the column pending
     */
    public DataFrame withColumn(final String name, final String expression) {
        return add(new Operation.WithColumn(name, expression));
    }

    /**
     * Group by {@code columns}, names as {@link #columns} reports them. The grouping's only operation is
     * {@link Grouped#agg}, so a grouping that is never aggregated, or followed by another operation, does not compile.
     *
     * @param columns the key columns
     * @return the grouping
     */
    public Grouped groupBy(final List<String> columns) {
        return new Grouped(this, columns);
    }

    /**
     * Aggregate {@code aggregates} over every row as one group (one row, even for no input); {@link Grouped#agg}
     * aggregates by keys. Each aggregate is under its name. Two outputs of one name are INVALID
     * {@code Duplicate field name: x} at the terminal.
     *
     * @param aggregates the aggregates, in output order
     * @return the frame with the aggregation pending
     */
    public DataFrame agg(final List<Aggregate> aggregates) {
        return add(new Operation.Aggregate(aggregates, List.of()));
    }

    /**
     * The same as {@link #agg(List)}.
     *
     * @param aggregates the aggregates, in output order
     * @return the frame with the aggregation pending
     */
    public DataFrame agg(final Aggregate... aggregates) {
        return agg(List.of(aggregates));
    }

    /**
     * The inner join with {@code other} on {@code on}: {@code join(other, on, Join.INNER)}.
     *
     * @param other the frame to join
     * @param on    the key, as both frames report it
     * @return the frame with the join pending
     */
    public DataFrame join(final DataFrame other, final String on) {
        return join(other, on, Join.INNER);
    }

    /**
     * The join with {@code other}, as SQL {@code USING (on)}: the key is one coalesced column, and a non-key name both
     * sides have is numbered from its second, {@code name} and {@code name_1}, as SQL's {@code SELECT *} names it. As
     * in a query, the key comes first, then this frame's other columns, then the other frame's. A {@link Join#CROSS}
     * join ignores {@code on}.
     *
     * @param other the frame to join
     * @param on    the key, as both frames report it
     * @param type  how the rows pair
     * @return the frame with the join pending
     */
    public DataFrame join(final DataFrame other, final String on, final Join type) {
        Objects.requireNonNull(other, "other");
        final var left = name();
        final var right = other.name();
        final var sides = left.toLowerCase(Locale.ROOT).equals(right.toLowerCase(Locale.ROOT))
                ? new LogicalPlan.Join.Sides("left", "right") : new LogicalPlan.Join.Sides(left, right);
        return add(new Operation.Join(other, other.schema, on, type, sides));
    }

    /**
     * The rows of this frame then those of {@code other}, as SQL {@code UNION ALL}, matched by position: this
     * frame's names and, per position, the common type of the two. A different column count is SCHEMA {@code Set
     * operation branches have different column counts (2 vs 1)} at the terminal.
     *
     * @param other the frame whose rows follow
     * @return the frame with the union pending
     */
    public DataFrame union(final DataFrame other) {
        Objects.requireNonNull(other, "other");
        return add(new Operation.Union(other, other.schema));
    }

    /**
     * This frame with {@code operation} pending, and the schema it derives ahead of execution, or none when that
     * fails (the terminal then reports why). A builder never fails: an expression too deep for the caller's stack
     * leaves the schema underived, and the terminal plans it on its own large stack.
     */
    private DataFrame add(final Operation operation) {
        final var next = new ArrayList<>(operations);
        next.add(operation);
        return new DataFrame(table, next, derive(operation));
    }

    /**
     * The schema {@code operation} derives from this frame's, or null when there is none or it cannot be derived.
     */
    private Schema derive(final Operation operation) {
        if (schema == null) {
            return null;
        }
        try {
            return Malformed.caught(() -> operation.shape(schema)).or(null);
        } catch (final StackOverflowError overflow) {
            return null;
        }
    }

    /**
     * The column names, as {@link #schema} names them.
     *
     * @return the names, or empty when the schema cannot be derived
     */
    public Optional<List<String>> columns() {
        return schema().map(Schema::names);
    }

    /**
     * The type of each column, by name as {@link #schema} names it.
     *
     * @return the types in column order, or empty when the schema cannot be derived
     */
    public Optional<Map<String, DataType>> types() {
        return schema().map(found -> {
            final var types = new LinkedHashMap<String, DataType>();
            for (final var field : found.fields()) {
                types.put(field.name(), field.type());
            }
            return Collections.unmodifiableMap(types);
        });
    }

    /**
     * Run the operations and return the result under the library's caps ({@link Limits#ROWS} rows and
     * {@link Limits#BYTES} bytes) and the default engine options.
     *
     * @return the result, or an Err as {@link #execute(ScanOptions, EngineOptions)} gives
     */
    public Result<Table, ErrorDetails> execute() {
        return execute(ScanOptions.defaults(), EngineOptions.defaults());
    }

    /**
     * Run the operations as one physical plan and return the result as one table. The plan runs on the engine's
     * large-stack thread, with a spill session of its own unless {@code options} set a spill directory, removed when
     * it ends. Materialization stops with {@code Kind.LIMIT} once the result passes {@code caps}' row or byte cap,
     * each tightened by the caps of the readers the frame is built on; the byte cap also bounds an intermediate held
     * whole. A frame with no operations returns its table, under the same caps.
     *
     * @param caps    the result's caps: {@link ScanOptions#maxRows} and {@link ScanOptions#maxBytes}, null for none;
     *                the other options are ignored
     * @param options the settings of the operators
     * @return the result, a name shared by several columns written {@code qualifier.name}, or an Err
     */
    public Result<Table, ErrorDetails> execute(final ScanOptions caps, final EngineOptions options) {
        Objects.requireNonNull(caps, "caps");
        Objects.requireNonNull(options, "options");
        if (operations.isEmpty()) {
            // A no-op frame still honors the caps, so execute() bounds every result.
            return Limits.enforce(table.size(), table.memory(), caps.maxRows(), caps.maxBytes(), "DataFrame result")
                    .map(_ -> table);
        }
        // A reader's caps bound the result of every frame built on it.
        var rows = caps.maxRows();
        var bytes = caps.maxBytes();
        for (final var root : roots()) {
            rows = Limits.tighter(rows, root.maxRows());
            bytes = Limits.tighter(bytes, root.maxBytes());
        }
        final var context = new Context(rows, bytes, options);
        // One deadline, counted from this call, and one start instant, for planning and running alike.
        final var execution = Execution.of(options);
        return Runner.deep("dataframe", execution.deadline(), () -> execution.run(() -> Runner.session(options,
                () -> execution.plan(() -> plan(context)).then(plan -> Materializer.collect(plan, table.name(),
                        context.rows(), context.bytes(), "DataFrame result")))));
    }

    /**
     * Stream the result under the default engine options, as {@link #stream(EngineOptions)} does.
     *
     * @return the batches; close the stream when done
     */
    public Stream<Result<Table, ErrorDetails>> stream() {
        return stream(EngineOptions.defaults());
    }

    /**
     * Stream the result one table per batch, without joining the batches. A plan of streaming operators (a scan,
     * filter, projection, limit) holds one batch at a time; a blocking operator (a sort, join, aggregate or set
     * operation) buffers its input under the options' spill threshold and memory budget, and a sample holds its input
     * whole under the options' {@link EngineOptions#maxMaterializedBytes} (the library's default when unset). No cap
     * applies to the result, since a stream is asked for when no ceiling is wanted.
     *
     * <p>Nothing runs until the first element is read. Each batch arrives as an Ok table named as the source table,
     * a name shared by several columns written {@code qualifier.name}; an empty result arrives as one empty table of
     * the plan's schema. A failure arrives as one Err, reported as {@link #execute} reports it, and ends the stream.
     * The stream has one thread, with the large stack {@link #execute} runs on, and a spill session of its own unless
     * {@code options} set a spill directory: the operators are closed and the session removed on the last batch, an
     * Err or {@link Stream#close}, and a stream dropped without either ends its thread once it is garbage collected.
     * Close the stream (try-with-resources) when it is not read to the end. A frame with no operations is its table in
     * batches of 8,192 rows, or the table itself when it is empty.
     *
     * @param options the settings of the operators
     * @return the batches
     */
    public Stream<Result<Table, ErrorDetails>> stream(final EngineOptions options) {
        Objects.requireNonNull(options, "options");
        if (operations.isEmpty()) {
            // Sliced, so a consumer holds one batch at a time even of a no-op frame.
            if (table.isEmpty()) {
                return Stream.of(Result.ok(table));
            }
            return IntStream.iterate(0, start -> start < table.size(), start -> start + BATCH)
                    .mapToObj(start -> Result.ok(table.slice(start, Math.min(start + BATCH, table.size()))));
        }
        final var batches = new Batches(table.name(), options, () -> plan(new Context(null, null, options)));
        return StreamSupport.stream(batches, false).onClose(batches::close);
    }

    /**
     * Run the operations and return the result as row maps, under the library's caps.
     *
     * @return one map per row, column name to value, or an Err as {@link #execute()} gives
     */
    public Result<List<Map<String, Object>>, ErrorDetails> rows() {
        return execute().map(Table::rows);
    }

    /**
     * Run the operations and return the result as CSV text under the library's caps, as the CSV writer writes it with
     * its default options. Other options are the CSV writer's own: run the frame and give its table to
     * {@code new CSVWriter(options).text(table)}.
     *
     * @return the CSV text, or an Err as {@link #execute()} gives
     */
    public Result<String, ErrorDetails> csv() {
        return execute().then(Writers::csv);
    }

    /**
     * Run the operations and return the result as a compact JSON array of row objects, under the library's caps,
     * written by the JSON writer so every value is standard JSON (RFC 8259). A date, timestamp, time of day or binary
     * value is the string {@code CAST(... AS VARCHAR)} gives ({@code 2024-01-02}, {@code 2024-01-02 03:04:05.678},
     * {@code \x01}), a decimal an exact number at its scale, NaN and the infinities null, and a map an object with
     * string keys.
     *
     * @return the JSON text, or an Err as {@link #execute()} gives, or INVALID for a value JSON cannot hold
     */
    public Result<String, ErrorDetails> json() {
        return execute().then(Writers::json);
    }

    /**
     * The first 5 rows, as {@link #head(int)} gives them.
     *
     * @return the rows, or an Err
     */
    public Result<Table, ErrorDetails> head() {
        return head(5);
    }

    /**
     * The first {@code count} rows, limiting before running the operations, under the library's caps.
     *
     * @param count the most rows to return
     * @return the rows, or an Err as {@link #execute()} gives
     */
    public Result<Table, ErrorDetails> head(final int count) {
        return limit(count).execute();
    }

    /**
     * The last 5 rows, as {@link #tail(int)} gives them.
     *
     * @return the rows, or an Err
     */
    public Result<Table, ErrorDetails> tail() {
        return tail(5);
    }

    /**
     * The last {@code count} rows of the result, run under the library's caps.
     *
     * @param count the most rows to return
     * @return the rows, or INVALID {@code TAIL must be non-negative, got -3} for a negative count, before anything
     * runs, or an Err as {@link #execute()} gives
     */
    public Result<Table, ErrorDetails> tail(final int count) {
        if (count < 0) {
            return Result.fail(Kind.INVALID, "TAIL must be non-negative, got " + count);
        }
        return execute().map(table -> table.tail(count));
    }

    /**
     * The number of rows in the result. A frame the SQL engine answers {@code COUNT(*)} over from metadata (a file read
     * with no filter or limit of its own, under projections of bare columns) is counted the same way, by the engine's
     * plan rule and {@code PhysicalCount}, reading no column data; any other frame, or one whose metadata cannot say,
     * is counted by streaming it ({@link #stream()}), so no batch is kept and no result cap applies: counting a lazy
     * file, or a filter of one, does not materialize it.
     *
     * @return the count, or an Err as {@link #stream()} gives, or the failure to read the metadata
     */
    public Result<Long, ErrorDetails> count() {
        final var counted = Runner.deep("dataframe", this::counted);
        if (!(counted instanceof Ok<OptionalLong, ErrorDetails>(var found))) {
            return counted.cast();
        }
        if (found.isPresent()) {
            return Result.ok(found.getAsLong());
        }
        try (var batches = stream()) {
            var rows = 0L;
            for (final var batch : (Iterable<Result<Table, ErrorDetails>>) batches::iterator) {
                if (!(batch instanceof Ok<Table, ErrorDetails>(var value))) {
                    return batch.cast();
                }
                rows += value.size();
            }
            return Result.ok(rows);
        }
    }

    /**
     * The rows of a file frame from its source's metadata: the frame under one {@code COUNT(*)}, planned by
     * {@link QueryPlanner#lower}, and counted by the {@link PhysicalCount} the plan rule makes of it. Empty for a frame
     * of a table, one the rule does not take, one that does not plan (streaming reports why) and a source whose
     * metadata cannot say.
     */
    private Result<OptionalLong, ErrorDetails> counted() {
        if (operations.isEmpty() || !(operations.getFirst() instanceof Operation.Scan)) {
            return Result.ok(OptionalLong.empty());
        }
        final var catalog = new Catalog();
        final var star = new LogicalExpression.Aggregate(new LogicalExpression.Aggregate.Function("COUNT",
                DataType.INT64), null, false, null);
        final var planned = logical(catalog).then(plan -> new QueryPlanner(catalog, EngineOptions.defaults())
                .lower(new LogicalPlan.Aggregate(plan, List.of(), List.of(star), List.of("count"))));
        return planned instanceof Ok<PhysicalPlan, ErrorDetails>(PhysicalCount count) ? count.count()
                : Result.ok(OptionalLong.empty());
    }

    /**
     * Append the description of the first 20 rows to {@code output}, as {@link #show(int, Appendable)} does.
     *
     * @param output where the description goes
     * @return Ok, or an Err
     */
    public Result<Void, ErrorDetails> show(final Appendable output) {
        return show(SHOW, output);
    }

    /**
     * Append the description of the first {@code rows} rows ({@link Table#describe}) to {@code output}, then
     * {@code ... more rows} when the frame has more. The frame is limited to one row past {@code rows} before it runs,
     * so the source is not materialized whole and the count past them is not known. Throws {@link NullPointerException}
     * for a null {@code output}.
     *
     * @param rows   the most rows to describe
     * @param output where the description goes
     * @return Ok, an Err as {@link #execute()} gives, or an Err of kind IO when appending fails
     */
    public Result<Void, ErrorDetails> show(final int rows, final Appendable output) {
        Objects.requireNonNull(output, "output");
        // One row past the limit tells whether more follow, which describe alone cannot. The count past them is
        // not known, so none is given.
        return limit(rows + 1L).execute().then(table -> {
            try {
                final var more = table.size() > rows;
                output.append((more ? table.slice(0, rows) : table).describe(rows));
                if (more) {
                    output.append("  ... more rows\n");
                }
                return Result.ok(null);
            } catch (final IOException error) {
                return Result.fail(Kind.IO, "Failed to write the description: " + error, error);
            }
        });
    }

    /**
     * The description of the first 20 rows, as {@link #print(int)} gives it.
     *
     * @return the description, or an Err
     */
    public Result<String, ErrorDetails> print() {
        return print(SHOW);
    }

    /**
     * The description {@link #show(int, Appendable)} appends, as text.
     *
     * @param rows the most rows to describe
     * @return the description, or an Err as {@link #show(int, Appendable)} gives
     */
    public Result<String, ErrorDetails> print(final int rows) {
        final var out = new StringBuilder();
        return show(rows, out).map(_ -> out.toString());
    }

    /**
     * Run the operations under the library's caps and return a frame over the result, with no operations pending.
     *
     * @return the frame, or an Err as {@link #execute()} gives
     */
    public Result<DataFrame, ErrorDetails> cache() {
        return execute().map(DataFrame::of);
    }

    /**
     * Register the frame in {@code engine} as {@code name} under the library's caps, as
     * {@link SQLEngine#register(String, DataFrame)} does.
     *
     * @param engine the engine
     * @param name   the name queries read the frame by
     * @return Ok, or an Err as the engine gives
     */
    public Result<Void, ErrorDetails> register(final SQLEngine engine, final String name) {
        return register(engine, name, ScanOptions.defaults());
    }

    /**
     * Register the frame in {@code engine} as {@code name}, as {@link SQLEngine#register(String, DataFrame,
     * ScanOptions)} does.
     *
     * @param engine the engine
     * @param name   the name queries read the frame by
     * @param caps   the caps on a result read from the frame
     * @return Ok, or an Err as the engine gives
     */
    public Result<Void, ErrorDetails> register(final SQLEngine engine, final String name, final ScanOptions caps) {
        Objects.requireNonNull(engine, "engine");
        return engine.register(name, this, caps);
    }

    /**
     * Run {@code query} over this frame as the table {@code df}, as {@link #sql(String, String)} does.
     *
     * @param query the statement
     * @return the result, or an Err as {@link #sql(String, String)} gives
     */
    public Result<DataFrame, ErrorDetails> sql(final String query) {
        return sql(query, "df");
    }

    /**
     * Run {@code query} over this frame as the table {@code table}, in an engine of its own (the default options),
     * closed before this returns. The frame is registered as {@link SQLEngine#register(String, DataFrame)} registers
     * it, so the query plans the frame's operations with its own, and the result is materialized as
     * {@link SQLEngine#sql(String)} materializes it.
     *
     * @param query the statement
     * @param table the name the query reads the frame by
     * @return a frame over the result, or an Err as registering or {@link SQLEngine#sql(String)} gives
     */
    public Result<DataFrame, ErrorDetails> sql(final String query, final String table) {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(table, "table");
        return SQLEngine.open(EngineOptions.defaults()).then(engine -> {
            // The result is whole before the engine is closed, so closing here is safe.
            try (engine) {
                return engine.register(table, this).then(_ -> engine.sql(query));
            }
        });
    }

    /**
     * Write the result to the local file or table at {@code location}, as
     * {@link #write(Storage, Location, Sink, ScanOptions)} does to a {@link LocalStorage} under
     * {@link ScanOptions#defaults}.
     *
     * @param location the file or table root
     * @param options  the format's options, which choose the format
     * @param <T>      what the write gives: nothing for a file, the committed version for a table
     * @return what the write gives, or an Err
     */
    public <T> Result<T, ErrorDetails> write(final Location location, final Sink<T> options) {
        return write(new LocalStorage(), location, options, ScanOptions.defaults());
    }

    /**
     * Write the result to the file or table at {@code location}, as
     * {@link #write(Storage, Location, Sink, ScanOptions)} does under {@link ScanOptions#defaults}.
     *
     * @param storage  where to write
     * @param location the file or table root
     * @param options  the format's options, which choose the format
     * @param <T>      what the write gives: nothing for a file, the committed version for a table
     * @return what the write gives, or an Err
     */
    public <T> Result<T, ErrorDetails> write(final Storage storage, final Location location, final Sink<T> options) {
        return write(storage, location, options, ScanOptions.defaults());
    }

    /**
     * Write the result to the file or table at {@code location} as the format {@code options} belong to writes it: the
     * options record is the format, and a file is published, or a table's commit made, only once it is complete. The
     * options are checked first, before the frame runs. The result is streamed batch by batch ({@link #stream()}), so
     * no result cap applies and one batch is held at a time, but where the format holds the whole result (an Arrow
     * file), which is executed under {@code caps}. A Delta or Iceberg table's schema is the first batch's. What each
     * format writes is in the javadoc of its options: {@code CSVOptions}, {@code JSONOptions}, {@code ParquetOptions},
     * {@code AvroOptions}, {@code ArrowOptions}, {@code DeltaOptions} and {@code IcebergOptions}.
     *
     * @param storage  where to write
     * @param location the file or table root
     * @param options  the format's options, which choose the format
     * @param caps     the result's caps where the format holds it whole
     * @param <T>      what the write gives: nothing for a file, the committed version for a table
     * @return what the write gives, or INVALID for options that fail their {@code check}, or an Err as
     * {@link #stream()} or {@link #execute(ScanOptions, EngineOptions)} gives, or as the writer does, with
     * nothing published; UNSUPPORTED for options of no format this library writes
     */
    public <T> Result<T, ErrorDetails> write(final Storage storage, final Location location, final Sink<T> options,
            final ScanOptions caps) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(caps, "caps");
        return Malformed.caught(() -> Writers.write(this, storage, location, options, caps));
    }

    /**
     * Apply {@code transformer} to the source table. Throws {@link IllegalStateException} when operations are pending,
     * since they cannot be applied without executing.
     *
     * @param transformer the transformation
     * @return a frame over the transformed table
     */
    public DataFrame transform(final UnaryOperator<Table> transformer) {
        Objects.requireNonNull(transformer, "transformer");
        if (!operations.isEmpty()) {
            throw new IllegalStateException(
                    "transform() cannot apply pending operations; call execute() first");
        }
        return of(transformer.apply(table));
    }

    /**
     * The frame as a catalog entry read as a view, under the tighter of {@code caps} and its readers' caps, for
     * {@link Views}.
     */
    private Catalog.Frame view(final ScanOptions caps) {
        var rows = caps.maxRows();
        var bytes = caps.maxBytes();
        for (final var root : roots()) {
            rows = Limits.tighter(rows, root.maxRows());
            bytes = Limits.tighter(bytes, root.maxBytes());
        }
        return new Catalog.Frame(this::view, rows, bytes);
    }

    /**
     * The frame as a query reads it once registered: {@link #logical} in {@code catalog}, with its columns named as
     * {@link #columns} names them ({@code name} and {@code name_1} after a join), through a projection when the
     * plan's names differ.
     */
    private Result<LogicalPlan, ErrorDetails> view(final Catalog catalog) {
        return logical(catalog).then(plan -> {
            final var fields = plan.schema().fields();
            return Kernels.number(Table.empty("view", plan.schema())).map(named -> {
                final var names = named.schema().names();
                if (IntStream.range(0, fields.size()).allMatch(i -> names.get(i).equals(fields.get(i).name()))) {
                    return plan;
                }
                final var columns = fields.stream().<LogicalExpression>map(field -> new LogicalExpression.Column(
                        field.name(), field.qualifier(), field.type(), field.nullable())).toList();
                return new LogicalPlan.Projection(plan, columns, names);
            });
        });
    }

    /**
     * The file roots of this frame and of every frame it joins or unions.
     */
    private List<Operation.Scan> roots() {
        final var roots = new ArrayList<Operation.Scan>();
        for (final var operation : operations) {
            switch (operation) {
                case Operation.Scan scan -> roots.add(scan);
                case Operation.Join join -> roots.addAll(join.other().roots());
                case Operation.Union union -> roots.addAll(union.other().roots());
                default -> {
                }
            }
        }
        return roots;
    }

    /**
     * The physical plan {@link #execute} runs, under no caps and the default options, for tests that inspect its
     * operators.
     *
     * @return the plan, or an Err as {@link #execute} gives
     */
    Result<PhysicalPlan, ErrorDetails> plan() {
        return plan(new Context(null, null, EngineOptions.defaults()));
    }

    /**
     * The operations as one physical plan: {@link #logical} in a catalog of its own, then
     * {@link QueryPlanner#lower}, so the optimizer pushes a filter and a projection into a file scan.
     */
    private Result<PhysicalPlan, ErrorDetails> plan(final Context context) {
        final var catalog = new Catalog();
        return logical(catalog).then(new QueryPlanner(catalog, context.capped())::lower);
    }

    /**
     * The operations as a logical plan over a scan of the frame's source, registered in {@code catalog} under a key of
     * its own (the in-memory table, or a file root as a lazy source). A join or union lowers the other frame into the
     * same catalog and combines the two plans. An Err is the first operation's that cannot be lowered.
     */
    private Result<LogicalPlan, ErrorDetails> logical(final Catalog catalog) {
        final var key = free(catalog, name());
        final LogicalPlan root;
        final List<Operation> rest;
        if (!operations.isEmpty() && operations.getFirst() instanceof Operation.Scan scan) {
            catalog.register(key, scan.source());
            root = new LogicalPlan.Scan(key, null, scan.source().schema());
            rest = operations.subList(1, operations.size());
        } else {
            catalog.register(key, table);
            root = new LogicalPlan.Scan(key, null, table.schema());
            rest = operations;
        }
        Result<LogicalPlan, ErrorDetails> plan = Result.ok(root);
        for (final var operation : rest) {
            plan = switch (operation) {
                case Operation.Join join -> plan.then(input -> join.other().logical(catalog)
                        .then(branch -> join.combine(input, branch)));
                case Operation.Union union -> plan.then(input -> union.other().logical(catalog)
                        .then(branch -> union.combine(input, branch)));
                default -> plan.then(operation::lower);
            };
        }
        return plan;
    }

    /**
     * The name this frame's columns are qualified by on a join side: a file root's stem, or {@code dataset} when
     * that is empty or a glob pattern; otherwise its table's name.
     */
    private String name() {
        if (!operations.isEmpty() && operations.getFirst() instanceof Operation.Scan scan) {
            final var stem = Location.parse(scan.source().path()) instanceof Ok<Location, ErrorDetails>(var location)
                    ? location.stem() : "";
            return stem.isEmpty() || stem.matches(".*[*?\\[].*") ? "dataset" : stem;
        }
        return table.name();
    }

    /**
     * How a {@link #join} pairs the rows of two frames.
     */
    public enum Join {
        /**
         * The pairs whose keys match.
         */
        INNER,
        /**
         * Every left row, with NULLs where no right row matches.
         */
        LEFT,
        /**
         * Every right row, with NULLs where no left row matches, its key in the key column.
         */
        RIGHT,
        /**
         * Every row of both sides, with NULLs where the other side has no match.
         */
        FULL,
        /**
         * Every pair of rows; the key is ignored.
         */
        CROSS
    }

    /**
     * One aggregate of {@link #agg}: {@code function} over {@code column}, under {@code name}. A record per aggregate
     * lets one column be aggregated twice, under two names.
     *
     * @param column   the input column, as {@link #columns} reports it
     * @param function the name of an aggregate of the SQL engine that takes one argument, in any case
     *                 ({@code median}, {@code STDDEV}; {@code mean} is {@code AVG}); an unknown one, or one that takes
     *                 two arguments ({@code quantile}, {@code arg_max}), makes every terminal fail INVALID
     * @param name     the output column's name; null gives the input column's name ({@code SUM} of
     *                 {@code salary} is {@code salary})
     */
    public record Aggregate(String column, String function, String name) {

        /**
         * Checks the column and function, and names the output after the column when no name is given.
         *
         * @param column   the input column
         * @param function the function's name
         * @param name     the output name, or null for the column's
         */
        public Aggregate {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(function, "function");
            name = name == null ? column : name;
        }

        /**
         * The aggregate named {@code function} over {@code column}, under the column's name.
         *
         * @param column   the input column
         * @param function the function's name
         * @return the aggregate
         */
        public static Aggregate of(final String column, final String function) {
            return new Aggregate(column, function, null);
        }
    }

    /**
     * A frame grouped by {@code keys}, waiting for its aggregates: what {@link #groupBy} gives. Its only operation is
     * {@link #agg}, so an aggregation by keys is complete when it compiles.
     *
     * @param frame the frame grouped
     * @param keys  the key columns, as the frame's {@link #columns} reports them
     */
    public record Grouped(DataFrame frame, List<String> keys) {

        /**
         * Copies the keys.
         *
         * @param frame the frame grouped
         * @param keys  the key columns
         */
        public Grouped {
            Objects.requireNonNull(frame, "frame");
            keys = List.copyOf(keys);
        }

        /**
         * Aggregate {@code aggregates} by the keys. The result is the keys, each under the name given ({@code name_1}
         * stays {@code name_1}), then each aggregate under its name. Two outputs of one name are INVALID
         * {@code Duplicate field name: x} at the terminal.
         *
         * @param aggregates the aggregates, in output order
         * @return the frame with the aggregation pending
         */
        public DataFrame agg(final List<Aggregate> aggregates) {
            return frame.add(new Operation.Aggregate(aggregates, keys));
        }

        /**
         * The same as {@link #agg(List)}.
         *
         * @param aggregates the aggregates, in output order
         * @return the frame with the aggregation pending
         */
        public DataFrame agg(final Aggregate... aggregates) {
            return agg(List.of(aggregates));
        }
    }
}
