package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowScan;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroScan;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.dataset.DatasetScan;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaScan;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergScan;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONScan;
import com.libdbm.bigdata.format.json.internal.Selection;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetScan;
import com.libdbm.bigdata.scan.*;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * The file readers of the DataFrame API: CSV, JSON, Parquet, Avro, Arrow, Delta, Iceberg and datasets. A read is lazy
 * where the format's scan can stream it: the schema is read when called, so a missing file or an unknown column is an
 * Err then, and the frame is rooted at a {@link Operation.Scan} opened afresh at each terminal, carrying the reader's
 * caps. Otherwise the file is read when called.
 */
public final class Readers {

    private Readers() {
    }

    /**
     * The file at {@code location} through the installed formats, lazily, with the library's caps on its root; a
     * source with no schema to read (an empty file) is read when called, under the same caps.
     *
     * @param storage  where the file is
     * @param location the file or table root
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the failure to open the scan or read its schema
     */
    public static Result<DataFrame, ErrorDetails> read(final Storage storage, final Location location,
                                                       final Function<Operation.Scan, DataFrame> lazy) {
        final Supplier<Result<Scan, ErrorDetails>> open = () -> Formats.installed().open(storage, location,
                Context.empty());
        final var scan = open.get();
        if (!(scan instanceof Ok<Scan, ErrorDetails>(var opened))) {
            return scan.cast();
        }
        final var caps = ScanOptions.defaults();
        return probe(location, opened, open, () -> opened.read(caps).map(DataFrame::of), caps, lazy);
    }

    /**
     * The file or table at {@code location}, read as the format {@code options} belong to reads it: the options
     * record is the format. The reads of each format are {@link #csv}, {@link #json}, {@link #parquet}, {@link #avro},
     * {@link #arrow}, {@link #delta}, {@link #iceberg} and {@link #dataset}.
     *
     * @param storage  where the file or table is
     * @param location the file, table root or dataset
     * @param options  the format's options
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, the reader's failure, or UNSUPPORTED for options of no format this library reads
     */
    public static Result<DataFrame, ErrorDetails> read(final Storage storage, final Location location,
                                                       final Source options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        return switch (options) {
            case CSVOptions csv -> csv(storage, location, csv, null, scan, lazy);
            case JSONOptions json -> json(storage, location, json, scan, lazy);
            case ParquetOptions parquet -> parquet(storage, location, parquet, scan, lazy);
            case AvroOptions avro -> avro(storage, location, avro, scan, lazy);
            case ArrowOptions arrow -> arrow(storage, location, arrow, scan, lazy);
            case DeltaOptions delta -> delta(storage, location, delta, scan, lazy);
            case IcebergOptions iceberg -> iceberg(storage, location, iceberg, scan, lazy);
            case DatasetOptions dataset -> dataset(storage, location, dataset, scan, lazy);
            default -> Result.fail(Kind.UNSUPPORTED, unknown(options));
        };
    }

    /**
     * The file or table at {@code location} in batches of at most {@code size} rows, read as the format
     * {@code options} belong to reads it; the caps of {@code scan} are not applied. The batches of each format are
     * the {@code batches} overloads of this class, a CSV file's {@link CSVReader#batches}.
     *
     * @param storage  where the file or table is
     * @param location the file, table root or dataset
     * @param options  the format's options
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches, a failure ending the stream with an Err; UNSUPPORTED, the only element, for options of no
     * format this library reads
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final Source options, final int size, final ScanOptions scan) {
        return switch (options) {
            case CSVOptions csv -> sized(size, () -> new CSVReader(csv).batches(storage, location, size,
                    new ScanOptions(null, null, scan.projection(), scan.filter(), scan.limit())));
            case JSONOptions json -> sized(size, () -> batches(storage, location, json, size, scan));
            case ParquetOptions parquet -> batches(storage, location, parquet, size, scan);
            case AvroOptions avro -> batches(storage, location, avro, size, scan);
            case ArrowOptions arrow -> batches(storage, location, arrow, size, scan);
            case DeltaOptions delta -> batches(storage, location, delta, size, scan);
            case IcebergOptions iceberg -> batches(storage, location, iceberg, size, scan);
            case DatasetOptions dataset -> batches(storage, location, dataset, size, scan);
            default -> Stream.of(Result.fail(Kind.UNSUPPORTED, unknown(options)));
        };
    }

    /**
     * The batches {@code batches} gives for a size of at least 1, else INVALID as the stream's only element.
     */
    private static Stream<Result<Table, ErrorDetails>> sized(final int size,
                                                             final Supplier<Stream<Result<Table, ErrorDetails>>> batches) {
        final var checked = check(size);
        return checked.ok() ? batches.get() : Stream.of(checked.cast());
    }

    /**
     * The message for options of no format this library reads.
     */
    private static String unknown(final Source options) {
        return "No format of this library reads with " + options.getClass().getName();
    }

    /**
     * A frame over the CSV {@code text}, read now under the library's caps ({@link ScanOptions#defaults}), as
     * {@link CSVReader#read(String, ScanOptions)} reads it.
     *
     * @param text    the CSV text
     * @param options how to read
     * @return the frame, or the reader's failure (INVALID for options that fail {@link CSVOptions#check})
     */
    public static Result<DataFrame, ErrorDetails> csv(final String text, final CSVOptions options) {
        return new CSVReader(options).read(text, ScanOptions.defaults()).map(DataFrame::of);
    }

    /**
     * A frame over the JSON or JSON Lines {@code text}, its layout read from the content, read now under the library's
     * caps ({@link ScanOptions#defaults}), as {@link JSONReader#read(String, ScanOptions)} reads it.
     *
     * @param text    the JSON or JSON Lines text
     * @param options how to read
     * @return the frame, or the reader's failure (INVALID for options that fail {@link JSONOptions#check})
     */
    public static Result<DataFrame, ErrorDetails> json(final String text, final JSONOptions options) {
        return new JSONReader(options).read(text, ScanOptions.defaults()).map(DataFrame::of);
    }

    /**
     * The CSV file at {@code location}. Options that fail {@link CSVOptions#check} and a size below 1 are INVALID,
     * before the file is opened. A custom line terminator or a {@code maxFileBytes} ceiling reads the file when called,
     * as does a file with no header and no rows; otherwise the frame is lazy, its scan keeping the rows {@code scan}'s
     * filter matches, its projection and its limit, {@code size} rows at a time. Read when called, the file is read by
     * {@link CSVReader#read(Storage, Location, ScanOptions)} under the caps, with the selection, so a file past
     * {@code maxFileBytes} is LIMIT whatever the selection.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param size     the scan's batch size, or null for the caller's
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or INVALID for bad options or size, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> csv(final Storage storage, final Location location,
                                                      final CSVOptions options, final Integer size, final ScanOptions scan,
                                                      final Function<Operation.Scan, DataFrame> lazy) {
        final var checked = size == null ? Result.<Void, ErrorDetails>ok(null) : check(size);
        if (!checked.ok()) {
            return checked.cast();
        }
        final var reader = new CSVReader(options);
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> reader.read(storage, location, scan)
                .map(DataFrame::of);
        if (!options.terminator().equals("\n") || options.maxFileBytes() != null) {
            return eager.get();
        }
        final Supplier<Scan> open = () -> CSVScan.builder(storage, location).options(options).filter(scan.filter())
                .columns(scan.projection()).limit(scan.limit()).size(size).build();
        return probe(location, open.get(), () -> Result.ok(open.get()), eager, scan, lazy);
    }

    /**
     * The JSON file at {@code location}, read as JSON Lines when {@code options} are JSON Lines; a {@code .jsonl} or
     * {@code .ndjson} location is JSON Lines either way. The frame keeps exactly the rows {@code scan}'s filter
     * matches ({@code RowFilter.matches}), its projection's columns in that order, and its first {@code limit} rows
     * after the filter, as {@link #csv} does. Read when called: {@link JSONOptions#expand}, which the scan cannot do,
     * no caps at all, which infers the schema from every record, and an empty file; otherwise the frame is lazy, its
     * schema from a leading sample.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param scan     the rows to keep, the columns, the limit and the caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or INVALID for an unknown column in the selection, or the reader's failure (INVALID, before
     * the file is read, for options that fail {@link JSONOptions#check})
     */
    public static Result<DataFrame, ErrorDetails> json(final Storage storage, final Location location,
                                                       final JSONOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final var caps = new ScanOptions(scan.maxRows(), scan.maxBytes(), null, null, null);
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> new JSONReader(options)
                .read(storage, location, caps).then(table -> Selection.select(table, scan)).map(DataFrame::of);
        if (options.expand() || caps.maxRows() == null && caps.maxBytes() == null) {
            return eager.get();
        }
        final Supplier<Scan> open = () -> new Selected(storage, location, options, scan);
        return probe(location, open.get(), () -> Result.ok(open.get()), eager, caps, lazy);
    }

    /**
     * The batches of the JSON file at {@code location}, keeping {@code scan}'s selection as {@link #json} does; its
     * caps are not applied. With a filter or projection, the leading sample is read first so an unknown column is
     * INVALID, as the only element of the stream.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param size     the most rows in a batch, at least 1
     * @param scan     the rows to keep, the columns and the limit
     * @return the batches; a failure ends the stream with an Err
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final JSONOptions options, final int size, final ScanOptions scan) {
        final var selected = new Selected(storage, location, options, scan);
        if (scan.filter() != null || scan.projection() != null) {
            final var schema = selected.schema();
            if (!(schema instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
                return Stream.of(schema.cast());
            }
            if (found.isEmpty()) {
                return Stream.empty();
            }
        }
        return selected.batches(size, null, null);
    }

    /**
     * The Parquet file at {@code location}: a frame over a {@link ParquetScan} pruning row groups by {@code scan}'s
     * filter and reading its projection, its first {@code limit} rows when it has one. The footer is read now, so a
     * missing or malformed file, options that fail {@link ParquetOptions#check} and an unknown column are an Err here.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> parquet(final Storage storage, final Location location,
                                                          final ParquetOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final Supplier<Scan> open = () -> ParquetScan.builder(storage, location).options(options)
                .filter(scan.filter()).columns(scan.projection()).build();
        // A Parquet footer always has a schema, so the eager read is never taken; probe asks for one.
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> new ParquetReader(options)
                .read(storage, location, scan).map(DataFrame::of);
        final var frame = probe(location, open.get(), () -> Result.ok(open.get()), eager, scan, lazy);
        return scan.limit() == null ? frame : frame.map(found -> found.limit(scan.limit()));
    }

    /**
     * The Parquet file at {@code location} in batches of at most {@code size} rows, pruning row groups by
     * {@code scan}'s filter, reading its projection and stopping after its first {@code limit} rows; its caps are not
     * applied.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches; a failure ends the stream with an Err
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final ParquetOptions options, final int size, final ScanOptions scan) {
        final var batches = new ParquetReader(options).batches(storage, location, size,
                new ScanOptions(null, null, scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The Avro file at {@code location}, as {@link #parquet} reads a Parquet file: a frame over an
     * {@link AvroScan} reading {@code scan}'s projection, its first {@code limit} rows when it has one. Avro has no
     * statistics, so the filter prunes nothing, but a filtered column the file lacks is INVALID when the frame runs.
     * The header is read now, so a missing or malformed file, options that fail {@link AvroOptions#check} and an
     * unknown projected column are an Err here.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> avro(final Storage storage, final Location location,
                                                       final AvroOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final Supplier<Scan> open = () -> AvroScan.builder(storage, location).options(options)
                .filter(scan.filter()).columns(scan.projection()).build();
        // An Avro header always has a schema, so the eager read is never taken; probe asks for one.
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> new AvroReader(options)
                .read(storage, location, scan).map(DataFrame::of);
        final var frame = probe(location, open.get(), () -> Result.ok(open.get()), eager, scan, lazy);
        return scan.limit() == null ? frame : frame.map(found -> found.limit(scan.limit()));
    }

    /**
     * The Avro file at {@code location} in batches of at most {@code size} records, reading {@code scan}'s
     * projection and stopping after its first {@code limit} rows; its filter prunes nothing, and its caps are not
     * applied.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how to read
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches; a failure ends the stream with an Err
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final AvroOptions options, final int size, final ScanOptions scan) {
        final var batches = new AvroReader(options).batches(storage, location, size,
                new ScanOptions(null, null, scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The Arrow file or stream at {@code location}: a frame over an {@link ArrowScan} of it, the format found by its
     * magic, reading {@code scan}'s projection, its first {@code limit} rows when it has one. Its {@code maxBytes} is
     * the scan's block. Arrow has no statistics, so the filter prunes nothing, but a filtered column the file
     * lacks is INVALID when the frame runs. The footer, or a stream's Schema message, is read now, so a missing or
     * malformed file, options that fail {@link ArrowOptions#check} and an unknown projected column are an Err here.
     * The options are the writer's, which reading checks but does not otherwise use.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the writer's options, checked but not otherwise used to read
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> arrow(final Storage storage, final Location location,
                                                        final ArrowOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final Supplier<Scan> open = () -> ArrowScan.builder(storage, location).options(options)
                .block(scan.maxBytes()).filter(scan.filter()).columns(scan.projection()).build();
        // An Arrow footer or Schema message always has a schema, so the eager read is never taken; probe asks for one.
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> new ArrowReader(options)
                .read(storage, location, scan).map(DataFrame::of);
        final var frame = probe(location, open.get(), () -> Result.ok(open.get()), eager, scan, lazy);
        return scan.limit() == null ? frame : frame.map(found -> found.limit(scan.limit()));
    }

    /**
     * The batches of the Arrow file or stream at {@code location}: batches of at most {@code size} rows, one record
     * batch sliced, reading {@code scan}'s projection and stopping after its first {@code limit} rows. Its
     * {@code maxBytes} is the block cap, refusing a larger record batch before it is read (1 GiB by default); its
     * filter prunes nothing, and {@code maxRows} is not applied.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the writer's options, checked but not otherwise used to read
     * @param size     the most rows in a batch
     * @param scan     the filter, projection, limit and block cap
     * @return the batches; a failure ends the stream with an Err
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final ArrowOptions options, final int size, final ScanOptions scan) {
        final var batches = new ArrowReader(options).batches(storage, location, size,
                new ScanOptions(null, scan.maxBytes(), scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The Delta table at {@code location}: a frame over a {@link DeltaScan} of the version the options select, pruning
     * files by {@code scan}'s filter (a file kept comes back whole) and reading its projection, its first {@code limit}
     * rows when it has one. The log and schema are read now, so a location that is not a Delta table, an unknown
     * version, an unsupported protocol, options that fail {@link DeltaOptions#check} and an unknown projected column
     * are an Err here. Without a version or time in the options, the version current now is pinned, so a later commit
     * does not change the frame. With a {@link DeltaOptions#concurrency} above 1 the table is read now by
     * {@link DeltaReader#read}, its files in parallel, under {@code scan}'s caps.
     *
     * @param storage  where the table is
     * @param location the table's root
     * @param options  the version or time, the concurrency and how the data files are read
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> delta(final Storage storage, final Location location,
                                                        final DeltaOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (options.concurrency() > 1) {
            final var frame = new DeltaReader(options).read(storage, location, scan).map(DataFrame::of);
            return scan.limit() == null ? frame : frame.map(found -> found.limit(scan.limit()));
        }
        var pinned = options;
        if (options.version() == null && options.asOf() == null) {
            final var version = new DeltaReader(options).version(storage, location);
            if (!(version instanceof Ok<Long, ErrorDetails>(var current))) {
                return version.cast();
            }
            pinned = options.toBuilder().version(current).build();
        }
        final var read = new DeltaReader(pinned).schema(storage, location);
        if (!(read instanceof Ok<Schema, ErrorDetails>(var whole))) {
            return read.cast();
        }
        final var schema = projected(whole, scan.projection(), location);
        if (!(schema instanceof Ok<Schema, ErrorDetails>(var found))) {
            return schema.cast();
        }
        final var selected = pinned;
        return Result.ok(pinned(location, found, () -> Result.ok(DeltaScan.builder(storage, location)
                .options(selected).filter(scan.filter()).columns(scan.projection()).build()), scan, lazy));
    }

    /**
     * The fields of {@code schema} that {@code projection} names, in table order, as {@link DeltaReader} reads them:
     * INVALID, with its message, for a name the table lacks.
     */
    private static Result<Schema, ErrorDetails> projected(final Schema schema, final List<String> projection,
                                                          final Location location) {
        if (projection == null) {
            return Result.ok(schema);
        }
        final var unknown = projection.stream().filter(name -> schema.field(name).isEmpty()).toList();
        if (!unknown.isEmpty()) {
            return Result.fail(Kind.INVALID, "Unknown column(s) " + String.join(", ", unknown) + " in " + location);
        }
        return Result.ok(new Schema(schema.fields().stream().filter(field -> projection.contains(field.name()))
                .toList(), schema.metadata()));
    }

    /**
     * The Delta table at {@code location} in batches of at most {@code size} rows, one data file at a time, as
     * {@link DeltaReader#batches} reads it: files skipped by {@code scan}'s filter, its projection read, and stopping
     * after its first {@code limit} rows; its caps are not applied.
     *
     * @param storage  where the table is
     * @param location the table's root
     * @param options  the version or time and how the data files are read
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches; a failure ends the stream with an Err, and options that fail {@link DeltaOptions#check}
     * or a size below 1 (INVALID) are its only element
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final DeltaOptions options, final int size, final ScanOptions scan) {
        final var batches = new DeltaReader(options).batches(storage, location, size,
                new ScanOptions(null, null, scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The Iceberg table at {@code location}: a frame over an {@link IcebergScan} of the snapshot the options select,
     * skipping manifests and files by {@code scan}'s filter (a file kept comes back whole) and reading its projection,
     * its first {@code limit} rows when it has one. The metadata and the schema are read now, so a location that is not
     * an Iceberg table, an unknown snapshot, an unsupported format version, options that fail
     * {@link IcebergOptions#check} and an unknown projected column are an Err here. Without a snapshot or time in the
     * options, the metadata read now is pinned, so a later commit does not change the frame.
     *
     * @param storage  where the table is
     * @param location the table's root
     * @param options  the snapshot or time and how the manifests and data files are read
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> iceberg(final Storage storage, final Location location,
                                                          final IcebergOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final var builder = IcebergScan.builder(storage, location).options(options).filter(scan.filter())
                .columns(scan.projection());
        if (options.snapshot() == null && options.asOf() == null) {
            final var head = new IcebergReader(options).metadata(storage, location);
            if (!(head instanceof Ok<IcebergMetadata, ErrorDetails>(var metadata))) {
                return head.cast();
            }
            builder.metadata(metadata);
        }
        final var built = builder.build();
        final var read = built.schema();
        if (!(read instanceof Ok<Optional<Schema>, ErrorDetails>(var whole))) {
            return read.cast();
        }
        final var schema = projected(whole.orElseThrow(), scan.projection(), location);
        if (!(schema instanceof Ok<Schema, ErrorDetails>(var found))) {
            return schema.cast();
        }
        return Result.ok(pinned(location, found, () -> Result.ok(built), scan, lazy));
    }

    /**
     * The Iceberg table at {@code location} in batches of at most {@code size} rows, a row group at a time, as
     * {@link IcebergReader#batches} reads it: manifests and files skipped by {@code scan}'s filter, its projection
     * read, and stopping after its first {@code limit} rows; its caps are not applied.
     *
     * @param storage  where the table is
     * @param location the table's root
     * @param options  the snapshot or time and how the manifests and data files are read
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches; a failure ends the stream with an Err, and options that fail
     * {@link IcebergOptions#check} or a size below 1 (INVALID) are its only element
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final IcebergOptions options, final int size, final ScanOptions scan) {
        final var batches = new IcebergReader(options).batches(storage, location, size,
                new ScanOptions(null, null, scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The dataset at {@code location}: a frame over a {@link DatasetScan}, pruning files by {@code scan}'s filter over
     * their partition values (a kept file's row groups pruned as a hint) and reading its projection, its first
     * {@code limit} rows when it has one. The dataset is listed and its unified schema found now, with no batch read,
     * so a missing location, conflicting column types, a table below the location, options that fail
     * {@link DatasetOptions#check} and an unknown projected column are an Err here; the listing and the schema are
     * pinned, so a file added later is not seen and a terminal opens the kept files with no listing and no stat. With a
     * {@link DatasetOptions#concurrency} above 1 and both caps off, the dataset is read now by
     * {@link DatasetReader#read}, its files in parallel; so is a dataset of no file or no column.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @param options  the concurrency and a pinned schema
     * @param scan     the filter, projection, limit and caps
     * @param lazy     the frame rooted at a scan
     * @return the frame, or the reader's failure
     */
    public static Result<DataFrame, ErrorDetails> dataset(final Storage storage, final Location location,
                                                          final DatasetOptions options, final ScanOptions scan, final Function<Operation.Scan, DataFrame> lazy) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final Supplier<Result<DataFrame, ErrorDetails>> eager = () -> new DatasetReader(options).read(storage,
                location, scan).map(DataFrame::of);
        if (options.concurrency() > 1 && scan.maxRows() == null && scan.maxBytes() == null) {
            return eager.get();
        }
        final var built = DatasetScan.builder(storage, location).options(options).filter(scan.filter())
                .columns(scan.projection()).build();
        final var read = built.schema();
        if (!(read instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
            return read.cast();
        }
        if (found.isEmpty()) {
            return eager.get();
        }
        return Result.ok(pinned(location, found.get(), () -> Result.ok(built), scan, lazy));
    }

    /**
     * The dataset at {@code location} in batches of at most {@code size} rows, as {@link DatasetReader#batches} reads
     * them: files pruned by {@code scan}'s filter, its projection read, and stopping after its first {@code limit}
     * rows; its caps are not applied.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @param options  the concurrency of the read-ahead and a pinned schema
     * @param size     the most rows in a batch
     * @param scan     the filter, projection and limit
     * @return the batches; a failure ends the stream with an Err, and options that fail {@link DatasetOptions#check}
     * or a size below 1 (INVALID) are its only element
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
                                                              final DatasetOptions options, final int size, final ScanOptions scan) {
        final var batches = new DatasetReader(options).batches(storage, location, size,
                new ScanOptions(null, null, scan.projection(), scan.filter(), null));
        return scan.limit() == null ? batches : first(batches, scan.limit());
    }

    /**
     * The lazy frame over {@code schema}, rooted at the scan {@code open} gives at each terminal, under {@code scan}'s
     * caps and keeping its first {@code limit} rows: how a Delta, an Iceberg and a dataset frame are made over the
     * version, snapshot or listing they pin at the call.
     */
    private static DataFrame pinned(final Location location, final Schema schema,
                                    final Supplier<Result<Scan, ErrorDetails>> open, final ScanOptions scan,
                                    final Function<Operation.Scan, DataFrame> lazy) {
        final var source = new Catalog.Source(location.toString(), schema, open);
        final var frame = lazy.apply(new Operation.Scan(source, scan.maxRows(), scan.maxBytes()));
        return scan.limit() == null ? frame : frame.limit(scan.limit());
    }

    /**
     * A batch size of at least 1.
     *
     * @param size the most rows in a batch
     * @return Ok, or INVALID for a size below 1
     */
    public static Result<Void, ErrorDetails> check(final int size) {
        return size < 1 ? Result.fail(Kind.INVALID, "The batch size must be at least 1: " + size) : Result.ok(null);
    }

    /**
     * The frame over {@code scan}'s schema, read now: lazy, rooted at a scan that {@code open} opens at each terminal
     * and bounded by the caps of {@code caps}; or {@code eager}'s when the source has no schema to read.
     */
    private static Result<DataFrame, ErrorDetails> probe(final Location location, final Scan scan,
                                                         final Supplier<Result<Scan, ErrorDetails>> open, final Supplier<Result<DataFrame, ErrorDetails>> eager,
                                                         final ScanOptions caps, final Function<Operation.Scan, DataFrame> lazy) {
        final var schema = scan.schema();
        if (!(schema instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
            return schema.cast();
        }
        if (found.isEmpty()) {
            return eager.get();
        }
        final var source = new Catalog.Source(location.toString(), found.get(), open);
        return Result.ok(lazy.apply(new Operation.Scan(source, caps.maxRows(), caps.maxBytes())));
    }

    /**
     * The first {@code limit} rows of {@code batches}, the last batch cut short; no batch is read once they are
     * found. A failure ends the stream.
     */
    private static Stream<Result<Table, ErrorDetails>> first(final Stream<Result<Table, ErrorDetails>> batches,
                                                             final int limit) {
        final var source = batches.iterator();
        final var iterator = new Iterator<Result<Table, ErrorDetails>>() {
            private long kept;

            @Override
            public boolean hasNext() {
                return kept < limit && source.hasNext();
            }

            @Override
            public Result<Table, ErrorDetails> next() {
                final var batch = source.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                    kept = limit;
                    return batch;
                }
                final var cut = table.size() > limit - kept ? table.slice(0, (int) (limit - kept)) : table;
                kept += cut.size();
                return Result.ok(cut);
            }
        };
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED), false)
                .onClose(batches::close);
    }

    /**
     * A JSON scan keeping the rows the filter of {@code selection} matches, its first {@code limit} rows after the
     * filter and its projection, as {@link CSVScan} keeps them; a caller's projection replaces the selection's. The
     * schema is the projected one, read from a leading sample. Without a filter, the projection and limit are the
     * reader's own; with one, the filtered columns are read too, and the limit is counted after the filter, so the
     * read stops once it is reached.
     */
    private record Selected(Storage storage, Location location, JSONOptions options, ScanOptions selection)
            implements Scan {

        @Override
        public String label() {
            return "JSON";
        }

        @Override
        public Result<Optional<Schema>, ErrorDetails> schema() {
            final var schema = JSONScan.of(storage, location, options).schema();
            if (!(schema instanceof Ok<Optional<Schema>, ErrorDetails>(var found)) || found.isEmpty()) {
                return schema;
            }
            final var checked = Selection.check(found.get(), selection);
            if (!checked.ok()) {
                return checked.cast();
            }
            return selection.projection() == null ? schema
                    : found.get().select(selection.projection()).map(Optional::of);
        }

        @Override
        public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                                                           final RowFilter filter) {
            final var reader = new JSONReader(options);
            final var columns = projection != null ? projection : selection.projection();
            final var rows = selection.filter();
            if (rows == null) {
                return reader.batches(storage, location, size, new ScanOptions(null, null, columns, null,
                        selection.limit()), null);
            }
            final List<String> needed;
            if (columns == null) {
                needed = null;
            } else {
                final var union = new LinkedHashSet<>(columns);
                union.addAll(rows.columns());
                needed = List.copyOf(union);
            }
            final var batches = reader.batches(storage, location, size, new ScanOptions(null, null, needed, null,
                    null), null);
            final var matched = batches.map(batch -> batch.then(table -> {
                final var kept = table.where(rows::matches);
                return columns == null || columns.equals(needed) ? Result.ok(kept) : kept.select(columns);
            }));
            return selection.limit() == null ? matched : first(matched, selection.limit());
        }
    }
}
