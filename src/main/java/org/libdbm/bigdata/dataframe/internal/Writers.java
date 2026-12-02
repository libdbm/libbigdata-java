package org.libdbm.bigdata.dataframe.internal;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.dataframe.DataFrame;
import org.libdbm.bigdata.format.arrow.ArrowOptions;
import org.libdbm.bigdata.format.arrow.ArrowWriter;
import org.libdbm.bigdata.format.avro.AvroOptions;
import org.libdbm.bigdata.format.avro.AvroWriter;
import org.libdbm.bigdata.format.csv.CSVOptions;
import org.libdbm.bigdata.format.csv.CSVWriter;
import org.libdbm.bigdata.format.delta.DeltaOptions;
import org.libdbm.bigdata.format.delta.DeltaWriter;
import org.libdbm.bigdata.format.iceberg.IcebergOptions;
import org.libdbm.bigdata.format.iceberg.IcebergWriter;
import org.libdbm.bigdata.format.json.JSONOptions;
import org.libdbm.bigdata.format.json.JSONWriter;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.scan.Sink;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.SQLInvariantEvaluator;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.Locale;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * The file and table writers of the DataFrame API, chosen by the options record: CSV, JSON, Arrow file and stream,
 * Parquet, Avro, Delta and Iceberg. Every format streams the batches it is given, one batch held at a time, but an
 * Arrow file, which is written from the whole result.
 */
public final class Writers {

    private Writers() {
    }

    /**
     * Write the result of {@code frame} to {@code location} as the format {@code options} belong to writes it. The
     * options are checked first, before the frame runs. The result is streamed batch by batch
     * ({@link DataFrame#stream}) into the writer, so no result cap applies, but for an Arrow file, executed under
     * {@code caps} and written whole.
     *
     * @param frame    the frame whose result is written
     * @param storage  where to write
     * @param location the file or table root
     * @param options  the format's options
     * @param caps     the result's caps where the format holds it whole (an Arrow file)
     * @param <T>      what the write gives
     * @return what the writer gives, INVALID for options that fail their check, or UNSUPPORTED for options of no
     * format this library writes
     */
    public static <T> Result<T, ErrorDetails> write(final DataFrame frame, final Storage storage,
                                                    final Location location, final Sink<T> options, final ScanOptions caps) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (options instanceof ArrowOptions arrow && !streamed(arrow, location)) {
            final var writer = new ArrowWriter(arrow.toBuilder().stream(false).build());
            return as(frame.execute(caps, EngineOptions.defaults()).then(result -> writer.write(storage, location,
                    result)));
        }
        try (var batches = frame.stream()) {
            return write(storage, location, batches, options);
        }
    }

    /**
     * Write {@code batches} to {@code location} as the format {@code options} belong to writes them, one batch held
     * at a time; the first batch's schema is the table's. The stream is left to the caller to close.
     *
     * @param storage  where to write
     * @param location the file or table root
     * @param batches  the tables, in order
     * @param options  the format's options
     * @param <T>      what the write gives
     * @return what the writer gives, INVALID for options that fail their check or for a table format given no
     * batch, or UNSUPPORTED for options of no format this library writes
     */
    public static <T> Result<T, ErrorDetails> write(final Storage storage, final Location location,
                                                    final Stream<Result<Table, ErrorDetails>> batches, final Sink<T> options) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return switch (options) {
            case CSVOptions csv -> as(new CSVWriter(csv).write(storage, location, batches));
            case JSONOptions json -> as(new JSONWriter(json).write(storage, location, batches));
            case ParquetOptions parquet -> as(new ParquetWriter(parquet).write(storage, location, batches));
            case AvroOptions avro -> as(new AvroWriter(avro).write(storage, location, null, batches));
            case ArrowOptions arrow -> as(new ArrowWriter(arrow.toBuilder().stream(streamed(arrow, location)).build())
                    .write(storage, location, null, batches));
            case DeltaOptions delta -> as(headed(batches, (schema, all) -> new DeltaWriter(evaluated(delta))
                    .write(storage, location, schema, all)));
            case IcebergOptions iceberg -> as(headed(batches, (schema, all) -> new IcebergWriter(iceberg)
                    .write(storage, location, schema, all)));
            default -> Result.fail(Kind.UNSUPPORTED, "No format of this library writes with "
                    + options.getClass().getName());
        };
    }

    /**
     * {@code table} as CSV text, as the CSV writer writes it under its default options: a header line, then a line a
     * row. The text of a frame's {@code csv()}.
     *
     * @param table the result
     * @return the CSV text
     */
    public static Result<String, ErrorDetails> csv(final Table table) {
        return new CSVWriter(CSVOptions.defaults()).text(table);
    }

    /**
     * {@code table} as a compact JSON array of row objects, as the JSON writer writes it under its default options:
     * the text of a frame's {@code json()}.
     *
     * @param table the result
     * @return the JSON text, or INVALID for a value JSON cannot hold
     */
    public static Result<String, ErrorDetails> json(final Table table) {
        return new JSONWriter(JSONOptions.defaults()).text(table);
    }

    /**
     * Whether an Arrow write to {@code location} is in the stream format: the extension's, a {@code .arrows}
     * location a stream and a {@code .arrow} or {@code .feather} location a file, whatever {@link ArrowOptions#stream}
     * says, which chooses for any other extension.
     */
    private static boolean streamed(final ArrowOptions options, final Location location) {
        final var name = location.name().toLowerCase(Locale.ROOT);
        return name.endsWith(".arrows") || options.stream() && !name.endsWith(".arrow") && !name.endsWith(".feather");
    }

    /**
     * The options with an {@link SQLInvariantEvaluator} when they carry no evaluator, so a table's
     * {@code delta.invariants} are enforced on every row written.
     */
    private static DeltaOptions evaluated(final DeltaOptions options) {
        return options.invariants() != null ? options
                : options.toBuilder().invariants(new SQLInvariantEvaluator()).build();
    }

    /**
     * What {@code write} gives for the schema of the first of {@code batches} and every batch, that one included: how
     * a table format is given a stream whose schema it must know before the first file. A first Err is the result.
     */
    private static Result<Long, ErrorDetails> headed(final Stream<Result<Table, ErrorDetails>> batches,
                                                     final BiFunction<Schema, Stream<Result<Table, ErrorDetails>>, Result<Long, ErrorDetails>> write) {
        final var iterator = batches.iterator();
        if (!iterator.hasNext()) {
            return Result.fail(Kind.INVALID, "Nothing to write: no batch gives the table's schema");
        }
        final var first = iterator.next();
        if (!(first instanceof Ok<Table, ErrorDetails>(var table))) {
            return first.cast();
        }
        final var rest = StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED),
                false);
        return write.apply(table.schema(), Stream.concat(Stream.of(first), rest));
    }

    /**
     * {@code result} as the result of the write its options' {@link Sink} type names: a {@link CSVOptions} is a
     * {@code Sink<Void>} and its writer gives a {@code Result<Void, ErrorDetails>}, so the cast holds for every case.
     */
    @SuppressWarnings("unchecked")
    private static <T> Result<T, ErrorDetails> as(final Result<?, ErrorDetails> result) {
        return (Result<T, ErrorDetails>) result;
    }
}
