package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.dataframe.internal.Writers;
import com.libdbm.bigdata.format.arrow.ArrowCompression;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.delta.DeltaFormat;
import com.libdbm.bigdata.format.iceberg.IcebergFormat;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.parquet.ParquetCompression;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.internal.Staging;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.StreamSupport;

/**
 * {@code COPY ... TO}: the rows of a query, a registered table or view, or a path, streamed batch by batch into the
 * writer of the file's format, answered with DuckDB's one-row {@code Count}. The format is {@code FORMAT}'s, else the
 * file's extension's, else CSV, as DuckDB writes; every writer publishes the whole file at once, so a failure leaves
 * the file as it was. And {@code COPY ... FROM}: the rows of a file appended to a table, as the
 * {@code INSERT ... SELECT * FROM read_<format>(...)} it stands for, answered with the same {@code Count}.
 */
public final class Copy {

    // The table formats a file must not be written into.
    // The options DuckDB's COPY TO takes that no writer of this library has.
    private static final Set<String> UNWRITTEN = Set.of("PARTITION_BY", "PER_THREAD_OUTPUT", "FILE_SIZE_BYTES",
            "FORCE_QUOTE", "ROOT_NAME");
    private static final List<Format> LAKES = List.of(new DeltaFormat(), new IcebergFormat());

    private final Catalog catalog;
    private final EngineOptions options;

    /**
     * A COPY over {@code catalog} under the engine's {@code options}.
     *
     * @param catalog the tables and views the copied query reads
     * @param options the engine's settings: its mounts and limits
     */
    public Copy(final Catalog catalog, final EngineOptions options) {
        this.catalog = catalog;
        this.options = options;
    }

    /**
     * Write the rows {@code copy} names to its file.
     *
     * @param copy the statement
     * @return the one-row {@code Count} of the rows written, or an Err: INVALID for a format or option refused, DENIED
     * for a file outside the mounts, and the query's and the writer's Errs
     */
    public Result<Table, ErrorDetails> run(final Statement.CopyTo copy) {
        if (catalog.transactional() && options.transactions() == null) {
            return Result.fail(Kind.UNSUPPORTED, "COPY TO " + copy.file() + ": a transaction that writes a lake table "
                    + "or a file needs a transaction log; open the engine with one (EngineOptions.transactions)");
        }
        final var format = format("COPY TO writes", copy.file(), copy.options());
        final var target = Malformed.unwrap(Sources.resolve(copy.file(), options));
        final var sink = sink(format, copy.options());
        Malformed.unwrap(check(target));
        final var query = copy.query() != null ? copy.query() : source(copy);
        final var ctes = query instanceof Statement.Query(var list, var _) ? list : List.<Statement.CTE>of();
        final var select = query instanceof Statement.Query(var _, var body) ? body : (Statement.Select) query;
        try (var cursor = Malformed.unwrap(new Materializer(catalog, options).open(ctes, select))) {
            final var batches = new Batches(cursor);
            // In a transaction the file is staged, the transaction's alone until it commits; resolve gives a file it
            // staged before over its staging already.
            final var storage = !catalog.transactional() || target.storage() instanceof Staging ? target.storage()
                    : catalog.lakes().staging(target.storage());
            final var written = Writers.write(storage, target.location(), StreamSupport.stream(batches, false),
                    sink);
            return written.then(_ -> copied(batches.count));
        }
    }

    /**
     * Append the rows of {@code copy}'s file to its table: the INSERT it stands for, its file read by
     * {@code read_csv}, {@code read_parquet}, {@code read_json}, {@code read_arrow} or {@code read_avro} as the format
     * is chosen for COPY TO, each option but {@code FORMAT} the function's named parameter in lower case, and
     * {@code DELIMITER} read as {@code delim}, as DuckDB's COPY FROM reads it. The append is blind unless the file lies
     * in the target's directory.
     *
     * @param copy the statement
     * @return the one-row {@code Count} of the rows appended, or an Err: INVALID for a format or option refused,
     * DENIED for a path outside the mounts, and the INSERT's Errs
     */
    public Result<Table, ErrorDetails> run(final Statement.CopyFrom copy) {
        final var format = format("COPY FROM reads", copy.file(), copy.options());
        final var name = "read_" + format.name().toLowerCase(Locale.ROOT);
        final var named = new LinkedHashMap<String, Expression>();
        for (final var entry : copy.options().entrySet()) {
            final var option = entry.getKey();
            if (option.equals("FORMAT")) {
                continue;
            }
            final var key = option.equals("DELIMITER") ? "delim" : option.toLowerCase(Locale.ROOT);
            if (named.putIfAbsent(key, entry.getValue()) != null) {
                throw Malformed.invalid("COPY FROM: DELIMITER and DELIM both give the delimiter");
            }
        }
        final var call = new Relation.Call(name, List.of(new Expression.Literal(copy.file())), named, "\u0001" + name
                + "(" + copy.file() + ")", null, List.of());
        final var query = new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                List.of(call), null, List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(),
                null);
        final var insert = new Statement.Insert(copy.target(), copy.registered(), copy.columns(), List.of(), query);
        final var file = Malformed.unwrap(Sources.resolve(copy.file(), options));
        final var blind = copy.registered() || Malformed.unwrap(Sources.resolve(copy.target(), options)
                .map(target -> target.storage() != file.storage() || target.location().within(file.location())
                        .isEmpty()));
        return new DML(catalog, options).copy(insert, blind).then(Copy::copied);
    }

    /**
     * Ok when COPY may write {@code target}: DENIED when it is, or lies in, a Delta or Iceberg table, looked for up to
     * the mount's root, since a file written there changes the table outside its log; INVALID for a directory. The
     * two lake formats are asked whatever formats the engine reads, as Dart asks them.
     */
    private static Result<Void, ErrorDetails> check(final Sources.Target target) {
        final var storage = target.storage();
        final var location = target.location();
        for (var at = location;; at = at.parent()) {
            for (final var lake : LAKES) {
                final var held = lake.holds(storage, at);
                if (!(held instanceof Ok<Boolean, ErrorDetails>(var yes))) {
                    return held.cast();
                }
                if (yes) {
                    return Result.fail(Kind.DENIED, "COPY TO " + location + ": " + (at.equals(location) ? "it is"
                            : "it lies in") + " a " + (lake instanceof DeltaFormat ? "Delta" : "Iceberg") + " table ("
                            + at + "). COPY TO writes files; INSERT writes a table");
                }
            }
            final var parent = at.parent();
            if (parent.equals(at) || target.root() != null && target.root().within(parent).isEmpty()) {
                break;
            }
        }
        return storage.stat(location).then(entry -> entry.isPresent() && entry.get().directory()
                ? Result.fail(Kind.INVALID, "COPY TO writes a file; " + location + " is a directory")
                : Result.ok(null));
    }

    /**
     * {@code SELECT * FROM name} or {@code SELECT * FROM 'path'}: the query that copies a table or a path, which reads
     * it as {@code FROM} reads it.
     */
    private static Statement.Select source(final Statement.CopyTo copy) {
        return new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                List.of(new Relation.Named(copy.source(), null, !copy.registered(), List.of())), null, List.of(),
                null, List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
    }

    /**
     * The format {@code file} is written or read in: {@code FORMAT}'s when given, else its extension's, else CSV.
     * DuckDB writes CSV for the Arrow extensions; this library writes Arrow, as Dart does. A {@code FORMAT} none of
     * them is INVALID, its message starting with {@code verb}.
     */
    private Output format(final String verb, final String file, final Map<String, Expression> given) {
        final var named = given.get("FORMAT");
        if (named != null) {
            final var value = Calls.fold(named, options).map(String::valueOf).orElse(null);
            for (final var format : Output.values()) {
                if (format.name().equalsIgnoreCase(value)) {
                    return format;
                }
            }
            throw Malformed.invalid(verb + " FORMAT csv, parquet, json, arrow or avro, not " + value);
        }
        // A dot in a directory's name gives no format's extension: the file is CSV.
        final var dot = file.lastIndexOf('.');
        return switch (dot < 0 ? "" : file.substring(dot + 1).toLowerCase(Locale.ROOT)) {
            case "parquet" -> Output.PARQUET;
            case "json", "jsonl", "ndjson" -> Output.JSON;
            case "arrow", "feather", "ipc" -> Output.ARROW;
            case "avro" -> Output.AVRO;
            default -> Output.CSV;
        };
    }

    /**
     * The writer's options for {@code format}, set as {@code given} sets them over DuckDB's defaults: CSV with a
     * header and a comma, Parquet with snappy, JSON an object a line, an Arrow file, and uncompressed Avro. Each
     * option is checked in the order written: one of {@link #UNWRITTEN} is UNSUPPORTED, one the format does not take
     * INVALID, and a value the option does not take INVALID; the options are then checked as the writer checks them.
     */
    private Sink<?> sink(final Output format, final Map<String, Expression> given) {
        final var csv = CSVOptions.defaults().toBuilder();
        final var parquet = ParquetOptions.defaults().toBuilder();
        final var json = JSONOptions.builder().lines(true);
        final var arrow = ArrowOptions.builder().stream(false);
        final var avro = AvroOptions.builder().codec(AvroCodec.NULL);
        for (final var entry : given.entrySet()) {
            final var option = entry.getKey();
            if (option.equals("FORMAT")) {
                continue;
            }
            if (UNWRITTEN.contains(option)) {
                throw Malformed.unsupported("COPY TO: the option " + option
                        + " is not supported; this library has no writer for it");
            }
            if (!format.taken.contains(option)) {
                throw invalid(format.name().toLowerCase(Locale.ROOT) + " takes no option " + option
                        + "; it takes FORMAT, " + String.join(", ", format.taken));
            }
            final var value = Calls.fold(entry.getValue(), options).orElse(null);
            switch (option) {
                case "HEADER" -> csv.header(flag(option, value));
                case "DELIMITER", "SEP" -> csv.delimiter(text(option, value));
                case "QUOTE" -> csv.quote(text(option, value));
                case "ESCAPE" -> csv.escape(text(option, value));
                case "NULL", "NULLSTR" -> {
                    final var token = text(option, value);
                    csv.sentinel(token.isEmpty() ? null : token);
                }
                case "DATEFORMAT" -> csv.date(Calls.strftime("COPY TO", option, text(option, value)));
                case "TIMESTAMPFORMAT" -> csv.timestamp(Calls.strftime("COPY TO", option, text(option, value)));
                case "ROW_GROUP_SIZE" -> {
                    // The Parquet options refuse a count below 1.
                    if (!(value instanceof Long rows) || rows > Integer.MAX_VALUE) {
                        throw invalid(option + " takes a count of rows above 0, not " + value);
                    }
                    parquet.rows(rows.intValue());
                }
                case "ARRAY" -> json.lines(!flag(option, value));
                case "TIMESTAMPS" -> {
                    // Checked, with no effect: the writer has no mark for it, as read_avro's timestamps has none.
                    final var stamps = text(option, value).toLowerCase(Locale.ROOT);
                    if (!stamps.equals("spec") && !stamps.equals("duckdb")) {
                        throw invalid(option + " takes 'spec' or 'duckdb', not " + value);
                    }
                }
                default -> compression(format, option, text(option, value).toLowerCase(Locale.ROOT), parquet, arrow,
                        avro);
            }
        }
        final Sink<?> sink = switch (format) {
            case CSV -> csv.build();
            case PARQUET -> parquet.build();
            case JSON -> json.build();
            case ARROW -> arrow.build();
            case AVRO -> avro.build();
        };
        Malformed.unwrap(sink.check());
        return sink;
    }

    /**
     * Set {@code COMPRESSION} (or Parquet's {@code CODEC}), {@code codec} in lower case, on the options of
     * {@code format}. Parquet's {@code lz4_raw} is UNSUPPORTED, since this library has no codec for it; Avro takes no
     * {@code zstd}, as Dart's writer has none, so the two libraries agree.
     */
    private static void compression(final Output format, final String option, final String codec,
            final ParquetOptions.Builder parquet, final ArrowOptions.Builder arrow, final AvroOptions.Builder avro) {
        switch (format) {
            case PARQUET -> parquet.compression(switch (codec) {
                case "uncompressed" -> ParquetCompression.NONE;
                case "snappy" -> ParquetCompression.SNAPPY;
                case "gzip" -> ParquetCompression.GZIP;
                case "zstd" -> ParquetCompression.ZSTD;
                case "lz4_raw" -> throw Malformed.unsupported("COPY TO: " + option
                        + " lz4_raw is not supported; it takes uncompressed, snappy, gzip or zstd");
                default -> throw invalid(option + " takes uncompressed, snappy, gzip or zstd, not " + codec);
            });
            case ARROW -> arrow.compression(switch (codec) {
                case "uncompressed" -> ArrowCompression.NONE;
                case "lz4" -> ArrowCompression.LZ4;
                case "zstd" -> ArrowCompression.ZSTD;
                default -> throw invalid(option + " takes uncompressed, lz4 or zstd, not " + codec);
            });
            case AVRO -> avro.codec(switch (codec) {
                case "uncompressed" -> AvroCodec.NULL;
                case "deflate" -> AvroCodec.DEFLATE;
                case "snappy" -> AvroCodec.SNAPPY;
                default -> throw invalid(option + " takes uncompressed, deflate or snappy, not " + codec);
            });
            default -> throw new IllegalStateException("No format but Parquet, Arrow and Avro takes " + option);
        }
    }

    /**
     * The text {@code value} of {@code option}, else INVALID.
     */
    private static String text(final String option, final Object value) {
        if (value instanceof String text) {
            return text;
        }
        throw invalid(option + " takes a string, not " + value);
    }

    /**
     * The truth {@code value} of {@code option}: true, false, 1, 0, or the text true or false in any case; else
     * INVALID.
     */
    private static boolean flag(final String option, final Object value) {
        return switch (value) {
            case Boolean truth -> truth;
            case Long number when number == 1 || number == 0 -> number == 1;
            case String text when text.equalsIgnoreCase("true") || text.equalsIgnoreCase("false") -> text
                    .equalsIgnoreCase("true");
            case null, default -> throw invalid(option + " takes true or false, not " + value);
        };
    }

    private static Malformed invalid(final String why) {
        return Malformed.invalid("COPY TO: " + why);
    }

    /**
     * The one-row result of a COPY: {@code count}, the rows written, as DuckDB's {@code Count} (BIGINT).
     */
    private static Result<Table, ErrorDetails> copied(final long count) {
        return IntegerColumn.of("Count", DataType.INT64, List.of(count), false)
                .then(column -> Table.of("result", List.of(column),
                        new Schema(List.of(Field.of("Count", DataType.INT64, false)))));
    }

    /**
     * The formats COPY TO writes.
     */
    private enum Output {
        CSV("HEADER", "DELIMITER", "SEP", "QUOTE", "ESCAPE", "NULL", "NULLSTR", "DATEFORMAT", "TIMESTAMPFORMAT"),
        PARQUET("COMPRESSION", "CODEC", "ROW_GROUP_SIZE"),
        JSON("ARRAY"),
        ARROW("COMPRESSION"),
        AVRO("COMPRESSION", "TIMESTAMPS");

        // The options the format takes beside FORMAT, in the order messages name them.
        private final List<String> taken;

        Output(final String... taken) {
            this.taken = List.of(taken);
        }
    }

    /**
     * The batches of a copied query as tables, read one at a time from its cursor, counted as they are given; a
     * query with no rows gives one empty table of its columns, so the file holds them. The first Err ends them.
     */
    private static final class Batches extends Spliterators.AbstractSpliterator<Result<Table, ErrorDetails>> {

        private final Cursor cursor;
        private long count;
        private boolean any;
        private boolean done;

        Batches(final Cursor cursor) {
            super(Long.MAX_VALUE, ORDERED | NONNULL);
            this.cursor = cursor;
        }

        @Override
        public boolean tryAdvance(final Consumer<? super Result<Table, ErrorDetails>> action) {
            if (done) {
                return false;
            }
            final var next = cursor.next();
            if (!(next instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))) {
                done = true;
                action.accept(next.cast());
                return true;
            }
            if (batch.isEmpty()) {
                done = true;
                if (any) {
                    return false;
                }
                any = true;
                action.accept(Kernels.number(Table.empty("result", cursor.operator().schema())));
                return true;
            }
            any = true;
            final var table = Table.of("result", batch.get().columns(), batch.get().schema()).then(Kernels::number);
            if (table instanceof Ok<Table, ErrorDetails>(var value)) {
                count += value.size();
            }
            action.accept(table);
            return true;
        }
    }
}
